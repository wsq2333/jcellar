/*
 * JuiceFS, Copyright 2022 Juicedata, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

// Package mds manages cache group membership on a single Redis primary.
package mds

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
)

var (
	ErrConflict      = errors.New("mds: precondition conflict")
	ErrFenced        = errors.New("mds: writer superseded")
	ErrExpired       = errors.New("mds: request outside retry window")
	ErrUninitialized = errors.New("mds: group uninitialized")
	ErrCorrupt       = errors.New("mds: invalid persistent record")
)

type Operation string

const (
	Register  Operation = "register"
	MarkReady Operation = "ready"
	Drain     Operation = "drain"
	Remove    Operation = "remove"
	expire    Operation = "expire"
)

// ExpectedRevision zero permits the MDS to retry against the latest snapshot.
// Deadline is absolute and must be preserved across retries.
type Mutation struct {
	RequestID, NodeID            string
	Operation                    Operation
	Generation, ExpectedRevision uint64
	Address                      string
	FaultDomain                  string
	Weight                       uint32
	Deadline                     time.Time
}

// receiptDigests keeps the on-disk intent encoding stable. Redis includes
// Observed even when it is zero. TiKV has never included it.
func receiptDigests(caller string, m Mutation, observed *uint64) ([32]byte, *[32]byte, error) {
	raw, err := json.Marshal(struct {
		Caller string
		Mutation
		Observed *uint64 `json:",omitempty"`
	}{caller, m, observed})
	if err != nil {
		return [32]byte{}, nil, cg.Invalid
	}
	current := sha256.Sum256(raw)
	if m.FaultDomain != "" {
		return current, nil, nil
	}

	// b396d58 predates FaultDomain. Preserve the exact field order and
	// only accept this encoding on reads of an empty-domain mutation.
	raw, err = json.Marshal(struct {
		Caller, RequestID, NodeID    string
		Operation                    Operation
		Generation, ExpectedRevision uint64
		Address                      string
		Weight                       uint32
		Deadline                     time.Time
		Observed                     *uint64 `json:",omitempty"`
	}{caller, m.RequestID, m.NodeID, m.Operation, m.Generation, m.ExpectedRevision, m.Address, m.Weight, m.Deadline, observed})
	if err != nil {
		return [32]byte{}, nil, cg.Invalid
	}
	legacy := sha256.Sum256(raw)
	return current, &legacy, nil
}

type MutationReceipt struct {
	Caller    string
	Operation Operation
	Revision  uint64
	State     cg.MemberState
}

// The Redis value is version, server renewal time (ms), then JSON. Lua can
// stamp a renewal at its commit point without decoding any uint64 as a double.
type memberValue struct {
	cg.RoutingMember
	State    cg.MemberState
	RenewSeq uint64
}

func decodeMember(raw, id string) (cg.MemberRecord, error) {
	version, tail, ok := strings.Cut(raw, "\n")
	stamp, payload, found := strings.Cut(tail, "\n")
	ms, err := strconv.ParseInt(stamp, 10, 64)
	var v memberValue
	if !ok || !found || version != "1" || err != nil || ms <= 0 || json.Unmarshal([]byte(payload), &v) != nil ||
		v.NodeID != id || v.Generation == 0 || v.Weight == 0 || v.Address == "" {
		return cg.MemberRecord{}, ErrCorrupt
	}
	switch v.State {
	case cg.Joining, cg.Ready, cg.Draining, cg.Removed:
	default:
		return cg.MemberRecord{}, ErrCorrupt
	}
	return cg.MemberRecord{RoutingMember: v.RoutingMember, State: v.State, RenewSeq: v.RenewSeq, LastRenewal: time.UnixMilli(ms).UTC()}, nil
}

func memberPayload(m cg.MemberRecord) string {
	b, _ := json.Marshal(memberValue{m.RoutingMember, m.State, m.RenewSeq})
	return string(b)
}

func transition(old cg.MemberRecord, m Mutation, observedSeq uint64) (cg.MemberRecord, error) {
	switch m.Operation {
	case Register:
		if !cg.ValidNodeAddress(m.Address) || m.Weight == 0 {
			return old, cg.Invalid
		}
		member := cg.RoutingMember{NodeID: m.NodeID, Address: m.Address, Weight: m.Weight, Generation: m.Generation, FaultDomain: m.FaultDomain}
		if m.Generation > old.Generation {
			return cg.MemberRecord{RoutingMember: member, State: cg.Joining}, nil
		}
		if member == old.RoutingMember && old.State != cg.Removed {
			return old, nil
		}
	default:
		if m.Generation != old.Generation {
			return old, ErrConflict
		}
		switch m.Operation {
		case MarkReady:
			if old.State == cg.Joining || old.State == cg.Ready {
				if !cg.ValidNodeAddress(old.Address) {
					return old, cg.Invalid
				}
				old.State = cg.Ready
				return old, nil
			}
		case Drain:
			if old.State == cg.Ready || old.State == cg.Draining {
				old.State = cg.Draining
				return old, nil
			}
		case Remove:
			if old.State == cg.Draining || old.State == cg.Removed {
				old.State = cg.Removed
				return old, nil
			}
		case expire:
			if old.RenewSeq == observedSeq && old.State != cg.Removed {
				old.State = cg.Removed
				return old, nil
			}
		default:
			return old, cg.Invalid
		}
	}
	return old, ErrConflict
}

func project(s cg.TopologySnapshot, old, next cg.MemberRecord) (cg.TopologySnapshot, error) {
	if old.State != cg.Ready && next.State != cg.Ready || old == next {
		return s, nil
	}
	if s.Revision == math.MaxUint64 {
		return s, fmt.Errorf("%w: revision exhausted", cg.Invalid)
	}
	members := slices.DeleteFunc(slices.Clone(s.Members), func(m cg.RoutingMember) bool { return m.NodeID == next.NodeID })
	if next.State == cg.Ready {
		members = append(members, next.RoutingMember)
	}
	s.Revision++
	s.Members = members
	spec := s.RingSpec
	if spec == "" {
		spec = cg.RingSpecV1
	}
	v, status := (cg.SnapshotView{}).Update(s, s.GroupID, spec)
	if status != cg.OK {
		return s, status
	}
	if _, status = cg.BuildRing(v); status != cg.OK {
		return s, status
	}
	return v.Snapshot(), nil
}
