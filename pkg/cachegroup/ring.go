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

package cachegroup

import (
	"cmp"
	"crypto/sha256"
	"encoding/binary"
	"math"
	"slices"
	"sort"
)

// RingSpecV1 identifies the legacy v1 coordinate encoding and lookup rules.
// RingSpecV2 extends routing with unified POSIX/KV keys and fault-domain-aware
// multi-owner placement while keeping v1 virtual-point hashing deterministic.
const (
	RingSpecV1 = "jfs-cache-ring-v1"
	RingSpecV2 = "jcellar-ring-v2"
)

const (
	pointsPerWeight = 128
	maxRingPoints   = 65536
)

type ringPoint struct {
	coordinate  uint64
	memberIndex uint32 // SnapshotView orders members by NodeID.
	ordinal     uint32
}

func (p ringPoint) compare(other ringPoint) int {
	return cmp.Or(cmp.Compare(p.coordinate, other.coordinate),
		cmp.Compare(p.memberIndex, other.memberIndex), cmp.Compare(p.ordinal, other.ordinal))
}

// RingView is an immutable routing table for a single topology snapshot.
type RingView struct {
	view   SnapshotView
	points []ringPoint
}

func (r *RingView) GroupID() string  { return r.view.snapshot.GroupID }
func (r *RingView) Revision() uint64 { return r.view.snapshot.Revision }

func coordinate(input []byte) uint64 {
	sum := sha256.Sum256(input)
	return binary.BigEndian.Uint64(sum[:8])
}

func blockCoordinate(key BlockKey) uint64 {
	keyBytes := key.Bytes()
	var input [1 + len(keyBytes)]byte // Domain 0 is a block.
	copy(input[1:], keyBytes[:])
	return coordinate(input[:])
}

// BuildRing builds only from a validated SnapshotView. A committed empty
// snapshot produces a usable empty ring. The zero SnapshotView is invalid.
func BuildRing(view SnapshotView) (*RingView, Status) {
	snapshot := view.snapshot
	if snapshot.Revision == 0 {
		return nil, Invalid
	}
	if snapshot.RingSpec != RingSpecV1 && snapshot.RingSpec != RingSpecV2 {
		return nil, Unsupported
	}
	var total uint64
	for _, member := range snapshot.Members {
		total += uint64(member.Weight) * pointsPerWeight
		if total > maxRingPoints || uint64(len(member.NodeID)) > math.MaxUint32 {
			return nil, Invalid
		}
	}

	points := make([]ringPoint, 0, total)
	for index, member := range snapshot.Members {
		// Domain 1, byte length, raw node ID, then the point ordinal.
		input := []byte{1}
		input = binary.BigEndian.AppendUint32(input, uint32(len(member.NodeID)))
		input = append(input, member.NodeID...)
		ordinalOffset := len(input)
		input = binary.BigEndian.AppendUint32(input, 0)
		for ordinal := range member.Weight * pointsPerWeight {
			binary.BigEndian.PutUint32(input[ordinalOffset:], ordinal)
			points = append(points, ringPoint{coordinate(input), uint32(index), ordinal})
		}
	}
	slices.SortFunc(points, ringPoint.compare)
	return &RingView{view: view, points: points}, OK
}

// Owner returns the member at the first clockwise point, including an exact
// match. An empty group has no owner.
func (r *RingView) Owner(key BlockKey) (RoutingMember, bool) {
	if len(r.points) == 0 {
		return RoutingMember{}, false
	}
	index := r.pointAt(blockCoordinate(key))
	return r.view.snapshot.Members[r.points[index].memberIndex], true
}

// Owners returns up to n distinct members clockwise from key's coordinate.
// Pass 1 prefers distinct FaultDomains (nodes with empty FaultDomain act as
// their own unique domain "node:<id>"). If fewer than n distinct domains exist,
// Pass 2 fills remaining slots with distinct NodeIDs.
// For NsPOSIX with n=1, Owners matches Owner(key) identically.
func (r *RingView) Owners(key CanonicalKey, n int) ([]RoutingMember, Status) {
	if n <= 0 {
		return nil, Invalid
	}
	in, st := key.HashInput()
	if st != OK {
		return nil, st
	}
	if len(r.points) == 0 {
		return nil, OK
	}
	limit := min(n, len(r.view.snapshot.Members))
	out := make([]RoutingMember, 0, limit)
	if limit == 1 {
		idx := r.pointAt(coordinate(in))
		return append(out, r.view.snapshot.Members[r.points[idx].memberIndex]), OK
	}

	start := r.pointAt(coordinate(in))
	seenNodes := make(map[string]struct{}, limit)
	seenDomains := make(map[string]struct{}, limit)

	domainOf := func(m RoutingMember) string {
		if m.FaultDomain != "" {
			return "fd:" + m.FaultDomain
		}
		return "node:" + m.NodeID
	}

	// Pass 1: pick at most one member per fault domain.
	for off := range len(r.points) {
		m := r.view.snapshot.Members[r.points[(start+off)%len(r.points)].memberIndex]
		dom := domainOf(m)
		if _, dup := seenDomains[dom]; dup {
			continue
		}
		seenDomains[dom] = struct{}{}
		seenNodes[m.NodeID] = struct{}{}
		out = append(out, m)
		if len(out) == limit {
			return out, OK
		}
	}

	// Pass 2: fill remaining slots from distinct NodeIDs across shared domains.
	for off := range len(r.points) {
		m := r.view.snapshot.Members[r.points[(start+off)%len(r.points)].memberIndex]
		if _, dup := seenNodes[m.NodeID]; dup {
			continue
		}
		seenNodes[m.NodeID] = struct{}{}
		out = append(out, m)
		if len(out) == limit {
			break
		}
	}
	return out, OK
}

// KVOwners routes all replicas/shards of a logical KV block from its StripeKey.
func (r *RingView) KVOwners(key KVKey, replicas int) ([]RoutingMember, Status) {
	return r.Owners(NewKVKey(key.StripeKey()), replicas)
}

// Reselect prefers the latest owner, skipping every point of the failed
// instance. A new generation or endpoint is eligible even with the same ID.
func (r *RingView) Reselect(key BlockKey, failed RoutingMember) (RoutingMember, bool) {
	if len(r.points) == 0 {
		return RoutingMember{}, false
	}
	i := r.pointAt(blockCoordinate(key))
	for range r.points {
		m := r.view.snapshot.Members[r.points[i].memberIndex]
		if m.NodeID != failed.NodeID || m.Generation != failed.Generation || m.Address != failed.Address {
			return m, true
		}
		if len(r.view.snapshot.Members) == 1 {
			break
		}
		i = (i + 1) % len(r.points)
	}
	return RoutingMember{}, false
}

func (r *RingView) pointAt(position uint64) int {
	index := sort.Search(len(r.points), func(i int) bool { return r.points[i].coordinate >= position })
	if index == len(r.points) {
		return 0
	}
	return index
}
