/*
 * Copyright 2026 jcellar contributors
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

package mds

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"math"
	"math/rand/v2"
	"slices"
	"sync"
	"time"

	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
)

// termGrace belongs to one store (one process identity), not to the
// short-lived leader handles recreated after a failed tick.
type termGrace struct {
	mu      sync.Mutex
	term    uint64
	until   time.Time
	started bool
}

func (g *termGrace) protect(term uint64, lease time.Duration, starting bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	// Give manual scans a lease after acquisition, then one full lease
	// after the listener starts. Retries cannot move either deadline.
	if term < g.term || term == g.term && (!starting || g.started) {
		return
	}
	g.term = term
	g.started = starting
	g.until = time.Now().Add(lease)
}

func (g *termGrace) active(term uint64) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return term == g.term && time.Now().Before(g.until)
}

type storedReceipt struct {
	Digest  [32]byte
	Until   time.Time
	Receipt MutationReceipt
}
type groupState struct {
	Version  uint32
	Leader   LeaderRecord
	Revision uint64
	Members  map[string]cg.MemberRecord
	Receipts map[string]storedReceipt
}

func (g *groupState) snapshot(group string) (cg.TopologySnapshot, error) {
	s := cg.TopologySnapshot{GroupID: group, Major: cg.ProtocolMajor, RingSpec: cg.RingSpecV1, Revision: g.Revision}
	if g.Leader.Frozen || g.Version != 1 || g.Members == nil || g.Receipts == nil || g.Leader.InstanceID == "" || g.Leader.Term == 0 || g.Leader.RenewSeq == 0 || g.Leader.Since.IsZero() {
		return s, ErrCorrupt
	}
	for id, m := range g.Members {
		if id == "" || m.NodeID != id || m.Generation == 0 || m.Weight == 0 || !cg.ValidNodeAddress(m.Address) || m.LastRenewal.IsZero() {
			return s, ErrCorrupt
		}
		switch m.State {
		case cg.Ready:
			s.Members = append(s.Members, m.RoutingMember)
		case cg.Joining, cg.Draining, cg.Removed:
		default:
			return s, ErrCorrupt
		}
	}
	v, st := (cg.SnapshotView{}).Update(s, group, cg.RingSpecV1)
	if st != cg.OK {
		return s, st
	}
	if _, st = cg.BuildRing(v); st != cg.OK {
		return s, st
	}
	return v.Snapshot(), nil
}

func runTiKVTxn(ctx context.Context, kv ShardedKV, write bool, f func(ShardedTxn, time.Time) error) error {
	for delay := time.Millisecond; ctx.Err() == nil; delay = min(50*time.Millisecond, delay*2) {
		tx, err := kv.Begin()
		if err != nil {
			return err
		}
		now := tx.Now().UTC().Truncate(time.Millisecond)
		if err = f(tx, now); err == nil {
			err = ctx.Err()
		}
		if err != nil || !write {
			_ = tx.Rollback()
			return err
		}
		err = tx.Commit(ctx)
		if !kv.IsWriteConflict(err) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay/2 + rand.N(delay/2)):
		}
	}
	return ctx.Err()
}

func prefixEndKey(prefix []byte) []byte {
	end := slices.Clone(prefix)
	for i := len(end) - 1; i >= 0; i-- {
		end[i]++
		if end[i] != 0 {
			return end[:i+1]
		}
	}
	return nil
}

type groupFormat struct {
	Layout                   string
	FenceVersion, RenewSlots int
	RingSpec                 string
	Timing                   [32]byte
}

func (c Config) TimingDigest() [32]byte {
	data, _ := json.Marshal([5]time.Duration{c.Lease, c.TakeoverWindow, c.RetryWindow, c.RenewInterval, c.ElectionTimeout})
	return sha256.Sum256(data)
}

func (c Config) format(sharded bool) groupFormat {
	f := groupFormat{Layout: "v1", RingSpec: c.RingSpec, Timing: c.TimingDigest()}
	if f.RingSpec == "" {
		f.RingSpec = cg.RingSpecV1
	}
	if sharded {
		f.Layout = "v2"
		f.FenceVersion = 1
		f.RenewSlots = renewSlots
	}
	return f
}
func groupSuffix(group string) string { return base64.RawURLEncoding.EncodeToString([]byte(group)) }
func formatKey(group string) []byte   { return []byte("jcellar:cg:format/" + groupSuffix(group)) }
func singleKey(group string) []byte   { return []byte("jfs:cachegroup:v1:tikv/" + groupSuffix(group)) }

func checkFormat(ctx context.Context, kv ShardedKV, tx ShardedTxn, cfg Config, sharded bool) error {
	raw, err := tx.Get(ctx, formatKey(cfg.GroupID))
	if kv.IsNotFound(err) {
		return ErrUninitialized
	}
	if err != nil {
		return err
	}
	var got groupFormat
	if json.Unmarshal(raw, &got) != nil {
		return ErrCorrupt
	}
	if got != cfg.format(sharded) {
		return cg.Invalid
	}
	return nil
}

// Only Initialize and Recover may bind an existing, quiesced legacy group.
// Both layouts write the very same marker even when their data keys are disjoint.
func openGroup(ctx context.Context, kv ShardedKV, cfg Config, instance string, s *TiKVShardedStore, create bool) (LeaderRecord, error) {
	var leader LeaderRecord
	err := runTiKVTxn(ctx, kv, true, func(tx ShardedTxn, now time.Time) error {
		err := checkFormat(ctx, kv, tx, cfg, s != nil)
		legacy := errors.Is(err, ErrUninitialized)
		if err != nil && !legacy {
			return err
		}
		key := singleKey(cfg.GroupID)
		raw, err := tx.Get(ctx, key)
		single := err == nil
		if err != nil && !kv.IsNotFound(err) {
			return err
		}
		prefix := []byte(shardedKeyPrefix + groupSuffix(cfg.GroupID) + "/")
		sharded := false
		if err = tx.Walk(ctx, prefix, prefixEndKey(prefix), func(_, _ []byte) bool { sharded = true; return false }); err != nil {
			return err
		}
		switch {
		case single && sharded:
			return ErrCorrupt
		case !single && !sharded:
			if !legacy {
				return ErrCorrupt
			}
			if !create {
				return ErrUninitialized
			}
			leader = LeaderRecord{InstanceID: instance, Term: 1, RenewSeq: 1, Since: now}
			if s == nil {
				g := groupState{Version: 1, Revision: 1, Leader: leader, Members: map[string]cg.MemberRecord{}, Receipts: map[string]storedReceipt{}}
				if err = setJSON(tx, key, g); err != nil {
					return err
				}
			} else {
				snap := cg.TopologySnapshot{Major: cg.ProtocolMajor, GroupID: cfg.GroupID, Revision: 1, RingSpec: s.ringSpec, Members: []cg.RoutingMember{}}
				if err = setJSON(tx, s.snapshotKey, snap); err != nil {
					return err
				}
			}
		case sharded != (s != nil):
			return cg.Invalid
		case single:
			var g groupState
			if json.Unmarshal(raw, &g) != nil {
				return ErrCorrupt
			}
			if _, err = g.snapshot(cfg.GroupID); err != nil {
				return err
			}
			leader = g.Leader
		default:
			leader, err = s.validateGroup(ctx, tx, legacy)
			if errors.Is(err, ErrUninitialized) {
				return ErrCorrupt
			}
			if err != nil {
				return err
			}
			if legacy {
				if leader.Term == math.MaxUint64 {
					return cg.Invalid
				}
				leader.Frozen = true
			}
		}
		if !legacy {
			return nil
		}
		if s != nil {
			if err = setJSON(tx, s.leaderKey, leader); err != nil {
				return err
			}
			if err = s.resetFences(tx, leader.Term); err != nil {
				return err
			}
		}
		return setJSON(tx, formatKey(cfg.GroupID), cfg.format(s != nil))
	})
	return leader, err
}

func validMemberState(state cg.MemberState) bool {
	switch state {
	case cg.Joining, cg.Ready, cg.Draining, cg.Removed:
		return true
	}
	return false
}

func (s *TiKVShardedStore) readMembers(ctx context.Context, tx ShardedTxn) ([]cg.MemberRecord, error) {
	var records []cg.MemberRecord
	var invalid bool
	err := tx.Walk(ctx, s.memberPrefix, prefixEndKey(s.memberPrefix), func(k, v []byte) bool {
		var m cg.MemberRecord
		if json.Unmarshal(v, &m) != nil || !validMemberState(m.State) || m.NodeID == "" || !bytes.Equal(k, s.memberKey(m.NodeID)) || m.Generation == 0 || m.Weight == 0 || !cg.ValidNodeAddress(m.Address) || m.LastRenewal.IsZero() {
			invalid = true
			return false
		}
		records = append(records, m)
		return true
	})
	if invalid {
		return nil, ErrCorrupt
	}
	return records, err
}

func (s *TiKVShardedStore) validateGroup(ctx context.Context, tx ShardedTxn, legacy bool) (LeaderRecord, error) {
	leader, err := s.readLeader(ctx, tx)
	if err != nil {
		return leader, err
	}
	snap, err := s.readSnapshot(ctx, tx)
	if err != nil {
		return leader, err
	}
	members, err := s.readMembers(ctx, tx)
	if err != nil {
		return leader, err
	}
	ready, st := cg.ReadyMembers(members)
	if st != cg.OK || !slices.Equal(ready, snap.Members) {
		return leader, ErrCorrupt
	}
	view, st := (cg.SnapshotView{}).Update(snap, s.cfg.GroupID, s.ringSpec)
	if st != cg.OK {
		return leader, ErrCorrupt
	}
	if _, st = cg.BuildRing(view); st != cg.OK {
		return leader, ErrCorrupt
	}
	p := []byte(s.prefix + "fence/")
	count := 0
	err = tx.Walk(ctx, p, prefixEndKey(p), func(k, v []byte) bool {
		var f termFence
		if legacy || count > sweepSlot || !bytes.Equal(k, s.fenceKey(count)) || json.Unmarshal(v, &f) != nil || f.Term != leader.Term || f.StartTS == 0 {
			count = -1
			return false
		}
		count++
		return true
	})
	if err != nil {
		return leader, err
	}
	if legacy {
		if count != 0 || leader.Frozen {
			return leader, ErrCorrupt
		}
		if _, e := tx.Get(ctx, s.cursorKey()); !s.kv.IsNotFound(e) {
			if e != nil {
				return leader, e
			}
			return leader, ErrCorrupt
		}
	} else if count != sweepSlot+1 {
		return leader, ErrCorrupt
	}
	return leader, nil
}

// compareAndSwapTiming requires all writers stopped and in-flight commits
// drained. The format key is deliberately read-only on normal request paths.
func compareAndSwapTiming(ctx context.Context, kv ShardedKV, old, next Config, sharded bool) error {
	if old.GroupID != next.GroupID || old.format(sharded).RingSpec != next.format(sharded).RingSpec {
		return cg.Invalid
	}
	return runTiKVTxn(ctx, kv, true, func(tx ShardedTxn, _ time.Time) error {
		if err := checkFormat(ctx, kv, tx, old, sharded); err != nil {
			return err
		}
		return setJSON(tx, formatKey(old.GroupID), next.format(sharded))
	})
}
