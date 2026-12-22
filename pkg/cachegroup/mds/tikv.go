//go:build !notikv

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

package mds

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"math"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	kvErr "github.com/tikv/client-go/v2/error"
	"github.com/tikv/client-go/v2/oracle"
	"github.com/tikv/client-go/v2/txnkv"
	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
)

// TiKVStore is one MDS process identity. The caller owns the TiKV client.
type TiKVStore struct {
	client   *txnkv.Client
	cfg      Config
	instance string
	key      []byte
}
type TiKVLeader struct {
	*TiKVStore
	term uint64
	// Local monotonic deadline, independent of the takeover transaction's StartTS.
	protectUntil atomic.Pointer[time.Time]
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

func NewTiKVStore(client *txnkv.Client, cfg Config) (*TiKVStore, error) {
	if client == nil || cfg.GroupID == "" || !utf8.ValidString(cfg.GroupID) {
		return nil, cg.Invalid
	}
	for _, d := range []time.Duration{cfg.Lease, cfg.TakeoverWindow, cfg.RetryWindow} {
		if d < time.Millisecond || d%time.Millisecond != 0 {
			return nil, cg.Invalid
		}
	}
	key := "jfs:cachegroup:v1:tikv/" + base64.RawURLEncoding.EncodeToString([]byte(cfg.GroupID))
	return &TiKVStore{client, cfg, uuid.NewString(), []byte(key)}, nil
}
func (g *groupState) snapshot(group string) (cg.TopologySnapshot, error) {
	s := cg.TopologySnapshot{GroupID: group, Major: cg.ProtocolMajor, RingSpec: cg.RingSpecV1, Revision: g.Revision}
	if g.Version != 1 || g.Members == nil || g.Receipts == nil || g.Leader.InstanceID == "" || g.Leader.Term == 0 || g.Leader.RenewSeq == 0 || g.Leader.Since.IsZero() {
		return s, ErrCorrupt
	}
	for id, m := range g.Members {
		if id == "" || m.NodeID != id || m.Generation == 0 || m.Weight == 0 || m.Address == "" || m.LastRenewal.IsZero() {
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

// txn runs the decision again on a write conflict. An ambiguous commit is
// returned to the caller, who retains the original operation identity.
func (s *TiKVStore) txn(ctx context.Context, init, write bool, f func(*groupState, time.Time) error) error {
	for ctx.Err() == nil {
		tx, err := s.client.Begin()
		if err != nil {
			return err
		}
		now := time.UnixMilli(oracle.ExtractPhysical(tx.StartTS())).UTC()
		var g groupState
		value, err := tx.Get(ctx, s.key)
		switch {
		case kvErr.IsErrNotFound(err):
			if !init {
				_ = tx.Rollback()
				return ErrUninitialized
			}
			g = groupState{Version: 1, Revision: 1, Leader: LeaderRecord{InstanceID: s.instance, Term: 1, RenewSeq: 1, Since: now}, Members: map[string]cg.MemberRecord{}, Receipts: map[string]storedReceipt{}}
		case err != nil:
			_ = tx.Rollback()
			return err
		default:
			if json.Unmarshal(value.Value, &g) != nil {
				_ = tx.Rollback()
				return ErrCorrupt
			}
			if _, err = g.snapshot(s.cfg.GroupID); err != nil {
				_ = tx.Rollback()
				return err
			}
		}
		if write {
			for id, r := range g.Receipts {
				if !r.Until.After(now) {
					delete(g.Receipts, id)
				}
			}
		}
		if err = f(&g, now); err != nil || !write {
			_ = tx.Rollback()
			return err
		}
		data, err := json.Marshal(g)
		if err == nil && len(data) > 4<<20 {
			err = cg.Busy
		}
		if err == nil {
			err = tx.Set(s.key, data)
		}
		if err != nil {
			_ = tx.Rollback()
			return err
		}
		err = tx.Commit(ctx)
		if !kvErr.IsErrWriteConflict(err) {
			return err
		}
	}
	return ctx.Err()
}

type CommittedView struct {
	Snapshot cg.TopologySnapshot
	Leader   LeaderRecord
	Time     time.Time
}

func (s *TiKVStore) View(ctx context.Context) (v CommittedView, err error) {
	err = s.txn(ctx, false, false, func(g *groupState, now time.Time) error {
		v.Leader = g.Leader
		v.Time = now
		var e error
		v.Snapshot, e = g.snapshot(s.cfg.GroupID)
		return e
	})
	return
}
func (s *TiKVStore) Member(ctx context.Context, id string) (m cg.MemberRecord, revision uint64, err error) {
	err = s.txn(ctx, false, false, func(g *groupState, _ time.Time) error {
		var ok bool
		m, ok = g.Members[id]
		if !ok {
			return ErrConflict
		}
		revision = g.Revision
		return nil
	})
	return
}
func (s *TiKVStore) InstanceID() string { return s.instance }
func (l *TiKVLeader) Term() uint64      { return l.term }

func (s *TiKVStore) Snapshot(ctx context.Context) (ss cg.TopologySnapshot, err error) {
	err = s.txn(ctx, false, false, func(g *groupState, _ time.Time) error { var e error; ss, e = g.snapshot(s.cfg.GroupID); return e })
	return
}
func (s *TiKVStore) leader(term uint64) *TiKVLeader {
	l := &TiKVLeader{TiKVStore: s, term: term}
	until := time.Now().Add(s.cfg.Lease)
	l.protectUntil.Store(&until)
	return l
}

func (s *TiKVStore) Initialize(ctx context.Context) (*TiKVLeader, error) {
	var term uint64
	err := s.txn(ctx, true, true, func(g *groupState, _ time.Time) error {
		if g.Leader.InstanceID != s.instance {
			return ErrFenced
		}
		term = g.Leader.Term
		return nil
	})
	if err != nil {
		return nil, err
	}
	return s.leader(term), nil
}
func (s *TiKVStore) Recover(ctx context.Context) (*TiKVLeader, error) {
	for {
		var old LeaderRecord
		err := s.txn(ctx, false, false, func(g *groupState, _ time.Time) error { old = g.Leader; return nil })
		if err != nil {
			return nil, err
		}
		if old.InstanceID == s.instance {
			return s.leader(old.Term), nil
		}
		if old.Term == math.MaxUint64 {
			return nil, cg.Invalid
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(s.cfg.TakeoverWindow):
		}
		err = s.txn(ctx, false, true, func(g *groupState, now time.Time) error {
			if g.Leader != old {
				return errRetry
			}
			g.Leader = LeaderRecord{InstanceID: s.instance, Term: old.Term + 1, RenewSeq: 1, Since: now}
			return nil
		})
		if errors.Is(err, errRetry) {
			continue
		}
		if err != nil {
			return nil, err
		}
		return s.leader(old.Term + 1), nil
	}
}
func (l *TiKVLeader) update(ctx context.Context, f func(*groupState, time.Time) error) error {
	return l.txn(ctx, false, true, func(g *groupState, now time.Time) error {
		if g.Leader.Term != l.term || g.Leader.InstanceID != l.instance {
			return ErrFenced
		}
		return f(g, now)
	})
}
func (l *TiKVLeader) RenewLeadership(ctx context.Context) error {
	return l.update(ctx, func(g *groupState, _ time.Time) error {
		if g.Leader.RenewSeq == math.MaxUint64 {
			return cg.Invalid
		}
		g.Leader.RenewSeq++
		return nil
	})
}
func (l *TiKVLeader) Renew(ctx context.Context, id string, gen, seq uint64) error {
	if id == "" || gen == 0 || seq == 0 {
		return cg.Invalid
	}
	return l.update(ctx, func(g *groupState, now time.Time) error {
		m := g.Members[id]
		if m.Generation != gen || m.State == cg.Removed || m.RenewSeq > seq {
			return ErrConflict
		}
		if seq > m.RenewSeq {
			m.LastRenewal = now
			m.RenewSeq = seq
			g.Members[id] = m
		}
		return nil
	})
}
func (l *TiKVLeader) Apply(ctx context.Context, caller string, m Mutation) (MutationReceipt, error) {
	var result MutationReceipt
	if caller == "" || m.RequestID == "" || m.NodeID == "" || m.Generation == 0 || m.Operation == expire || !utf8.ValidString(caller) || !utf8.ValidString(m.RequestID) || !utf8.ValidString(m.NodeID) || !utf8.ValidString(m.Address) {
		return result, cg.Invalid
	}
	m.Deadline = m.Deadline.UTC().Truncate(time.Millisecond)
	digest, legacy, err := receiptDigests(caller, m, nil)
	if err != nil {
		return result, err
	}
	err = l.update(ctx, func(g *groupState, now time.Time) error {
		if !m.Deadline.After(now) || m.Deadline.Sub(now) > l.cfg.RetryWindow {
			return ErrExpired
		}
		if r, ok := g.Receipts[m.RequestID]; ok {
			if r.Digest != digest && (legacy == nil || r.Digest != *legacy) {
				return ErrConflict
			}
			result = r.Receipt
			return nil
		}
		if m.ExpectedRevision != 0 && m.ExpectedRevision != g.Revision {
			return ErrConflict
		}
		old := g.Members[m.NodeID]
		next, err := transition(old, m, 0)
		if err != nil {
			return err
		}
		s, err := g.snapshot(l.cfg.GroupID)
		if err != nil {
			return err
		}
		s, err = project(s, old, next)
		if err != nil {
			return err
		}
		if next.LastRenewal.IsZero() {
			next.LastRenewal = now
		}
		g.Members[m.NodeID] = next
		g.Revision = s.Revision
		result = MutationReceipt{caller, m.Operation, s.Revision, next.State}
		g.Receipts[m.RequestID] = storedReceipt{digest, m.Deadline, result}
		return nil
	})
	if err != nil {
		return MutationReceipt{}, err
	}
	return result, nil
}
func (l *TiKVLeader) Expire(ctx context.Context) (int, error) {
	count := 0
	err := l.update(ctx, func(g *groupState, now time.Time) error {
		count = 0
		// Check only after update has fenced stale writers, even during grace.
		if time.Now().Before(*l.protectUntil.Load()) {
			return nil
		}
		for id, m := range g.Members {
			start := m.LastRenewal
			if g.Leader.Since.After(start) {
				start = g.Leader.Since
			}
			if m.State == cg.Removed || now.Before(start.Add(l.cfg.Lease)) {
				continue
			}
			if m.State == cg.Ready {
				if g.Revision == math.MaxUint64 {
					return cg.Invalid
				}
				g.Revision++
			}
			m.State = cg.Removed
			g.Members[id] = m
			count++
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return count, nil
}
func (l *TiKVLeader) Run(ctx context.Context, interval time.Duration) error {
	if interval <= 0 || interval >= l.cfg.Lease || interval >= l.cfg.TakeoverWindow {
		return cg.Invalid
	}
	// Run starts after listen. Protect manual scans as well as the loop.
	until := time.Now().Add(l.cfg.Lease)
	l.protectUntil.Store(&until)
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-t.C:
			attempt, cancel := context.WithTimeout(ctx, interval)
			err := l.RenewLeadership(attempt)
			if err == nil {
				_, err = l.Expire(attempt)
			}
			cancel()
			if err != nil {
				return err
			}
		}
	}
}
