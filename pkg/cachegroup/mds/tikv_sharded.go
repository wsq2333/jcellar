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
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"math"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
)

const (
	shardedKeyPrefix       = "jcellar:cg:v2:tikv/"
	maxReceiptSweepPerTick = 64
)

// ShardedKV abstracts a transactional key-value backend (TiKV in production,
// optimistic in-memory store in unit tests).
type ShardedKV interface {
	Begin() (ShardedTxn, error)
	IsNotFound(error) bool
	IsWriteConflict(error) bool
}

// ShardedTxn represents one optimistic/pessimistic KV transaction.
type ShardedTxn interface {
	Now() time.Time
	Get(ctx context.Context, key []byte) ([]byte, error)
	Set(key, value []byte) error
	Delete(key []byte) error
	ScanPrefix(ctx context.Context, prefix []byte) ([][2][]byte, error)
	Commit(ctx context.Context) error
	Rollback() error
}

// ShardedView is the committed snapshot plus leader metadata read atomically.
type ShardedView struct {
	Snapshot cg.TopologySnapshot
	Leader   LeaderRecord
	Time     time.Time
}

type shardedStoredReceipt struct {
	Digest  [32]byte
	Until   time.Time
	Receipt MutationReceipt
}

// TiKVShardedStore splits group state across disjoint prefix keys so concurrent
// node heartbeats touch independent keys (fixing B9):
//   <prefix>/meta/leader
//   <prefix>/meta/snapshot
//   <prefix>/member/<nodeID>
//   <prefix>/receipt/<reqID>
type TiKVShardedStore struct {
	kv           ShardedKV
	cfg          Config
	ringSpec     string
	instance     string
	prefix       string
	leaderKey    []byte
	snapshotKey  []byte
	memberPrefix []byte
	receiptPfx   []byte
}

// TiKVShardedLeader holds the active term fence for one MDS process.
type TiKVShardedLeader struct {
	*TiKVShardedStore
	term         uint64
	protectUntil atomic.Pointer[time.Time]
}

// NewShardedStore creates a prefix-sharded MDS store backed by kv.
func NewShardedStore(kv ShardedKV, cfg Config) (*TiKVShardedStore, error) {
	if kv == nil || cfg.GroupID == "" || !utf8.ValidString(cfg.GroupID) {
		return nil, cg.Invalid
	}
	for _, d := range []time.Duration{cfg.Lease, cfg.TakeoverWindow, cfg.RetryWindow} {
		if d < time.Millisecond || d%time.Millisecond != 0 {
			return nil, cg.Invalid
		}
	}
	spec := cfg.RingSpec
	if spec == "" {
		spec = cg.RingSpecV1
	}
	if spec != cg.RingSpecV1 && spec != cg.RingSpecV2 {
		return nil, cg.Unsupported
	}
	pfx := shardedKeyPrefix + base64.RawURLEncoding.EncodeToString([]byte(cfg.GroupID)) + "/"
	return &TiKVShardedStore{
		kv:           kv,
		cfg:          cfg,
		ringSpec:     spec,
		instance:     uuid.NewString(),
		prefix:       pfx,
		leaderKey:    []byte(pfx + "meta/leader"),
		snapshotKey:  []byte(pfx + "meta/snapshot"),
		memberPrefix: []byte(pfx + "member/"),
		receiptPfx:   []byte(pfx + "receipt/"),
	}, nil
}

func (s *TiKVShardedStore) memberKey(id string) []byte {
	return []byte(s.prefix + "member/" + id)
}

func (s *TiKVShardedStore) receiptKey(reqID string) []byte {
	return []byte(s.prefix + "receipt/" + reqID)
}

func (s *TiKVShardedStore) InstanceID() string { return s.instance }
func (l *TiKVShardedLeader) Term() uint64      { return l.term }

func (s *TiKVShardedStore) runTxn(ctx context.Context, write bool, f func(ShardedTxn, time.Time) error) error {
	for ctx.Err() == nil {
		tx, err := s.kv.Begin()
		if err != nil {
			return err
		}
		now := tx.Now().UTC().Truncate(time.Millisecond)
		if err = f(tx, now); err != nil || !write {
			_ = tx.Rollback()
			return err
		}
		err = tx.Commit(ctx)
		if !s.kv.IsWriteConflict(err) {
			return err
		}
	}
	return ctx.Err()
}

func (s *TiKVShardedStore) readLeader(ctx context.Context, tx ShardedTxn) (LeaderRecord, error) {
	raw, err := tx.Get(ctx, s.leaderKey)
	if s.kv.IsNotFound(err) {
		return LeaderRecord{}, ErrUninitialized
	}
	if err != nil {
		return LeaderRecord{}, err
	}
	var l LeaderRecord
	if json.Unmarshal(raw, &l) != nil || l.InstanceID == "" || l.Term == 0 || l.RenewSeq == 0 || l.Since.IsZero() {
		return LeaderRecord{}, ErrCorrupt
	}
	return l, nil
}

func (s *TiKVShardedStore) readSnapshot(ctx context.Context, tx ShardedTxn) (cg.TopologySnapshot, error) {
	raw, err := tx.Get(ctx, s.snapshotKey)
	if s.kv.IsNotFound(err) {
		return cg.TopologySnapshot{}, ErrUninitialized
	}
	if err != nil {
		return cg.TopologySnapshot{}, err
	}
	var snap cg.TopologySnapshot
	if json.Unmarshal(raw, &snap) != nil {
		return cg.TopologySnapshot{}, ErrCorrupt
	}
	v, st := (cg.SnapshotView{}).Update(snap, s.cfg.GroupID, snap.RingSpec)
	if st != cg.OK {
		return cg.TopologySnapshot{}, st
	}
	return v.Snapshot(), nil
}

func (s *TiKVShardedStore) readMember(ctx context.Context, tx ShardedTxn, id string) (cg.MemberRecord, bool, error) {
	raw, err := tx.Get(ctx, s.memberKey(id))
	if s.kv.IsNotFound(err) {
		return cg.MemberRecord{}, false, nil
	}
	if err != nil {
		return cg.MemberRecord{}, false, err
	}
	var m cg.MemberRecord
	if json.Unmarshal(raw, &m) != nil || m.NodeID != id || m.Generation == 0 || m.Weight == 0 || m.Address == "" {
		return cg.MemberRecord{}, false, ErrCorrupt
	}
	return m, true, nil
}

func setJSON(tx ShardedTxn, key []byte, v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return tx.Set(key, data)
}

func (s *TiKVShardedStore) View(ctx context.Context) (v ShardedView, err error) {
	err = s.runTxn(ctx, false, func(tx ShardedTxn, now time.Time) error {
		l, e := s.readLeader(ctx, tx)
		if e != nil {
			return e
		}
		ss, e := s.readSnapshot(ctx, tx)
		if e != nil {
			return e
		}
		v = ShardedView{Snapshot: ss, Leader: l, Time: now}
		return nil
	})
	return
}

func (s *TiKVShardedStore) Snapshot(ctx context.Context) (ss cg.TopologySnapshot, err error) {
	err = s.runTxn(ctx, false, func(tx ShardedTxn, _ time.Time) error {
		var e error
		ss, e = s.readSnapshot(ctx, tx)
		return e
	})
	return
}

func (s *TiKVShardedStore) Member(ctx context.Context, id string) (m cg.MemberRecord, rev uint64, err error) {
	err = s.runTxn(ctx, false, func(tx ShardedTxn, _ time.Time) error {
		var ok bool
		var e error
		m, ok, e = s.readMember(ctx, tx, id)
		if e != nil {
			return e
		}
		if !ok {
			return ErrConflict
		}
		ss, e := s.readSnapshot(ctx, tx)
		if e != nil {
			return e
		}
		rev = ss.Revision
		return nil
	})
	return
}

func (s *TiKVShardedStore) newLeader(term uint64) *TiKVShardedLeader {
	l := &TiKVShardedLeader{TiKVShardedStore: s, term: term}
	until := time.Now().Add(s.cfg.Lease)
	l.protectUntil.Store(&until)
	return l
}

func (s *TiKVShardedStore) Initialize(ctx context.Context) (*TiKVShardedLeader, error) {
	var term uint64
	err := s.runTxn(ctx, true, func(tx ShardedTxn, now time.Time) error {
		l, err := s.readLeader(ctx, tx)
		if err == nil {
			if l.InstanceID != s.instance {
				return ErrFenced
			}
			term = l.Term
			return nil
		}
		if !errors.Is(err, ErrUninitialized) {
			return err
		}
		leader := LeaderRecord{InstanceID: s.instance, Term: 1, RenewSeq: 1, Since: now}
		snap := cg.TopologySnapshot{
			Major:    cg.ProtocolMajor,
			GroupID:  s.cfg.GroupID,
			Revision: 1,
			RingSpec: s.ringSpec,
			Members:  []cg.RoutingMember{},
		}
		if err = setJSON(tx, s.leaderKey, leader); err != nil {
			return err
		}
		if err = setJSON(tx, s.snapshotKey, snap); err != nil {
			return err
		}
		term = 1
		return nil
	})
	if err != nil {
		return nil, err
	}
	return s.newLeader(term), nil
}

func (s *TiKVShardedStore) Recover(ctx context.Context) (*TiKVShardedLeader, error) {
	for {
		var old LeaderRecord
		err := s.runTxn(ctx, false, func(tx ShardedTxn, _ time.Time) error {
			var e error
			old, e = s.readLeader(ctx, tx)
			return e
		})
		if err != nil {
			return nil, err
		}
		if old.InstanceID == s.instance {
			return s.newLeader(old.Term), nil
		}
		if old.Term == math.MaxUint64 {
			return nil, cg.Invalid
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(s.cfg.TakeoverWindow):
		}
		err = s.runTxn(ctx, true, func(tx ShardedTxn, now time.Time) error {
			cur, e := s.readLeader(ctx, tx)
			if e != nil {
				return e
			}
			if cur != old {
				return errRetry
			}
			next := LeaderRecord{InstanceID: s.instance, Term: old.Term + 1, RenewSeq: 1, Since: now}
			return setJSON(tx, s.leaderKey, next)
		})
		if errors.Is(err, errRetry) {
			continue
		}
		if err != nil {
			return nil, err
		}
		return s.newLeader(old.Term + 1), nil
	}
}

func (l *TiKVShardedLeader) fencedLeader(ctx context.Context, tx ShardedTxn) (LeaderRecord, error) {
	rec, err := l.readLeader(ctx, tx)
	if err != nil {
		return LeaderRecord{}, err
	}
	if rec.Term != l.term || rec.InstanceID != l.instance {
		return LeaderRecord{}, ErrFenced
	}
	return rec, nil
}

// Renew reads meta/leader (fencing only, NO write) and updates ONLY member/<id>,
// allowing 100+ nodes to renew concurrently with zero write conflicts (B9).
func (l *TiKVShardedLeader) Renew(ctx context.Context, id string, gen, seq uint64) error {
	if id == "" || gen == 0 || seq == 0 {
		return cg.Invalid
	}
	return l.runTxn(ctx, true, func(tx ShardedTxn, now time.Time) error {
		if _, err := l.fencedLeader(ctx, tx); err != nil {
			return err
		}
		m, ok, err := l.readMember(ctx, tx, id)
		if err != nil {
			return err
		}
		if !ok || m.Generation != gen || m.State == cg.Removed || m.RenewSeq > seq {
			return ErrConflict
		}
		if seq > m.RenewSeq {
			m.LastRenewal = now
			m.RenewSeq = seq
			return setJSON(tx, l.memberKey(id), m)
		}
		return nil
	})
}

func (l *TiKVShardedLeader) Apply(ctx context.Context, caller string, m Mutation) (MutationReceipt, error) {
	var result MutationReceipt
	if caller == "" || m.RequestID == "" || m.NodeID == "" || m.Generation == 0 || m.Operation == expire ||
		!utf8.ValidString(caller) || !utf8.ValidString(m.RequestID) || !utf8.ValidString(m.NodeID) || !utf8.ValidString(m.Address) {
		return result, cg.Invalid
	}
	m.Deadline = m.Deadline.UTC().Truncate(time.Millisecond)
	digest, legacy, err := receiptDigests(caller, m, nil)
	if err != nil {
		return result, err
	}
	err = l.runTxn(ctx, true, func(tx ShardedTxn, now time.Time) error {
		if _, err := l.fencedLeader(ctx, tx); err != nil {
			return err
		}
		if !m.Deadline.After(now) || m.Deadline.Sub(now) > l.cfg.RetryWindow {
			return ErrExpired
		}
		if raw, err := tx.Get(ctx, l.receiptKey(m.RequestID)); err == nil {
			var r shardedStoredReceipt
			if json.Unmarshal(raw, &r) != nil {
				return ErrCorrupt
			}
			if r.Until.After(now) {
				if r.Digest != digest && (legacy == nil || r.Digest != *legacy) {
					return ErrConflict
				}
				result = r.Receipt
				return nil
			}
		} else if !l.kv.IsNotFound(err) {
			return err
		}

		snap, err := l.readSnapshot(ctx, tx)
		if err != nil {
			return err
		}
		if m.ExpectedRevision != 0 && m.ExpectedRevision != snap.Revision {
			return ErrConflict
		}
		old, _, err := l.readMember(ctx, tx, m.NodeID)
		if err != nil {
			return err
		}
		next, err := transition(old, m, 0)
		if err != nil {
			return err
		}
		updated, err := project(snap, old, next)
		if err != nil {
			return err
		}
		if next.LastRenewal.IsZero() {
			next.LastRenewal = now
		}
		if err = setJSON(tx, l.memberKey(m.NodeID), next); err != nil {
			return err
		}
		if updated.Revision != snap.Revision {
			if err = setJSON(tx, l.snapshotKey, updated); err != nil {
				return err
			}
		}
		result = MutationReceipt{Caller: caller, Operation: m.Operation, Revision: updated.Revision, State: next.State}
		return setJSON(tx, l.receiptKey(m.RequestID), shardedStoredReceipt{Digest: digest, Until: m.Deadline, Receipt: result})
	})
	if err != nil {
		return MutationReceipt{}, err
	}
	return result, nil
}

// RenewAndExpire merges leadership renewal, expired-member reaping, and bounded
// expired-receipt cleanup into a single TiKV transaction (halving tick txns).
func (l *TiKVShardedLeader) RenewAndExpire(ctx context.Context) (int, error) {
	expiredCount := 0
	err := l.runTxn(ctx, true, func(tx ShardedTxn, now time.Time) error {
		expiredCount = 0
		rec, err := l.fencedLeader(ctx, tx)
		if err != nil {
			return err
		}
		if rec.RenewSeq == math.MaxUint64 {
			return cg.Invalid
		}
		rec.RenewSeq++
		if err = setJSON(tx, l.leaderKey, rec); err != nil {
			return err
		}

		// Bounded lazy sweep of expired receipts.
		receipts, err := tx.ScanPrefix(ctx, l.receiptPfx)
		if err != nil {
			return err
		}
		swept := 0
		for _, kv := range receipts {
			if swept >= maxReceiptSweepPerTick {
				break
			}
			var r shardedStoredReceipt
			if json.Unmarshal(kv[1], &r) == nil && !r.Until.After(now) {
				if err = tx.Delete(kv[0]); err != nil {
					return err
				}
				swept++
			}
		}

		if pu := l.protectUntil.Load(); pu != nil && time.Now().Before(*pu) {
			return nil
		}
		members, err := tx.ScanPrefix(ctx, l.memberPrefix)
		if err != nil {
			return err
		}
		var snap *cg.TopologySnapshot
		snapDirty := false
		for _, kv := range members {
			var m cg.MemberRecord
			if json.Unmarshal(kv[1], &m) != nil {
				return ErrCorrupt
			}
			start := m.LastRenewal
			if rec.Since.After(start) {
				start = rec.Since
			}
			if m.State == cg.Removed || now.Before(start.Add(l.cfg.Lease)) {
				continue
			}
			if m.State == cg.Ready {
				if snap == nil {
					ss, e := l.readSnapshot(ctx, tx)
					if e != nil {
						return e
					}
					snap = &ss
				}
				updated, e := project(*snap, m, cg.MemberRecord{RoutingMember: m.RoutingMember, State: cg.Removed})
				if e != nil {
					return e
				}
				snap = &updated
				snapDirty = true
			}
			m.State = cg.Removed
			if err = setJSON(tx, kv[0], m); err != nil {
				return err
			}
			expiredCount++
		}
		if snapDirty && snap != nil {
			return setJSON(tx, l.snapshotKey, *snap)
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return expiredCount, nil
}

func (l *TiKVShardedLeader) Run(ctx context.Context, interval time.Duration) error {
	if interval <= 0 || interval >= l.cfg.Lease || interval >= l.cfg.TakeoverWindow {
		return cg.Invalid
	}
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
			_, err := l.RenewAndExpire(attempt)
			cancel()
			if err != nil {
				return err
			}
		}
	}
}
