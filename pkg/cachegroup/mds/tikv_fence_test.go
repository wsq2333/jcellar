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
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
)

// Interpose on the first commit only. Retried attempts get a fresh snapshot.
type commitHook struct {
	ShardedKV
	hook func(context.Context, ShardedTxn) error
}
type hookedTxn struct {
	ShardedTxn
	hook func(context.Context, ShardedTxn) error
}

func (k *commitHook) Begin() (ShardedTxn, error) {
	tx, err := k.ShardedKV.Begin()
	if err != nil || k.hook == nil {
		return tx, err
	}
	hook := k.hook
	k.hook = nil
	return &hookedTxn{tx, hook}, nil
}
func (t *hookedTxn) Commit(ctx context.Context) error { return t.hook(ctx, t.ShardedTxn) }

func newGroup(t testing.TB, kv ShardedKV) (*TiKVShardedLeader, *TiKVShardedStore) {
	t.Helper()
	cfg := shardedCfg(cg.RingSpecV2)
	cfg.GroupID = uuid.NewString()
	a, err := NewShardedStore(kv, cfg)
	if err != nil {
		t.Fatal(err)
	}
	b, err := NewShardedStore(kv, cfg)
	if err != nil {
		t.Fatal(err)
	}
	l, err := a.Initialize(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	return l, b
}

func TestTiKVSnapshotIsolationModel(t *testing.T) {
	kv := newMemShardedKV()
	ctx := t.Context()
	a, _ := kv.Begin()
	b, _ := kv.Begin()
	_ = b.Set([]byte("leader"), []byte("new"))
	if err := b.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Get(ctx, []byte("leader")); !kv.IsNotFound(err) {
		t.Fatal("non-repeatable snapshot", err)
	}
	_ = a.Set([]byte("member"), []byte("old"))
	if err := a.Commit(ctx); err != nil {
		t.Fatal("ordinary reads must not cause a write conflict", err)
	}
}

func TestTiKVShardedCommitBarrier(t *testing.T) { testCommitBarrier(t, newMemShardedKV()) }
func testCommitBarrier(t *testing.T, kv ShardedKV) {
	for _, op := range []string{"renew", "apply", "replay", "tick", "gc"} {
		t.Run(op, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			old, b := newGroup(t, kv)
			req := request("node", Register)
			receipt, err := old.Apply(ctx, "node", req)
			if err != nil {
				t.Fatal(err)
			}
			var next *TiKVShardedLeader
			old.kv = &commitHook{kv, func(ctx context.Context, tx ShardedTxn) error {
				var err error
				next, err = b.Recover(ctx)
				if err != nil {
					t.Fatal(err)
				}
				return tx.Commit(ctx)
			}}
			switch op {
			case "renew":
				err = old.Renew(ctx, "node", 1, 1)
			case "apply":
				_, err = old.Apply(ctx, "node", request("node", MarkReady))
			case "replay":
				_, err = old.Apply(ctx, "node", req)
			case "tick":
				_, err = old.RenewAndExpire(ctx)
			case "gc":
				_, err = old.sweepReceipts(ctx)
			}
			if !errors.Is(err, ErrFenced) || next == nil || next.Term() != 2 {
				t.Fatal("late commit", op, err)
			}
			m, rev, err := b.Member(ctx, "node")
			if err != nil || m.RenewSeq != 0 || m.State != cg.Joining || rev != 1 {
				t.Fatal(m, rev, err)
			}
			if got, err := next.Apply(ctx, "node", req); err != nil || got != receipt {
				t.Fatal("replay", got, err)
			}
		})
	}
}

func TestTiKVShardedExpectedRevision(t *testing.T) { testExpectedRevision(t, newMemShardedKV()) }
func testExpectedRevision(t *testing.T, kv ShardedKV) {
	ctx := t.Context()
	l, _ := newGroup(t, kv)
	if _, err := l.Apply(ctx, "a", request("a", Register)); err != nil {
		t.Fatal(err)
	}
	m := request("b", Register)
	m.ExpectedRevision = 1
	l.kv = &commitHook{kv, func(ctx context.Context, tx ShardedTxn) error {
		if _, err := l.Apply(ctx, "a", request("a", MarkReady)); err != nil {
			t.Fatal(err)
		}
		return tx.Commit(ctx)
	}}
	if _, err := l.Apply(ctx, "b", m); !errors.Is(err, ErrConflict) {
		t.Fatal("stale precondition", err)
	}
	if _, _, err := l.Member(ctx, "b"); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
}

func TestTiKVShardedFreezeResume(t *testing.T) { testFreezeResume(t, newMemShardedKV()) }
func testFreezeResume(t *testing.T, kv ShardedKV) {
	ctx := t.Context()
	old, b := newGroup(t, kv)
	v, err := old.View(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = old.RenewAndExpire(ctx); err != nil {
		t.Fatal(err)
	}
	if err = b.changePhase(ctx, v.Leader); !errors.Is(err, errRetry) {
		t.Fatal("stale observation", err)
	}
	v, err = old.View(ctx)
	if err != nil {
		t.Fatal(err)
	}
	lost := func(ctx context.Context, tx ShardedTxn) error {
		if err := tx.Commit(ctx); err != nil {
			return err
		}
		return errors.New("commit reply lost")
	}
	b.kv = &commitHook{kv, lost}
	if err = b.changePhase(ctx, v.Leader); err != nil {
		t.Fatal(err)
	}
	if _, err = old.Initialize(ctx); !errors.Is(err, ErrFenced) {
		t.Fatal("original owner bypassed freeze", err)
	}
	if err = old.Renew(ctx, "node", 1, 1); !errors.Is(err, cg.Unavailable) {
		t.Fatal(err)
	}
	// B disappears after freeze. C loses the activation acknowledgement.
	c, _ := NewShardedStore(kv, b.cfg)
	frozen, err := c.View(ctx)
	if err != nil || !frozen.Leader.Frozen {
		t.Fatal(frozen, err)
	}
	c.kv = &commitHook{kv, lost}
	if err = c.changePhase(ctx, frozen.Leader); err != nil {
		t.Fatal(err)
	}
	if err = b.changePhase(ctx, frozen.Leader); !errors.Is(err, ErrFenced) {
		t.Fatal(err)
	}
	active, err := c.Recover(ctx)
	if err != nil || active.Term() != 2 {
		t.Fatal("ambiguous activation advanced twice", err)
	}
}

func TestTiKVShardedConcurrentCandidates(t *testing.T) {
	testConcurrentCandidates(t, newMemShardedKV())
}
func testConcurrentCandidates(t *testing.T, kv ShardedKV) {
	ctx := t.Context()
	a, b := newGroup(t, kv)
	c, _ := NewShardedStore(kv, b.cfg)
	v, err := a.View(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err = b.changePhase(ctx, v.Leader); err != nil {
		t.Fatal(err)
	}
	frozen := v.Leader
	frozen.Frozen = true
	// Both read the same frozen term; C commits while B is paused.
	b.kv = &commitHook{kv, func(ctx context.Context, tx ShardedTxn) error {
		next, e := c.Recover(ctx)
		if e != nil || next.Term() != 2 {
			t.Fatal(e)
		}
		return tx.Commit(ctx)
	}}
	if err = b.changePhase(ctx, frozen); !errors.Is(err, ErrFenced) {
		t.Fatal(err)
	}
	got, err := a.View(ctx)
	if err != nil || got.Leader.InstanceID != c.instance || got.Leader.Term != 2 {
		t.Fatal(got, err)
	}
}

func TestTiKVShardedExpiryRechecksRenewal(t *testing.T) {
	ctx := t.Context()
	kv := newMemShardedKV()
	l, _ := newGroup(t, kv)
	for _, op := range []Operation{Register, MarkReady} {
		if _, err := l.Apply(ctx, "a", request("a", op)); err != nil {
			t.Fatal(err)
		}
	}
	future := kv.nowFn().Add(16 * time.Second)
	kv.nowFn = func() time.Time { return future }
	l.grace.until = time.Time{}
	l.kv = &commitHook{kv, func(ctx context.Context, tx ShardedTxn) error {
		if err := l.Renew(ctx, "a", 1, 1); err != nil {
			t.Fatal(err)
		}
		return tx.Commit(ctx)
	}}
	if n, err := l.RenewAndExpire(ctx); err != nil || n != 0 {
		t.Fatal(n, err)
	}
	m, rev, err := l.Member(ctx, "a")
	if err != nil || rev != 2 || m.State != cg.Ready || m.RenewSeq != 1 {
		t.Fatal(m, rev, err)
	}
}

func TestTiKVShardedSlotLimits(t *testing.T) {
	kv := newMemShardedKV()
	l, _ := newGroup(t, kv)
	ctx := t.Context()
	for range renewSlots {
		<-l.slots
	}
	before := kv.txns.Load()
	if err := l.Renew(ctx, "a", 1, 1); err != cg.Busy || kv.txns.Load() != before {
		t.Fatal(err)
	}
	l.slots <- 1
	delete(kv.data, string(l.fenceKey(1)))
	if err := l.Renew(ctx, "a", 1, 1); err != ErrCorrupt || len(l.slots) != 1 {
		t.Fatal(err)
	}
	kv.data[string(l.fenceKey(1))] = []byte(`{"Term":9,"StartTS":1}`)
	if err := l.Renew(ctx, "a", 1, 1); err != ErrCorrupt || len(l.slots) != 1 {
		t.Fatal(err)
	}
}

func TestTiKVShardedReplayPreservesDeadlineAndLease(t *testing.T) {
	kv := newMemShardedKV()
	a, _ := newGroup(t, kv)
	ctx := t.Context()
	m := request("n", Register)
	first, err := a.Apply(ctx, "n", m)
	if err != nil {
		t.Fatal(err)
	}
	if err = a.Renew(ctx, "n", 1, 1); err != nil {
		t.Fatal(err)
	}
	key := string(a.receiptKey(m.RequestID))
	saved := string(kv.data[key])
	member := string(kv.data[string(a.memberKey("n"))])
	fence := string(kv.data[string(a.fenceKey(projectionSlot))])
	now := kv.nowFn().Add(time.Second)
	kv.nowFn = func() time.Time { return now }
	if r, e := a.Apply(ctx, "n", m); e != nil || r != first {
		t.Fatal(r, e)
	}
	if err = a.Renew(ctx, "n", 1, 1); err != nil {
		t.Fatal(err)
	}
	if saved != string(kv.data[key]) || member != string(kv.data[string(a.memberKey("n"))]) || fence == string(kv.data[string(a.fenceKey(projectionSlot))]) {
		t.Fatal("replay changed business data or skipped fence")
	}
	now = m.Deadline.Add(time.Millisecond)
	if _, err = a.Apply(ctx, "n", m); err != ErrExpired {
		t.Fatal("GC lag prolonged replay window", err)
	}
}

func TestTiKVShardedLostBusinessAck(t *testing.T) { testLostBusinessAck(t, newMemShardedKV()) }
func testLostBusinessAck(t *testing.T, kv ShardedKV) {
	ctx := t.Context()
	a, b := newGroup(t, kv)
	if _, err := a.Apply(ctx, "node", request("node", Register)); err != nil {
		t.Fatal(err)
	}
	m := request("node", MarkReady)
	m.ExpectedRevision = 1
	lost := errors.New("commit response dropped")
	a.kv = &commitHook{kv, func(ctx context.Context, tx ShardedTxn) error {
		if err := tx.Commit(ctx); err != nil {
			return err
		}
		return lost
	}}
	if r, err := a.Apply(ctx, "node", m); !errors.Is(err, lost) || r != (MutationReceipt{}) {
		t.Fatal("ambiguous write acknowledged", r, err)
	}
	next, err := b.Recover(ctx)
	if err != nil {
		t.Fatal(err)
	}
	r, err := next.Apply(ctx, "node", m)
	if err != nil || r.Revision != 2 || r.State != cg.Ready {
		t.Fatal(r, err)
	}
	if _, err = next.Apply(ctx, "other", m); !errors.Is(err, ErrConflict) {
		t.Fatal("caller changed", err)
	}
	if v, e := b.View(ctx); e != nil || v.Snapshot.Revision != 2 || len(v.Snapshot.Members) != 1 {
		t.Fatal(v, e)
	}
}

func TestTiKVPreparedElectionRechecksLeader(t *testing.T) {
	testPreparedElection(t, newMemShardedKV())
}

func testPreparedElection(t *testing.T, kv ShardedKV) {
	ctx := t.Context()
	old, b := newGroup(t, kv)
	startup, stop := context.WithCancel(ctx)
	resume, err := old.PrepareElection(startup, false)
	stop()
	if err != nil {
		t.Fatal(err)
	}
	take, err := b.PrepareElection(ctx, false)
	if err != nil {
		t.Fatal(err)
	}
	leader, err := take(ctx)
	if err != nil || leader.Term() != 2 {
		t.Fatal("takeover", err)
	}
	if _, err = resume(ctx); !errors.Is(err, ErrFenced) {
		t.Fatal("stale local leader", err)
	}
	again, err := b.PrepareElection(ctx, false)
	if err != nil {
		t.Fatal(err)
	}
	v, err := b.View(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err = b.changePhase(ctx, v.Leader); err != nil {
		t.Fatal(err)
	}
	if _, err = again(ctx); !errors.Is(err, ErrFenced) {
		t.Fatal("resumed frozen leader", err)
	}
}
