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
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
)

var (
	errMemNotFound = errors.New("not found")
	errMemConflict = errors.New("write conflict")
)

type memShardedKV struct {
	mu        sync.Mutex
	data      map[string][]byte
	ver       map[string]uint64
	seq       uint64
	nowFn     func() time.Time
	conflicts atomic.Int64
	txns      atomic.Int64
}

func newMemShardedKV() *memShardedKV {
	now := time.Now().UTC().Truncate(time.Millisecond)
	return &memShardedKV{
		data:  make(map[string][]byte),
		ver:   make(map[string]uint64),
		nowFn: func() time.Time { return now },
	}
}

func (m *memShardedKV) IsNotFound(err error) bool      { return errors.Is(err, errMemNotFound) }
func (m *memShardedKV) IsWriteConflict(err error) bool { return errors.Is(err, errMemConflict) }

func (m *memShardedKV) Begin() (ShardedTxn, error) {
	ts := m.txns.Add(1)
	m.mu.Lock()
	snapshot := maps.Clone(m.data)
	snapVer := m.seq
	now := m.nowFn()
	m.mu.Unlock()
	return &memShardedTxn{
		kv:       m,
		startVer: snapVer,
		now:      now,
		snapshot: snapshot,
		ts:       uint64(ts),
		writes:   make(map[string][]byte),
		deletes:  make(map[string]bool),
	}, nil
}

type memShardedTxn struct {
	kv       *memShardedKV
	startVer uint64
	now      time.Time
	snapshot map[string][]byte
	ts       uint64
	writes   map[string][]byte
	deletes  map[string]bool
}

func (t *memShardedTxn) StartTS() uint64 { return t.ts }
func (t *memShardedTxn) Now() time.Time  { return t.now }

func (t *memShardedTxn) Prefetch(ctx context.Context, keys ...[]byte) error { return ctx.Err() }

func (t *memShardedTxn) Get(_ context.Context, key []byte) ([]byte, error) {
	ks := string(key)
	if t.deletes[ks] {
		return nil, errMemNotFound
	}
	if v, ok := t.writes[ks]; ok {
		return slices.Clone(v), nil
	}
	v, ok := t.snapshot[ks]
	if !ok {
		return nil, errMemNotFound
	}
	return slices.Clone(v), nil
}

func (t *memShardedTxn) Set(key, value []byte) error {
	ks := string(key)
	delete(t.deletes, ks)
	t.writes[ks] = slices.Clone(value)
	return nil
}

func (t *memShardedTxn) Delete(key []byte) error {
	ks := string(key)
	delete(t.writes, ks)
	t.deletes[ks] = true
	return nil
}

func (t *memShardedTxn) Walk(ctx context.Context, start, end []byte, visit func([]byte, []byte) bool) error {
	data := t.snapshot
	for _, k := range slices.Sorted(maps.Keys(data)) {
		if err := ctx.Err(); err != nil {
			return err
		}
		key := []byte(k)
		if bytes.Compare(key, start) >= 0 && (end == nil || bytes.Compare(key, end) < 0) && !visit(key, data[k]) {
			break
		}
	}
	return ctx.Err()
}

func (t *memShardedTxn) Commit(_ context.Context) error {
	t.kv.mu.Lock()
	defer t.kv.mu.Unlock()
	// SI does not validate ordinary reads at commit.
	for k := range t.writes {
		if t.kv.ver[k] > t.startVer {
			t.kv.conflicts.Add(1)
			return errMemConflict
		}
	}
	for k := range t.deletes {
		if t.kv.ver[k] > t.startVer {
			t.kv.conflicts.Add(1)
			return errMemConflict
		}
	}
	t.kv.seq++
	for k, v := range t.writes {
		t.kv.data[k] = v
		t.kv.ver[k] = t.kv.seq
	}
	for k := range t.deletes {
		delete(t.kv.data, k)
		t.kv.ver[k] = t.kv.seq
	}
	return nil
}

func (t *memShardedTxn) Rollback() error { return nil }

func shardedCfg(spec string) Config {
	return Config{
		GroupID:        "g-sharded",
		RingSpec:       spec,
		Lease:          15 * time.Second,
		TakeoverWindow: 20 * time.Millisecond,
		RetryWindow:    30 * time.Second,
	}
}

func TestTiKVSharded100NodeConcurrentRenewZeroConflict(t *testing.T) {
	kv := newMemShardedKV()
	store, err := NewShardedStore(kv, shardedCfg(cg.RingSpecV2))
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	leader, err := store.Initialize(ctx)
	if err != nil {
		t.Fatal(err)
	}
	now := kv.nowFn()
	const nodes = 100
	for i := range nodes {
		id := fmt.Sprintf("n-%03d", i)
		_, err = leader.Apply(ctx, "spiffe://train/node/"+id, Mutation{
			RequestID:   "reg-" + id,
			NodeID:      id,
			Operation:   Register,
			Generation:  1,
			Address:     fmt.Sprintf("10.0.0.%d:9444", i+1),
			Weight:      uint32(i%4 + 1),
			FaultDomain: fmt.Sprintf("az-%c", 'a'+i%3),
			Deadline:    now.Add(10 * time.Second),
		})
		if err != nil {
			t.Fatal(err)
		}
	}

	conflictsBefore := kv.conflicts.Load()
	var wg sync.WaitGroup
	for i := range nodes {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			id := fmt.Sprintf("n-%03d", idx)
			if err := leader.Renew(ctx, id, 1, 1); err != nil {
				t.Errorf("renew %s: %v", id, err)
			}
		}(i)
	}
	wg.Wait()
	if got := kv.conflicts.Load() - conflictsBefore; got != 0 {
		t.Fatalf("expected 0 write conflicts across 100 concurrent Renews, got %d", got)
	}
}

func TestTiKVShardedFencingAndSingleTxnTick(t *testing.T) {
	kv := newMemShardedKV()
	cur := time.Now().UTC().Truncate(time.Millisecond)
	kv.nowFn = func() time.Time { return cur }

	s1, _ := NewShardedStore(kv, shardedCfg(cg.RingSpecV2))
	s2, _ := NewShardedStore(kv, shardedCfg(cg.RingSpecV2))
	ctx := context.Background()

	l1, err := s1.Initialize(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_, err = l1.Apply(ctx, "caller", Mutation{
		RequestID: "r1", NodeID: "n1", Operation: Register, Generation: 1,
		Address: "10.0.0.1:9444", Weight: 4, FaultDomain: "az-a", Deadline: cur.Add(10 * time.Second),
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = l1.Apply(ctx, "caller", Mutation{
		RequestID: "r2", NodeID: "n1", Operation: MarkReady, Generation: 1,
		Deadline: cur.Add(10 * time.Second),
	})
	if err != nil {
		t.Fatal(err)
	}
	snap, err := s1.Snapshot(ctx)
	if err != nil || len(snap.Members) != 1 || snap.Members[0].Weight != 4 || snap.Members[0].FaultDomain != "az-a" || snap.RingSpec != cg.RingSpecV2 {
		t.Fatalf("unexpected snapshot: err=%v snap=%+v", err, snap)
	}

	// Single-txn RenewAndExpire check.
	txBefore := kv.txns.Load()
	if _, err = l1.RenewAndExpire(ctx); err != nil {
		t.Fatal(err)
	}
	if delta := kv.txns.Load() - txBefore; delta != 1 {
		t.Fatalf("expected RenewAndExpire to execute 1 txn, executed %d", delta)
	}

	// End the local grace period before advancing the transaction clock.
	l1.grace.until = time.Time{}
	cur = cur.Add(20 * time.Second)
	expired, err := l1.RenewAndExpire(ctx)
	if err != nil || expired != 1 {
		t.Fatalf("expected 1 expired member, got %d err=%v", expired, err)
	}
	snap, err = s1.Snapshot(ctx)
	if err != nil || len(snap.Members) != 0 || snap.Revision != 3 {
		t.Fatalf("expected empty snapshot rev 3 after expiry, got err=%v snap=%+v", err, snap)
	}

	// Takeover fences old leader completely.
	l2, err := s2.Recover(ctx)
	if err != nil || l2.Term() != 2 {
		t.Fatalf("recover failed: err=%v", err)
	}
	if err = l1.Renew(ctx, "n1", 1, 2); !errors.Is(err, ErrFenced) {
		t.Fatalf("expected ErrFenced on stale leader Renew, got %v", err)
	}
	if _, err = l1.RenewAndExpire(ctx); !errors.Is(err, ErrFenced) {
		t.Fatalf("expected ErrFenced on stale leader RenewAndExpire, got %v", err)
	}
}

func TestTiKVShardedReceiptReplayAndSweep(t *testing.T) {
	kv := newMemShardedKV()
	cur := time.Now().UTC().Truncate(time.Millisecond)
	kv.nowFn = func() time.Time { return cur }

	s, _ := NewShardedStore(kv, shardedCfg(cg.RingSpecV1))
	ctx := context.Background()
	l, err := s.Initialize(ctx)
	if err != nil {
		t.Fatal(err)
	}
	m := Mutation{
		RequestID: "req-1", NodeID: "n1", Operation: Register, Generation: 1,
		Address: "10.0.0.1:9444", Weight: 1, Deadline: cur.Add(10 * time.Second),
	}
	r1, err := l.Apply(ctx, "caller", m)
	if err != nil {
		t.Fatal(err)
	}
	// Idempotent replay returns exact same receipt.
	r2, err := l.Apply(ctx, "caller", m)
	if err != nil || r2 != r1 {
		t.Fatalf("replay mismatch: err=%v r1=%+v r2=%+v", err, r1, r2)
	}
	// Differing mutation with same RequestID fails closed with ErrConflict.
	bad := m
	bad.Weight = 2
	if _, err = l.Apply(ctx, "caller", bad); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected ErrConflict for mutated replay, got %v", err)
	}

	// Advance past receipt deadline -> bounded sweep removes expired receipt key.
	cur = cur.Add(15 * time.Second)
	if _, err = l.sweepReceipts(ctx); err != nil {
		t.Fatal(err)
	}
	kv.mu.Lock()
	_, exists := kv.data[string(s.receiptKey("req-1"))]
	kv.mu.Unlock()
	if exists {
		t.Fatal("expected expired receipt to be swept by receipt GC")
	}
}

func TestTiKVShardedSameTermGrace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		kv := newMemShardedKV()
		kv.nowFn = time.Now
		cfg := shardedCfg(cg.RingSpecV2)
		cfg.GroupID = "g-same-term-grace"
		cfg.TakeoverWindow = 5 * time.Second
		sa, err := NewShardedStore(kv, cfg)
		if err != nil {
			t.Fatal(err)
		}
		b, err := NewShardedStore(kv, cfg)
		if err != nil {
			t.Fatal(err)
		}
		a, err := sa.Initialize(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		ctx := t.Context()
		for _, id := range []string{"lost", "live"} {
			for _, op := range []Operation{Register, MarkReady} {
				if _, err := a.Apply(ctx, id, request(id, op)); err != nil {
					t.Fatal(err)
				}
			}
		}
		// A late first listen still grants a full lease. Subsequent ten-second
		// runs must not keep the lost member alive for another fifteen seconds.
		time.Sleep(2 * a.cfg.Lease)
		for i := 1; i <= 5; i++ {
			if err := a.Renew(ctx, "live", 1, uint64(i)); err != nil {
				t.Fatal(err)
			}
			run, stop := context.WithTimeout(ctx, 10*time.Second)
			err := a.Run(run, 2*time.Second)
			stop()
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatal(err)
			}
			snapshot, err := a.Snapshot(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if i == 1 {
				if snapshot.Revision != 3 || len(snapshot.Members) != 2 {
					t.Fatal("first listen lost its lease", snapshot)
				}
			} else if snapshot.Revision != 4 || len(snapshot.Members) != 1 || snapshot.Members[0].NodeID != "live" {
				t.Fatal(i, snapshot)
			}
			a, err = a.Recover(ctx)
			if err != nil || a.Term() != 1 {
				t.Fatal("same term recovery", err)
			}
		}
		// A new term gets protection even for a member already past its lease.
		time.Sleep(2 * a.cfg.Lease)
		next, err := b.Recover(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if !next.grace.active(next.Term()) {
			t.Fatal("missing takeover grace")
		}
		if n, err := next.RenewAndExpire(ctx); err != nil || n != 0 {
			t.Fatal(n, err)
		}
	})
}

func TestTiKVGraceIgnoresLateTerm(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var grace termGrace
		grace.protect(2, time.Second, false)
		time.Sleep(500 * time.Millisecond)
		grace.protect(1, time.Minute, true)
		if !grace.active(2) {
			t.Fatal("old handle displaced current term")
		}
		time.Sleep(500 * time.Millisecond)
		if grace.active(2) {
			t.Fatal("late start extended current term")
		}
	})
}
