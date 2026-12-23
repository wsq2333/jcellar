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
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
)

func sweepFixture(until time.Time) []byte {
	v, _ := json.Marshal(shardedStoredReceipt{Digest: [32]byte{1}, Until: until, Receipt: MutationReceipt{Caller: "node", Operation: Register, Revision: 1, State: cg.Joining}})
	return v
}

func TestTiKVReceiptPages(t *testing.T) {
	kv := newMemShardedKV()
	a, b := newGroup(t, kv)
	now := kv.nowFn()
	ctx := t.Context()
	key := func(i int) string { return string(a.receiptKey(fmt.Sprintf("%04d", i))) }
	for i := range 256 {
		kv.data[key(i)] = sweepFixture(now.Add(time.Hour))
	}
	for i := 256; i < 386; i++ {
		kv.data[key(i)] = sweepFixture(now)
	}
	kv.data[key(386)] = []byte("broken")
	kv.data[key(387)] = bytes.Repeat([]byte("x"), maxSweepBytes+1)
	kv.data[key(388)] = sweepFixture(now)
	p, err := a.sweepReceipts(ctx)
	if err != nil || p.scanned != 256 || p.wrapped || p.deleted != 0 || string(kv.data[string(a.cursorKey())]) != key(255) {
		t.Fatal(p, err)
	}
	next, err := b.Recover(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range []int{64, 64, 2} {
		p, err = next.sweepReceipts(ctx)
		if err != nil || p.deleted != n || p.bytes > maxSweepBytes {
			t.Fatal(p, err)
		}
	}
	if p.wrapped || !p.oversized || p.invalid != 2 || string(kv.data[string(a.cursorKey())]) != key(387) || kv.data[key(388)] == nil {
		t.Fatal("oversized receipt did not end page", p)
	}
	p, err = next.sweepReceipts(ctx)
	if err != nil || !p.wrapped || p.deleted != 1 || kv.data[key(386)] == nil || kv.data[key(387)] == nil || kv.data[key(388)] != nil || kv.data[key(0)] == nil || kv.data[string(a.cursorKey())] != nil {
		t.Fatal(p)
	}
	if _, err = a.sweepReceipts(ctx); !errors.Is(err, ErrFenced) {
		t.Fatal(err)
	}
	// An individually valid record beyond the byte limit starts the next page.
	for i := range 2 {
		kv.data[key(i)] = append(sweepFixture(now.Add(time.Hour)), bytes.Repeat([]byte(" "), 600<<10)...)
	}
	p, err = next.sweepReceipts(ctx)
	if err != nil || p.scanned != 1 || p.wrapped || string(kv.data[string(a.cursorKey())]) != key(0) {
		t.Fatal(p, err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err = next.sweepReceipts(canceled); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if string(kv.data[string(a.cursorKey())]) != key(0) {
		t.Fatal("canceled page advanced cursor")
	}
}

func TestTiKVReceiptReplacement(t *testing.T) {
	kv := newMemShardedKV()
	a, _ := newGroup(t, kv)
	ctx := t.Context()
	m := request("a", Register)
	kv.data[string(a.receiptKey(m.RequestID))] = sweepFixture(kv.nowFn())
	a.kv = &commitHook{kv, func(ctx context.Context, tx ShardedTxn) error {
		if _, e := a.Apply(ctx, "a", m); e != nil {
			t.Fatal(e)
		}
		return tx.Commit(ctx)
	}}
	p, err := a.sweepReceipts(ctx)
	if err != nil || p.deleted != 0 || kv.data[string(a.receiptKey(m.RequestID))] == nil {
		t.Fatal(p, err)
	}
}

func TestTiKVReceiptFailureDoesNotStopTicks(t *testing.T) {
	kv := newMemShardedKV()
	a, _ := newGroup(t, kv)
	delete(kv.data, string(a.fenceKey(sweepSlot)))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- a.Run(ctx, 5*time.Millisecond) }()
	deadline := time.After(2 * time.Second)
	for {
		select {
		case err := <-done:
			t.Fatal("tick failed", err)
		case <-deadline:
			t.Fatal("no independent progress")
		case <-time.After(10 * time.Millisecond):
			v, err := a.View(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if v.Leader.RenewSeq >= 3 && a.ReceiptGCStats().Failures > 0 {
				cancel()
				select {
				case <-done:
					return
				case <-time.After(time.Second):
					t.Fatal("GC did not stop")
				}
			}
		}
	}
}

// Only receipt scans stall. A first-key lookup reads no values and the
// subsequent Get fails once, so the cursor must stay on the same record.
type slowReceiptKV struct {
	ShardedKV
	prefix []byte
	scans  int
	keys   []string
}
type slowReceiptTxn struct {
	ShardedTxn
	kv *slowReceiptKV
}

func (s *slowReceiptKV) Begin() (ShardedTxn, error) {
	tx, err := s.ShardedKV.Begin()
	if err != nil {
		return nil, err
	}
	return &slowReceiptTxn{tx, s}, nil
}

func (s *slowReceiptTxn) Walk(ctx context.Context, start, end []byte, visit func([]byte, []byte) bool) error {
	if bytes.HasPrefix(start, s.kv.prefix) {
		s.kv.scans++
		if s.kv.scans == 1 {
			<-ctx.Done()
			return ctx.Err()
		}
	}
	return s.ShardedTxn.Walk(ctx, start, end, visit)
}

func (s *slowReceiptTxn) FirstKey(ctx context.Context, start, end []byte) ([]byte, error) {
	var first []byte
	err := s.ShardedTxn.Walk(ctx, start, end, func(k, v []byte) bool {
		first = bytes.Clone(k)
		return false
	})
	return first, err
}

func (s *slowReceiptTxn) Get(ctx context.Context, k []byte) ([]byte, error) {
	if bytes.HasPrefix(k, s.kv.prefix) {
		s.kv.keys = append(s.kv.keys, string(k))
		if len(s.kv.keys) == 1 {
			return nil, cg.Unavailable
		}
	}
	return s.ShardedTxn.Get(ctx, k)
}

func TestTiKVReceiptGCSlowPage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		kv := newMemShardedKV()
		cfg := shardedCfg(cg.RingSpecV2)
		cfg.GroupID = "g-slow-page"
		cfg.TakeoverWindow = 5 * time.Second
		s, err := NewShardedStore(kv, cfg)
		if err != nil {
			t.Fatal(err)
		}
		l, err := s.Initialize(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		key := func(i int) string { return string(l.receiptKey(fmt.Sprintf("%03d", i))) }
		const count = 18
		bad := bytes.Repeat([]byte("x"), maxSweepBytes+1)
		for i := range count {
			kv.data[key(i)] = bad
		}
		kv.data[key(count)] = sweepFixture(kv.nowFn())
		slow := &slowReceiptKV{ShardedKV: kv, prefix: l.receiptPfx}
		l.kv = slow
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- l.Run(ctx, 200*time.Millisecond) }()
		for i := 0; i < 1500 && l.ReceiptGCStats().Round == 0; i++ {
			time.Sleep(100 * time.Millisecond)
		}
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		stats := l.ReceiptGCStats()
		if stats.Failures != 2 || stats.Deleted != 1 || stats.Invalid != count || slow.scans < 2 || len(slow.keys) != count+2 {
			t.Fatal(stats, slow.scans, slow.keys)
		}
		if stats.Round < 30*time.Second {
			t.Fatalf("expected backoff across consecutive oversized receipts, round=%s", stats.Round)
		}
		if slow.keys[0] != key(0) {
			t.Fatal("first attempt", slow.keys)
		}
		for i, k := range slow.keys[1:] {
			if k != key(i) {
				t.Fatalf("retry skipped key %d: %q", i, k)
			}
		}
		if kv.data[key(count)] != nil || kv.data[string(l.cursorKey())] != nil {
			t.Fatal("backlog did not drain and wrap")
		}
		for i := range count {
			if !bytes.Equal(kv.data[key(i)], bad) {
				t.Fatal("removed quarantined receipt", i)
			}
		}
		v, err := l.View(t.Context())
		if err != nil || v.Leader.RenewSeq < 20 {
			t.Fatal("ticks stalled during scan", v.Leader, err)
		}
	})
}

func TestTiKVReceiptGCCancelScan(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		kv := newMemShardedKV()
		l, _ := newGroup(t, kv)
		slow := &slowReceiptKV{ShardedKV: kv, prefix: l.receiptPfx}
		l.kv = slow
		cursor := string(l.cursorKey())
		kv.data[cursor] = l.receiptKey("a")
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { defer close(done); l.runReceiptGC(ctx) }()
		synctest.Wait()
		cancel()
		<-done
		if slow.scans != 1 || len(slow.keys) != 0 || !bytes.Equal(kv.data[cursor], l.receiptKey("a")) {
			t.Fatal("canceled scan changed cursor or retried")
		}
	})
}
