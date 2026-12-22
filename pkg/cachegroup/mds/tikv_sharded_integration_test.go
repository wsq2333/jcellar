//go:build !notikv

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
	"fmt"
	"os"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/tikvrpc/interceptor"
)

func TestTiKVShardedIntegration(t *testing.T) {
	kv := isolatedTiKV(t)
	for name, run := range map[string]func(*testing.T, ShardedKV){
		"preparedElection": testPreparedElection,
		"receiptPointRead": testReceiptPointRead,
		"readBarrier":      testCommitBarrier, "revision": testExpectedRevision, "freeze": testFreezeResume,
		"candidates": testConcurrentCandidates, "layout": testLayoutRace, "upgrade": testLegacyUpgrade,
		"prewrite": testPrewriteBarrier, "expiry": testLateExpiry, "lostAck": testLostBusinessAck,
	} {
		t.Run(name, func(t *testing.T) { run(t, kv) })
	}
}

func testLateExpiry(t *testing.T, kv ShardedKV) {
	ctx := t.Context()
	a, b := newGroup(t, kv)
	for _, op := range []Operation{Register, MarkReady} {
		if _, err := a.Apply(ctx, "node", request("node", op)); err != nil {
			t.Fatal(err)
		}
	}
	// Age both timestamps without waiting a lease.
	if err := a.runTxn(ctx, true, func(tx ShardedTxn, now time.Time) error {
		rec, err := a.readLeader(ctx, tx)
		if err != nil {
			return err
		}
		rec.Since = now.Add(-2 * a.cfg.Lease)
		m, _, err := a.readMember(ctx, tx, "node")
		if err != nil {
			return err
		}
		m.LastRenewal = rec.Since
		if err = setJSON(tx, a.leaderKey, rec); err != nil {
			return err
		}
		return setJSON(tx, a.memberKey("node"), m)
	}); err != nil {
		t.Fatal(err)
	}
	a.grace.until = time.Time{}
	a.kv = &commitHook{kv, func(ctx context.Context, tx ShardedTxn) error {
		if _, e := b.Recover(ctx); e != nil {
			t.Fatal(e)
		}
		return tx.Commit(ctx)
	}}
	if _, err := a.RenewAndExpire(ctx); !errors.Is(err, ErrFenced) {
		t.Fatal(err)
	}
	if v, e := b.View(ctx); e != nil || v.Snapshot.Revision != 2 || len(v.Snapshot.Members) != 1 {
		t.Fatal(v, e)
	}
}

// Pause the first primary commit RPC. Prewrite locks are now installed.
// Observe activation's own prewrite before releasing the old transaction.
func testPrewriteBarrier(t *testing.T, kv ShardedKV) {
	for _, op := range []string{"renew", "apply", "replay", "gc"} {
		t.Run(op, func(t *testing.T) { testPrewriteOperation(t, kv, op) })
	}
}

func testPrewriteOperation(t *testing.T, kv ShardedKV, op string) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	old, b := newGroup(t, kv)
	req := request("node", Register)
	if _, err := old.Apply(ctx, "node", req); err != nil {
		t.Fatal(err)
	}
	v, err := b.View(ctx)
	if err != nil {
		t.Fatal(err)
	}
	locked, release, attempted := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var paused, seen atomic.Bool
	var oldTS, newTS atomic.Uint64
	hook := func(k ShardedKV, activate bool) *commitHook {
		return &commitHook{k, func(ctx context.Context, tx ShardedTxn) error {
			real := tx.(*txnkvShardedTxn).tx
			real.SetEnableAsyncCommit(false)
			real.SetEnable1PC(false)
			real.SetRPCInterceptor(interceptor.NewRPCInterceptor("commit-barrier", func(next interceptor.RPCInterceptorFunc) interceptor.RPCInterceptorFunc {
				return func(addr string, r *tikvrpc.Request) (*tikvrpc.Response, error) {
					if activate && r.Type == tikvrpc.CmdPrewrite && seen.CompareAndSwap(false, true) {
						close(attempted)
					}
					if r.Type == tikvrpc.CmdCommit {
						if activate {
							newTS.Store(r.Commit().CommitVersion)
						} else {
							oldTS.Store(r.Commit().CommitVersion)
							if paused.CompareAndSwap(false, true) {
								close(locked)
								select {
								case <-release:
								case <-ctx.Done():
									return nil, ctx.Err()
								}
							}
						}
					}
					return next(addr, r)
				}
			}))
			return tx.Commit(ctx)
		}}
	}
	old.kv = hook(kv, false)
	oldResult := make(chan error, 1)
	go func() {
		var err error
		switch op {
		case "renew":
			err = old.Renew(ctx, "node", 1, 1)
		case "apply":
			_, err = old.Apply(ctx, "node", request("node", MarkReady))
		case "replay":
			_, err = old.Apply(ctx, "node", req)
		case "gc":
			_, err = old.sweepReceipts(ctx)
		}
		oldResult <- err
	}()
	select {
	case <-locked:
	case err := <-oldResult:
		t.Fatal("missed prewrite barrier", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err = b.changePhase(ctx, v.Leader); err != nil {
		t.Fatal(err)
	}
	v.Leader.Frozen = true
	b.kv = hook(kv, true)
	activated := make(chan error, 1)
	go func() { activated <- b.changePhase(ctx, v.Leader) }()
	select {
	case <-attempted:
	case err := <-activated:
		t.Fatal("no activation prewrite", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case err := <-activated:
		t.Fatal("unresolved old lock", err)
	case <-time.After(30 * time.Millisecond):
	}
	close(release)
	if err = <-oldResult; err != nil {
		t.Fatal(err)
	}
	if err = <-activated; err != nil {
		t.Fatal(err)
	}
	if oldTS.Load() == 0 || newTS.Load() <= oldTS.Load() {
		t.Fatal("commit order", oldTS.Load(), newTS.Load())
	}
	if err = old.Renew(ctx, "node", 1, 2); !errors.Is(err, ErrFenced) {
		t.Fatal(err)
	}
	t.Logf("%s CommitTS=%d activation CommitTS=%d", op, oldTS.Load(), newTS.Load())
}

// Explicit opt-in: writes a large disposable dataset and runs for minutes.
func TestTiKVReceiptBacklog(t *testing.T) {
	count, err := strconv.Atoi(os.Getenv("JCELLAR_GC_RECORDS"))
	if err != nil || count != 100000 && count != 1000000 {
		t.Skip("set JCELLAR_GC_RECORDS=100000 or 1000000")
	}
	kv := isolatedTiKV(t)
	a, b := newGroup(t, kv)
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Minute)
	defer cancel()
	expired := sweepFixture(time.Now().Add(-time.Hour))
	insert := func(start, n int) error {
		return runTiKVTxn(ctx, kv, true, func(tx ShardedTxn, _ time.Time) error {
			for i := start; i < start+n; i++ {
				if err := tx.Set(a.receiptKey(fmt.Sprintf("%010d", i)), expired); err != nil {
					return err
				}
			}
			return nil
		})
	}
	for i := 0; i < count; i += 500 {
		if err = insert(i, 500); err != nil {
			t.Fatal(err)
		}
	}
	start := time.Now()
	total, deleted := count, 0
	l := a
	for deleted < total {
		begin := time.Now()
		// Keep the offered rate independent of batch latency.
		if due := count + int(time.Since(start)/(10*time.Millisecond)) - total; due > 0 {
			if err = insert(total, due); err != nil {
				t.Fatal(err)
			}
			total += due
		}
		page, err := l.sweepReceipts(ctx)
		if err != nil || page.scanned > maxSweepRecords || page.bytes > maxSweepBytes || page.deleted > maxSweepDeletes {
			t.Fatal(page, err)
		}
		deleted += page.deleted
		if l == a && deleted >= count/2 {
			l, err = b.Recover(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = a.sweepReceipts(ctx); !errors.Is(err, ErrFenced) {
				t.Fatal(err)
			}
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(sweepInterval - time.Since(begin)):
		}
	}
	if page, err := l.sweepReceipts(ctx); err != nil || page.scanned != 0 {
		t.Fatal(page, err)
	}
	t.Logf("seed=%d total=%d deleted=%d elapsed=%v", count, total, deleted, time.Since(start))
}

func testReceiptPointRead(t *testing.T, kv ShardedKV) {
	ctx := t.Context()
	l, b := newGroup(t, kv)
	if err := runTiKVTxn(ctx, kv, true, func(tx ShardedTxn, now time.Time) error {
		if err := tx.Set(l.receiptKey("a"), make([]byte, maxSweepBytes+1)); err != nil {
			return err
		}
		return tx.Set(l.receiptKey("b"), sweepFixture(now.Add(-time.Hour)))
	}); err != nil {
		t.Fatal(err)
	}
	page, err := l.sweepReceiptPage(ctx, true)
	if err != nil || page.wrapped || !page.oversized || page.invalid != 1 || page.scanned != 1 {
		t.Fatal(page, err)
	}
	next, err := b.Recover(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = l.sweepReceiptPage(ctx, true); !errors.Is(err, ErrFenced) {
		t.Fatal("old term", err)
	}
	page, err = next.sweepReceiptPage(ctx, true)
	if err != nil || page.deleted != 1 || page.scanned != 1 || page.wrapped {
		t.Fatal("resume", page, err)
	}
	page, err = next.sweepReceiptPage(ctx, true)
	if err != nil || page.scanned != 0 || !page.wrapped {
		t.Fatal("wrap", page, err)
	}
	if err = runTiKVTxn(ctx, kv, false, func(tx ShardedTxn, _ time.Time) error {
		if raw, e := tx.Get(ctx, l.receiptKey("a")); e != nil || len(raw) != maxSweepBytes+1 {
			return ErrCorrupt
		}
		for _, key := range [][]byte{l.receiptKey("b"), l.cursorKey()} {
			if _, e := tx.Get(ctx, key); !kv.IsNotFound(e) {
				return ErrCorrupt
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
