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
	"sync/atomic"
	"testing"
	"time"

	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/tikvrpc/interceptor"
)

func TestTiKVShardedIntegration(t *testing.T) {
	kv := isolatedTiKV(t)
	for name, run := range map[string]func(*testing.T, ShardedKV){
		"readBarrier": testCommitBarrier, "revision": testExpectedRevision, "freeze": testFreezeResume,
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
	a.protectUntil.Store(nil)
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
	for _, op := range []string{"renew", "apply", "replay"} {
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
