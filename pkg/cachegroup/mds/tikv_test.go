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
	"errors"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/tikv/client-go/v2/txnkv"
	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
)

func TestTiKVTakeoverReplay(t *testing.T) {
	t.Run("current", func(t *testing.T) { testTiKVTakeoverReplay(t, false) })
	t.Run("legacy", func(t *testing.T) { testTiKVTakeoverReplay(t, true) })
}

func testTiKVTakeoverReplay(t *testing.T, legacy bool) {
	pd := os.Getenv("JUICEFS_T09_PD")
	if pd == "" {
		t.Skip("set JUICEFS_T09_PD to disposable PD endpoints")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cfg := Config{GroupID: uuid.NewString(), Lease: 800 * time.Millisecond, TakeoverWindow: 80 * time.Millisecond, RetryWindow: 30 * time.Second}
	var stores []*TiKVStore
	for i := 0; i < 3; i++ {
		c, err := txnkv.NewClient(strings.Split(pd, ","))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = c.Close() })
		s, err := NewTiKVStore(c, cfg)
		if err != nil {
			t.Fatal(err)
		}
		stores = append(stores, s)
	}
	first, err := stores[0].Initialize(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = stores[1].Initialize(ctx); !errors.Is(err, ErrFenced) {
		t.Fatal(err)
	}
	req := Mutation{RequestID: "register", NodeID: "node", Generation: 1, Address: "localhost:9000", Weight: 1, Operation: Register, Deadline: time.Now().Add(20 * time.Second)}
	if _, err = first.Apply(ctx, "node", req); err != nil {
		t.Fatal(err)
	}
	req.RequestID = "ready"
	req.Operation = MarkReady
	req.ExpectedRevision = 1
	receipt, err := first.Apply(ctx, "node", req)
	if err != nil || receipt.Revision != 2 {
		t.Fatal(receipt, err)
	}
	var stored storedReceipt
	if err := stores[0].txn(ctx, legacy, func(g *groupState, _ time.Time) error {
		stored = g.Receipts[req.RequestID]
		if stored.Digest != readyDigest(req.Deadline, false, false) {
			return ErrCorrupt
		}
		if legacy {
			stored.Digest = readyDigest(req.Deadline, false, true)
			g.Receipts[req.RequestID] = stored
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	original, err := first.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(cfg.Lease)
	previous := first
	for _, s := range stores[1:] {
		leader, err := s.Recover(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if n, err := leader.Expire(ctx); err != nil || n != 0 {
			t.Fatal("lease grace", n, err)
		}
		for _, op := range []func() error{func() error { return previous.RenewLeadership(ctx) }, func() error { return previous.Renew(ctx, "node", 1, 4) }, func() error { _, e := previous.Apply(ctx, "node", req); return e }, func() error { _, e := previous.Expire(ctx); return e }} {
			if err := op(); !errors.Is(err, ErrFenced) {
				t.Fatal("old leader", err)
			}
		}
		got, err := leader.Apply(ctx, "node", req)
		if got != receipt || err != nil {
			t.Fatal("lost acknowledgement", got, err)
		}
		if _, err := leader.Apply(ctx, "other", req); !errors.Is(err, ErrConflict) {
			t.Fatal("caller", err)
		}
		other := req
		other.FaultDomain = "rack-b"
		if _, err := leader.Apply(ctx, "node", other); !errors.Is(err, ErrConflict) {
			t.Fatal("domain", err)
		}
		other = req
		other.Deadline = time.Now().Add(-time.Minute)
		if _, err := leader.Apply(ctx, "node", other); !errors.Is(err, ErrExpired) {
			t.Fatal("deadline", err)
		}
		if err := s.txn(ctx, false, func(g *groupState, _ time.Time) error {
			if g.Receipts[req.RequestID] != stored {
				return ErrCorrupt
			}
			return nil
		}); err != nil {
			t.Fatal("receipt rewritten", err)
		}
		other = req
		other.Generation++
		if _, err := leader.Apply(ctx, "node", other); !errors.Is(err, ErrConflict) {
			t.Fatal("different intent", err)
		}
		if err := leader.Renew(ctx, "node", 1, leader.term); err != nil {
			t.Fatal(err)
		}
		for _, reader := range stores {
			snap, err := reader.Snapshot(ctx)
			if err != nil || !reflect.DeepEqual(original, snap) {
				t.Fatal(snap, err)
			}
		}
		out := make(chan error, 4)
		for i := 0; i < cap(out); i++ {
			go func() { out <- leader.RenewLeadership(ctx) }()
		}
		for i := 0; i < cap(out); i++ {
			if err := <-out; err != nil {
				t.Fatal("concurrent renewal", err)
			}
		}
		previous = leader
	}
}

func TestTiKVLeaseAfterTakeover(t *testing.T) {
	pd := os.Getenv("JUICEFS_T09_PD")
	if pd == "" {
		t.Skip("requires isolated TiKV")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	db, err := txnkv.NewClient(strings.Split(pd, ","))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	cfg := Config{GroupID: uuid.NewString(), Lease: 600 * time.Millisecond, TakeoverWindow: 200 * time.Millisecond, RetryWindow: 30 * time.Second}
	a, err := NewTiKVStore(db, cfg)
	if err != nil {
		t.Fatal(err)
	}
	b, err := NewTiKVStore(db, cfg)
	if err != nil {
		t.Fatal(err)
	}
	first, err := a.Initialize(ctx)
	if err != nil {
		t.Fatal(err)
	}
	bad := request("a", Register)
	bad.Address = "cache-a"
	if _, err := first.Apply(ctx, "operator", bad); !errors.Is(err, cg.Invalid) {
		t.Errorf("invalid registration: %v", err)
	}
	for i, op := range []Operation{Register, MarkReady} {
		r, err := first.Apply(ctx, "operator", request("b", op))
		if err != nil || r.Revision != uint64(i+1) {
			t.Fatal(r, err)
		}
	}
	second, err := b.Recover(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// Reproduce a delayed commit by aging the persisted start timestamp,
	// keeping the local time at which Recover returned unchanged.
	err = b.txn(ctx, true, func(g *groupState, now time.Time) error {
		g.Leader.Since = now.Add(-2 * cfg.Lease)
		m := g.Members["b"]
		m.LastRenewal = now.Add(-3 * cfg.Lease)
		g.Members["b"] = m
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if n, err := second.Expire(ctx); n != 0 || err != nil {
		t.Fatal("first scan after slow commit", n, err)
	}
	if _, err := first.Expire(ctx); !errors.Is(err, ErrFenced) {
		t.Fatal("old term", err)
	}
	// A delay between Recover and the service loop must not use up the window.
	time.Sleep(cfg.Lease)
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	start := time.Now()
	go func() { done <- second.Run(runCtx, 50*time.Millisecond) }()
	defer func() {
		stop()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Error(err)
		}
	}()
	for {
		snap, err := b.Snapshot(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(snap.Members) == 0 {
			if time.Since(start) < cfg.Lease || snap.Revision != 3 {
				t.Fatal("expired too soon", time.Since(start), snap)
			}
			break
		}
		if time.Since(start) > 3*cfg.Lease {
			t.Fatal("lease did not expire")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestTiKVSingleSameTermGrace(t *testing.T) {
	kv := isolatedTiKV(t)
	cfg := shardedCfg(cg.RingSpecV1)
	cfg.GroupID = uuid.NewString()
	cfg.Lease = time.Second
	cfg.TakeoverWindow = 500 * time.Millisecond
	store, err := NewTiKVStore(kv.client, cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	prepare, err := store.PrepareElection(ctx, true)
	if err != nil {
		t.Fatal(err)
	}
	l, err := prepare(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"lost", "live"} {
		for _, op := range []Operation{Register, MarkReady} {
			if _, err = l.Apply(ctx, id, request(id, op)); err != nil {
				t.Fatal(err)
			}
		}
	}
	var deadline time.Time
	for i := 1; i <= 6; i++ {
		// Stop before the first tick; drive expiry explicitly after recovery.
		run, stop := context.WithTimeout(ctx, 10*time.Millisecond)
		err = l.Run(run, 250*time.Millisecond)
		stop()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
		if i == 1 {
			deadline = l.grace.until
		}
		if l.grace.until != deadline {
			t.Fatal("grace renewed on reentry")
		}
		time.Sleep(cfg.Lease / 2)
		l, err = store.Recover(ctx)
		if err != nil || l.Term() != 1 {
			t.Fatal("same term recovery", err)
		}
		if err = l.Renew(ctx, "live", 1, uint64(i)); err != nil {
			t.Fatal(err)
		}
		if _, err = l.Expire(ctx); err != nil {
			t.Fatal(err)
		}
		if i >= 3 {
			snap, e := l.Snapshot(ctx)
			if e != nil || snap.Revision != 4 || len(snap.Members) != 1 || snap.Members[0].NodeID != "live" {
				t.Fatal(snap, e)
			}
		}
	}
}
