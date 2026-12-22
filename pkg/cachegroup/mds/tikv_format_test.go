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
	"maps"
	"testing"
	"time"

	"github.com/google/uuid"
	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
)

func TestTiKVLayoutRace(t *testing.T) { testLayoutRace(t, newMemShardedKV()) }
func testLayoutRace(t *testing.T, kv ShardedKV) {
	ctx := t.Context()
	for _, firstSharded := range []bool{false, true} {
		cfg := shardedCfg(cg.RingSpecV1)
		cfg.GroupID = uuid.NewString()
		s, err := NewShardedStore(kv, cfg)
		if err != nil {
			t.Fatal(err)
		}
		single := func(k ShardedKV) error { _, e := openGroup(ctx, k, cfg, "single", nil, true); return e }
		split := func(k ShardedKV) error { s.kv = k; _, e := s.Initialize(ctx); return e }
		winner, loser := single, split
		if firstSharded {
			winner, loser = split, single
		}
		// Both layout decisions see an empty group before either commits.
		hook := &commitHook{kv, func(ctx context.Context, tx ShardedTxn) error {
			if err := winner(kv); err != nil {
				t.Fatal(err)
			}
			return tx.Commit(ctx)
		}}
		if err := loser(hook); !errors.Is(err, cg.Invalid) {
			t.Fatal("second layout accepted", err)
		}
		if err := winner(kv); err != nil {
			t.Fatal(err)
		}
	}
}

func TestTiKVLegacyUpgrade(t *testing.T) { testLegacyUpgrade(t, newMemShardedKV()) }
func testLegacyUpgrade(t *testing.T, kv ShardedKV) {
	ctx := t.Context()
	a, b := newGroup(t, kv)
	m := request("joining", Register)
	receipt, err := a.Apply(ctx, "caller", m)
	if err != nil {
		t.Fatal(err)
	}
	for _, op := range []Operation{Register, MarkReady} {
		if _, err = a.Apply(ctx, "ready", request("ready", op)); err != nil {
			t.Fatal(err)
		}
	}
	// Strip only the new metadata to model a stopped, pre-fence group.
	snap, err := a.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	snap.Revision = 100
	err = runTiKVTxn(ctx, kv, true, func(tx ShardedTxn, _ time.Time) error {
		if err := tx.Delete(formatKey(a.cfg.GroupID)); err != nil {
			return err
		}
		for i := 0; i <= sweepSlot; i++ {
			if err := tx.Delete(a.fenceKey(i)); err != nil {
				return err
			}
		}
		return setJSON(tx, a.snapshotKey, snap)
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = b.Snapshot(ctx); !errors.Is(err, ErrUninitialized) {
		t.Fatal(err)
	}
	cfg := b.cfg
	cfg.RingSpec = cg.RingSpecV1
	if _, err = openGroup(ctx, kv, cfg, "v1", nil, true); !errors.Is(err, cg.Invalid) {
		t.Fatal(err)
	}
	wrong, _ := NewShardedStore(kv, cfg)
	if _, err = wrong.Recover(ctx); !errors.Is(err, cg.Unsupported) {
		t.Fatal(err)
	}
	if _, err = b.Initialize(ctx); !errors.Is(err, ErrFenced) {
		t.Fatal(err)
	}
	v, err := b.View(ctx)
	if err != nil || !v.Leader.Frozen || v.Leader.Term != 1 || v.Snapshot.Revision != 100 {
		t.Fatal(v, err)
	}
	next, err := b.Recover(ctx)
	if err != nil || next.Term() != 2 {
		t.Fatal(err)
	}
	got, rev, err := b.Member(ctx, "joining")
	if err != nil || rev != 100 || got.State != cg.Joining || len(v.Snapshot.Members) != 1 {
		t.Fatal(got, rev, err)
	}
	if r, e := next.Apply(ctx, "caller", m); e != nil || r != receipt {
		t.Fatal(r, e)
	}
}

func TestTiKVFormatFailsClosed(t *testing.T) {
	ctx := t.Context()
	kv := newMemShardedKV()
	cfg := shardedCfg(cg.RingSpecV1)
	s, _ := NewShardedStore(kv, cfg)
	if _, err := s.Recover(ctx); err != ErrUninitialized || len(kv.data) != 0 {
		t.Fatal(err)
	}
	if _, err := openGroup(ctx, kv, cfg, "old", nil, true); err != nil {
		t.Fatal(err)
	}
	delete(kv.data, string(formatKey(cfg.GroupID)))
	if _, err := s.Initialize(ctx); err != cg.Invalid {
		t.Fatal(err)
	}
	if _, err := openGroup(ctx, kv, cfg, "old", nil, false); err != nil {
		t.Fatal(err)
	}
	for _, problem := range []string{"both", "partial", "projection", "fence", "snapshot"} {
		t.Run(problem, func(t *testing.T) {
			kv := newMemShardedKV()
			a, b := newGroup(t, kv)
			if _, err := a.Apply(ctx, "node", request("node", Register)); err != nil {
				t.Fatal(err)
			}
			switch problem {
			case "both":
				kv.data[string(singleKey(a.cfg.GroupID))] = []byte("{}")
			case "partial":
				delete(kv.data, string(a.leaderKey))
			case "projection":
				m, _, err := a.Member(ctx, "node")
				if err != nil {
					t.Fatal(err)
				}
				m.State = cg.Ready
				kv.data[string(a.memberKey("node"))], _ = json.Marshal(m)
			case "fence":
				delete(kv.data, string(a.fenceKey(42)))
			case "snapshot":
				snap, err := a.Snapshot(ctx)
				if err != nil {
					t.Fatal(err)
				}
				snap.RingSpec = cg.RingSpecV1
				kv.data[string(a.snapshotKey)], _ = json.Marshal(snap)
				if _, err := a.Snapshot(ctx); err != cg.Unsupported {
					t.Fatal(err)
				}
			}
			before := maps.Clone(kv.data)
			if run, err := b.PrepareElection(ctx, false); err == nil || run != nil || !maps.EqualFunc(before, kv.data, bytes.Equal) {
				t.Fatal("HA startup accepted", problem, err)
			}
			if _, err := b.Initialize(ctx); err == nil || !maps.EqualFunc(before, kv.data, bytes.Equal) {
				t.Fatal(problem, err)
			}
		})
	}
}

func TestTiKVTimingBinding(t *testing.T) {
	ctx := t.Context()
	kv := newMemShardedKV()
	a, _ := newGroup(t, kv)
	next := a.cfg
	next.ElectionTimeout += time.Second
	b, _ := NewShardedStore(kv, next)
	if _, err := b.Recover(ctx); err != cg.Invalid {
		t.Fatal(err)
	}
	if _, err := b.View(ctx); err != cg.Invalid {
		t.Fatal(err)
	}
	if err := compareAndSwapTiming(ctx, kv, a.cfg, next, true); err != nil {
		t.Fatal(err)
	}
	if err := compareAndSwapTiming(ctx, kv, a.cfg, next, true); err != cg.Invalid {
		t.Fatal("stale timing update", err)
	}
	if _, err := a.RenewAndExpire(ctx); err != cg.Invalid {
		t.Fatal(err)
	}
	if _, err := b.Recover(ctx); err != nil {
		t.Fatal(err)
	}
}
