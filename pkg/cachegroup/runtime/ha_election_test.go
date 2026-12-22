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

package runtime

import (
	"context"
	"errors"
	"net"
	"os"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/tikv/client-go/v2/txnkv"
	"github.com/wsq2333/jcellar/pkg/cachegroup/mds"
)

type electionStore struct {
	haStore
	open func(context.Context, bool) (electionAttempt, error)
}

func (s electionStore) prepareElection(ctx context.Context, bootstrap bool) (electionAttempt, error) {
	return s.open(ctx, bootstrap)
}

func TestHAValidationBeforeListeners(t *testing.T) {
	ca := newTestCA(t)
	cert, key := ca.writeIdentity(t, "spiffe://train/mds-peer/g/mds-0")
	peer := freeAddress(t)
	c := Config{Group: "g", Domain: "train", Listen: freeAddress(t), MetricsListen: freeAddress(t),
		HA: &HAConfig{ID: "mds-0", Listen: peer, CertFile: cert, KeyFile: key, CAFile: ca.writeCA(t), Peers: map[string]string{"mds-0": peer}}}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	entered, release := make(chan struct{}), make(chan struct{})
	store := electionStore{open: func(ctx context.Context, create bool) (electionAttempt, error) {
		if create {
			t.Error("follower tried to create a group")
		}
		close(entered)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-release:
			return nil, mds.ErrCorrupt
		}
	}}
	done := make(chan error, 1)
	go func() { done <- c.serveReplica(ctx, credentials{}, store, time.Second, 4*time.Second) }()
	select {
	case <-entered:
	case err := <-done:
		t.Fatal("validation skipped", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	// Fetch, Watch, readiness, and forwarding must all be inaccessible.
	for _, addr := range []string{c.Listen, c.MetricsListen, peer} {
		if conn, err := net.DialTimeout("tcp", addr, 100*time.Millisecond); err == nil {
			conn.Close()
			t.Errorf("listener %s active before validation", addr)
		}
	}
	close(release)
	if err := <-done; !errors.Is(err, mds.ErrCorrupt) {
		t.Fatal("corrupt group", err)
	}
}

func TestHAElectionBudgets(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const budget = 7 * time.Second
		opens, runs := 0, 0
		check := func(ctx context.Context) {
			t.Helper()
			if d, ok := ctx.Deadline(); !ok || time.Until(d) != budget {
				t.Fatalf("phase budget: %v", time.Until(d))
			}
		}
		store := electionStore{open: func(ctx context.Context, create bool) (electionAttempt, error) {
			check(ctx)
			opens++
			if create != (opens == 1) {
				t.Fatalf("round %d bootstrap=%v", opens, create)
			}
			time.Sleep(1200 * time.Millisecond)
			return func(ctx context.Context) (haLeader, error) {
				check(ctx)
				time.Sleep(6 * time.Second)
				if ctx.Err() != nil {
					t.Fatal(ctx.Err())
				}
				runs++
				if runs == 1 {
					return nil, mds.ErrFenced
				}
				return nil, mds.ErrCorrupt
			}, nil
		}}
		r := &replica{haStore: store, electionTimeout: budget}
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()
		first, err := r.prepare(ctx, true)
		if err != nil {
			t.Fatal(err)
		}
		r.firstElection = first
		if err = r.runElection(ctx, time.Second); !errors.Is(err, mds.ErrCorrupt) || opens != 2 || runs != 2 {
			t.Fatal(err, opens, runs)
		}
	})
}

func TestHAFollowerWaitsForBootstrap(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tries := 0
		r := &replica{electionTimeout: time.Second, haStore: electionStore{open: func(ctx context.Context, create bool) (electionAttempt, error) {
			if create {
				t.Fatal("unexpected bootstrap")
			}
			tries++
			return nil, mds.ErrUninitialized
		}}}
		ctx, cancel := context.WithTimeout(t.Context(), 450*time.Millisecond)
		defer cancel()
		if _, err := r.prepare(ctx, false); !errors.Is(err, context.DeadlineExceeded) || tries != 2 {
			t.Fatal(err, tries)
		}
	})
}

// Exercise the real observation, freeze, and activation transactions with
// validation and takeover that fit separately but exceed one shared budget.
func TestTiKVHAElectionBudgets(t *testing.T) {
	pd := os.Getenv("JUICEFS_T09_PD")
	if pd == "" {
		t.Skip("requires disposable TiKV")
	}
	db, err := txnkv.NewClient(strings.Split(pd, ","))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	c := Config{Group: uuid.NewString(), TiKVSharded: true, Timing: TimingConfig{ElectionTimeoutSeconds: 7, TakeoverWindowSeconds: 6}}
	cfg, interval, budget, err := c.mdsTiming()
	if err != nil {
		t.Fatal(err)
	}
	a, err := mds.NewTiKVShardedStore(db, cfg)
	if err != nil {
		t.Fatal(err)
	}
	b, err := mds.NewTiKVShardedStore(db, cfg)
	if err != nil {
		t.Fatal(err)
	}
	old, err := a.Initialize(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	adapter := tikvShardedStoreAdapter{b}
	store := electionStore{haStore: adapter, open: func(ctx context.Context, create bool) (electionAttempt, error) {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(1200 * time.Millisecond):
		}
		return adapter.prepareElection(ctx, create)
	}}
	r := &replica{haStore: store, electionTimeout: budget}
	ctx, cancel := context.WithTimeout(t.Context(), 11*time.Second)
	defer cancel()
	r.firstElection, err = r.prepare(ctx, false)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- r.runElection(ctx, interval) }()
	for r.leader.Load() == nil {
		select {
		case err := <-done:
			t.Fatal("failed to elect", err)
		case <-time.After(20 * time.Millisecond):
		}
	}
	cancel()
	if err = <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	view, err := b.View(t.Context())
	if err != nil || view.Leader.Frozen || view.Leader.Term != 2 || view.Leader.InstanceID != b.InstanceID() {
		t.Fatal(view, err)
	}
	if _, err = old.RenewAndExpire(t.Context()); !errors.Is(err, mds.ErrFenced) {
		t.Fatal("old leader", err)
	}
}
