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

package cachegroup

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

type sourceCall struct {
	min    uint64
	answer chan sourceReply
}
type sourceReply struct {
	snapshot TopologySnapshot
	err      error
}

// The test controls each long poll and fetch, including cancellation.
type scriptedSource struct {
	fetch, watch chan sourceCall
	active       atomic.Int32
}

func (s *scriptedSource) call(ctx context.Context, group string, min uint64, calls chan sourceCall) (TopologySnapshot, error) {
	if group != "g" {
		return TopologySnapshot{}, Invalid
	}
	s.active.Add(1)
	defer s.active.Add(-1)
	c := sourceCall{min, make(chan sourceReply, 1)}
	select {
	case calls <- c:
	case <-ctx.Done():
		return TopologySnapshot{}, ctx.Err()
	}
	select {
	case reply := <-c.answer:
		return reply.snapshot, reply.err
	case <-ctx.Done():
		return TopologySnapshot{}, ctx.Err()
	}
}
func (s *scriptedSource) Fetch(ctx context.Context, g string, min uint64) (TopologySnapshot, error) {
	return s.call(ctx, g, min, s.fetch)
}
func (s *scriptedSource) Watch(ctx context.Context, g string, min uint64) (TopologySnapshot, error) {
	return s.call(ctx, g, min, s.watch)
}

func topologyFixture(rev uint64) TopologySnapshot {
	return TopologySnapshot{ProtocolMajor, "g", rev, RingSpecV1, []RoutingMember{{NodeID: "A", Address: fmt.Sprintf("a%d", rev), Weight: 1, Generation: rev}, {NodeID: "B", Address: fmt.Sprintf("b%d", rev), Weight: 1, Generation: rev}}}
}

func startFixture(t *testing.T, first TopologySnapshot) (*TopologySubscriber, *scriptedSource) {
	t.Helper()
	src := &scriptedSource{fetch: make(chan sourceCall), watch: make(chan sourceCall)}
	go func() { c := <-src.fetch; c.answer <- sourceReply{snapshot: first} }()
	cfg := TopologyConfig{GroupID: "g", StartupTimeout: time.Second, FetchTimeout: time.Second, RecheckInterval: time.Minute, MinBackoff: time.Millisecond, MaxBackoff: 10 * time.Millisecond}
	cfg.RingSpec = first.RingSpec
	s, err := StartTopology(context.Background(), src, cfg)
	if err != nil {
		t.Fatal(err)
	}
	return s, src
}

func TestTopologyPublication(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, src := startFixture(t, topologyFixture(7))
		defer s.Close()
		old := s.Current()
		// A newer snapshot committed between Fetch and Watch is obtained
		// by subscribing from the last published revision.
		c := <-src.watch
		if c.min != 7 {
			t.Fatal(c.min)
		}
		c.answer <- sourceReply{snapshot: topologyFixture(9)}
		c = <-src.watch
		if c.min != 9 || old.Revision() != 7 {
			t.Fatal(c.min)
		}
		current := s.Current()
		for _, next := range []TopologySnapshot{topologyFixture(6), topologyFixture(9)} {
			if next.Revision == 9 {
				next.Members[0], next.Members[1] = next.Members[1], next.Members[0]
			}
			c.answer <- sourceReply{snapshot: next}
			f := <-src.fetch
			if f.min != 9 || s.Current() != current {
				t.Fatal("rollback or redundant publication")
			}
			f.answer <- sourceReply{snapshot: topologyFixture(9)}
			c = <-src.watch
		}
		conflict := topologyFixture(9)
		conflict.Members[0].Address = "changed"
		c.answer <- sourceReply{snapshot: conflict}
		tooLarge := topologyFixture(10)
		tooLarge.Members[0].Weight = 513
		wrongGroup := topologyFixture(10)
		wrongGroup.GroupID = "other"
		unknown := topologyFixture(10)
		unknown.RingSpec = "new"
		for _, next := range []TopologySnapshot{conflict, topologyFixture(8), tooLarge, wrongGroup, unknown} {
			f := <-src.fetch
			if f.min != 9 || s.Current() != current {
				t.Fatal("advanced past rejected snapshot")
			}
			f.answer <- sourceReply{snapshot: next}
		}
		f := <-src.fetch
		empty := topologyFixture(12)
		empty.Members = nil
		f.answer <- sourceReply{snapshot: empty}
		c = <-src.watch
		if c.min != 12 {
			t.Fatal(c.min)
		}
		if _, ok := s.Current().Owner(BlockKey{}); ok {
			t.Fatal("empty group retained owner")
		}
		if member, _ := current.Owner(BlockKey{}); member.Generation != 9 {
			t.Fatal("prior view mutated")
		}
		st := s.Stats()
		if st.Revision != 12 || st.LastSync.IsZero() || st.Rejected[SnapshotConflict] != 2 || st.Rejected[Invalid] != 2 || st.Rejected[Unsupported] != 1 || st.Rejected[StaleRoute] != 1 {
			t.Fatalf("%+v", st)
		}
	})
}

func TestTopologyRefreshAndDisconnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, src := startFixture(t, topologyFixture(7))
		<-src.watch
		short, cancel := context.WithCancel(context.Background())
		first := make(chan error, 1)
		second := make(chan error, 1)
		go func() { first <- s.Refresh(short) }()
		f := <-src.fetch
		go func() { second <- s.Refresh(context.Background()) }()
		synctest.Wait()
		cancel()
		if !errors.Is(<-first, context.Canceled) {
			t.Fatal("reader could not cancel")
		}
		f.answer <- sourceReply{snapshot: topologyFixture(8)}
		if err := <-second; err != nil {
			t.Fatal(err)
		}
		c := <-src.watch
		c.answer <- sourceReply{err: io.EOF}
		f = <-src.fetch
		if f.min != 8 {
			t.Fatal(f.min)
		}
		for range 1024 {
			r := s.Current()
			m, ok := r.Owner(BlockKey{})
			if !ok || r.Revision() != 8 || m.Generation != 8 {
				t.Fatal(m)
			}
		}
		f.answer <- sourceReply{snapshot: topologyFixture(8)}
		<-src.watch
		// No more notifications arrive. Advance the fake clock until the
		// silent subscription is reconciled against the committed snapshot.
		f = <-src.fetch
		if f.min != 8 {
			t.Fatal(f.min)
		}
		f.answer <- sourceReply{snapshot: topologyFixture(10)}
		if c = <-src.watch; c.min != 10 {
			t.Fatal(c.min)
		}
		s.Close()
		if src.active.Load() != 0 {
			t.Fatal("source call survived shutdown")
		}
	})
}

func TestTopologyStartup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		src := &scriptedSource{fetch: make(chan sourceCall), watch: make(chan sourceCall)}
		cfg := TopologyConfig{GroupID: "g", StartupTimeout: time.Second, FetchTimeout: 10 * time.Millisecond, RecheckInterval: time.Minute, MinBackoff: time.Millisecond, MaxBackoff: 10 * time.Millisecond}
		s, err := StartTopology(context.Background(), src, cfg)
		if s != nil || !errors.Is(err, context.DeadlineExceeded) || src.active.Load() != 0 {
			t.Fatalf("%v %v", s, err)
		}
		empty := topologyFixture(1)
		empty.Members = nil
		s, _ = startFixture(t, empty)
		defer s.Close()
		if _, ok := s.Current().Owner(BlockKey{}); ok {
			t.Fatal("expected empty group")
		}
	})
}

func TestTopologyConcurrentLookup(t *testing.T) {
	s, src := startFixture(t, topologyFixture(1))
	defer s.Close()
	var wg sync.WaitGroup
	start := make(chan struct{})
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for range 5000 {
				r := s.Current()
				m, ok := r.Owner(BlockKey{})
				if !ok || m.Generation != r.Revision() || m.Address != fmt.Sprintf("%s%d", strings.ToLower(m.NodeID), r.Revision()) {
					t.Errorf("mixed view %d %+v", r.Revision(), m)
					return
				}
			}
		}()
	}
	close(start)
	for rev := uint64(2); rev <= 30; rev++ {
		c := <-src.watch
		c.answer <- sourceReply{snapshot: topologyFixture(rev)}
	}
	wg.Wait()
}

func TestTopologyCloseDuringFetch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, src := startFixture(t, topologyFixture(3))
		<-src.watch
		waiter := make(chan error, 1)
		go func() { waiter <- s.Refresh(context.Background()) }()
		<-src.fetch
		s.Close()
		if err := <-waiter; !errors.Is(err, context.Canceled) {
			t.Fatalf("pending refresh at shutdown: %v", err)
		}
		if err := s.Refresh(context.Background()); !errors.Is(err, context.Canceled) || src.active.Load() != 0 {
			t.Fatalf("after shutdown: refresh=%v active=%d", err, src.active.Load())
		}
	})
}

func TestTopologyFailedFetchCooldown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, src := startFixture(t, topologyFixture(7))
		defer s.Close()
		<-src.watch
		refresh := func() <-chan error {
			done := make(chan error, 1)
			go func() { done <- s.Refresh(context.Background()) }()
			return done
		}
		first := refresh()
		start := time.Now()
		f := <-src.fetch
		f.answer <- sourceReply{err: io.EOF}
		if err := <-first; !errors.Is(err, io.EOF) {
			t.Fatal(err)
		}
		for range 5 {
			done := refresh()
			synctest.Wait()
			select {
			case err := <-done:
				if !errors.Is(err, io.EOF) {
					t.Fatalf("cached fetch error: %v", err)
				}
			case <-src.fetch:
				t.Fatal("foreground refresh issued a Fetch during cooldown")
			default:
				t.Fatal("foreground refresh blocked during cooldown")
			}
		}
		if s.Current().Revision() != 7 {
			t.Fatal("lost last good ring during cooldown")
		}
		f = <-src.fetch
		if elapsed := time.Since(start); elapsed < s.cfg.MinBackoff/2 || elapsed > s.cfg.MinBackoff {
			t.Fatalf("first fetch retry after %v", elapsed)
		}
		joined := refresh()
		synctest.Wait()
		f.answer <- sourceReply{snapshot: topologyFixture(8)}
		if err := <-joined; err != nil || s.Current().Revision() != 8 {
			t.Fatalf("recovery: err=%v revision=%d", err, s.Current().Revision())
		}
	})
}

func TestTopologyWatchBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, src := startFixture(t, topologyFixture(7))
		defer s.Close()
		watch := <-src.watch
		failWatch := func(want time.Duration) {
			t.Helper()
			start := time.Now()
			watch.answer <- sourceReply{err: io.EOF}
			f := <-src.fetch
			if elapsed := time.Since(start); elapsed < want/2 || elapsed > want {
				t.Fatalf("Watch retry after %v, want [%v, %v]", elapsed, want/2, want)
			}
			f.answer <- sourceReply{snapshot: topologyFixture(7)}
			watch = <-src.watch
		}
		for _, multiplier := range []time.Duration{1, 2, 4} {
			failWatch(multiplier * s.cfg.MinBackoff)
		}
		for range 4 {
			start := time.Now()
			f := <-src.fetch
			if elapsed := time.Since(start); elapsed != s.cfg.RecheckInterval {
				t.Fatalf("scheduled recheck after %v", elapsed)
			}
			f.answer <- sourceReply{snapshot: topologyFixture(7)}
			watch = <-src.watch
		}
		if got := s.Stats().Reconnects; got != 3 {
			t.Fatalf("3 failed watches and 4 healthy rechecks counted as %d reconnects", got)
		}
		failWatch(s.cfg.MinBackoff)
	})
}

func TestTopologyV2FetchWatchAndRefetch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v2 := func(rev uint64) TopologySnapshot { s := topologyFixture(rev); s.RingSpec = RingSpecV2; return s }
		sub, src := startFixture(t, v2(1))
		defer sub.Close()
		(<-src.watch).answer <- sourceReply{snapshot: v2(2)}
		next := <-src.watch
		if next.min != 2 {
			t.Fatal(next.min)
		}
		current := sub.Current()
		next.answer <- sourceReply{snapshot: topologyFixture(3)}
		fetch := <-src.fetch
		if fetch.min != 2 || sub.Current() != current || sub.Stats().Rejected[Unsupported] == 0 {
			t.Fatal(sub.Stats())
		}
		fetch.answer <- sourceReply{snapshot: v2(3)}
		if c := <-src.watch; c.min != 3 || sub.Current().Revision() != 3 {
			t.Fatal(c.min)
		}
	})
}
