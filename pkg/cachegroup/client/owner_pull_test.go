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

package client

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
)

type ownerPullTopo struct{ ring *cg.RingView }

func (t ownerPullTopo) Current() *cg.RingView         { return t.ring }
func (t ownerPullTopo) Refresh(context.Context) error { return nil }

type ownerPullSubmitter struct{ count atomic.Int64 }

func (s *ownerPullSubmitter) TrySubmit(cg.BlockKey) bool { s.count.Add(1); return true }

type ownerPullDirect struct {
	calls atomic.Int64
	data  []byte
	err   error
}

func (d *ownerPullDirect) ReadDirect(_ context.Context, r cg.Request) ([]byte, error) {
	d.calls.Add(1)
	if r.Operation != cg.ReadCached {
		return nil, cg.Invalid
	}
	if d.err != nil {
		return nil, d.err
	}
	return d.data[r.Range.Offset : r.Range.Offset+r.Range.Length], nil
}

type ownerPullRPC struct {
	mu           sync.Mutex
	payload      []byte
	cached       map[cg.BlockKey]bool
	sourceGets   atomic.Int64
	reselects    atomic.Int64
	cachedStatus cg.Status
	rtStatus     cg.Status
}

func (r *ownerPullRPC) Reselect() { r.reselects.Add(1) }

func (r *ownerPullRPC) Call(_ context.Context, _ cg.RoutingMember, q cg.Request) cg.Reply {
	r.mu.Lock()
	defer r.mu.Unlock()
	switch q.Operation {
	case cg.ReadCached:
		if r.cachedStatus != "" {
			return cg.Reply{Status: r.cachedStatus}
		}
		if r.cached[q.Key] {
			return cg.Reply{Status: cg.Data, Bytes: r.payload[q.Range.Offset : q.Range.Offset+q.Range.Length]}
		}
		return cg.Reply{Status: cg.Miss}
	case cg.ReadThrough:
		if r.rtStatus != "" {
			return cg.Reply{Status: r.rtStatus}
		}
		if !r.cached[q.Key] {
			r.sourceGets.Add(1)
			r.cached[q.Key] = true
		}
		return cg.Reply{Status: cg.Data, Bytes: r.payload[q.Range.Offset : q.Range.Offset+q.Range.Length]}
	default:
		return cg.Reply{Status: cg.Unsupported}
	}
}

func newOwnerPullFixture(t *testing.T) (cg.VolumeLayout, *cg.RingView, cg.SliceMapping, []byte) {
	t.Helper()
	layout := cg.VolumeLayout{UUID: [16]byte{7}, BlockSize: 4, MaxSliceSize: 16}
	snap := cg.TopologySnapshot{
		Major:    cg.ProtocolMajor,
		GroupID:  "g",
		RingSpec: cg.RingSpecV1,
		Revision: 1,
		Members:  []cg.RoutingMember{{NodeID: "n1", Address: "127.0.0.1:9444", Weight: 1, Generation: 1}},
	}
	v, st := (cg.SnapshotView{}).Update(snap, "g", cg.RingSpecV1)
	if st != cg.OK {
		t.Fatal(st)
	}
	ring, st := cg.BuildRing(v)
	if st != cg.OK {
		t.Fatal(st)
	}
	mapping := cg.SliceMapping{ID: 42, Size: 4, Length: 4}
	return layout, ring, mapping, []byte("abcd")
}

func TestOwnerPullSingleFlightAndAmplification(t *testing.T) {
	layout, ring, mapping, payload := newOwnerPullFixture(t)
	rpc := &ownerPullRPC{payload: payload, cached: map[cg.BlockKey]bool{}}
	direct := &ownerPullDirect{data: payload}
	loads := &ownerPullSubmitter{}
	rdr := &Reader{
		Group: "g", Layout: layout, Topology: ownerPullTopo{ring},
		RPC: rpc, Direct: direct, Loads: loads,
		Timeout: 2 * time.Second, Attempt: 500 * time.Millisecond,
		ColdReadPolicy: ColdReadOwnerPull,
	}

	var got []byte
	for off := uint32(0); off < 4; off++ {
		buf := make([]byte, 1)
		n, err := rdr.ReadMapping(context.Background(), mapping, off, buf)
		if err != nil || n != 1 {
			t.Fatalf("off=%d n=%d err=%v", off, n, err)
		}
		got = append(got, buf...)
	}
	if string(got) != "abcd" {
		t.Fatalf("got %q, want abcd", got)
	}
	if rpc.sourceGets.Load() != 1 || direct.calls.Load() != 0 || loads.count.Load() != 0 {
		t.Fatalf("amplification violation: sourceGets=%d direct=%d loads=%d", rpc.sourceGets.Load(), direct.calls.Load(), loads.count.Load())
	}
}

func TestOwnerPullDeniedNeverFallsBack(t *testing.T) {
	layout, ring, mapping, payload := newOwnerPullFixture(t)
	for _, tc := range []struct {
		name         string
		cachedStatus cg.Status
		rtStatus     cg.Status
	}{
		{name: "read_cached_denied", cachedStatus: cg.Denied},
		{name: "read_through_denied", rtStatus: cg.Denied},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rpc := &ownerPullRPC{payload: payload, cached: map[cg.BlockKey]bool{}, cachedStatus: tc.cachedStatus, rtStatus: tc.rtStatus}
			direct := &ownerPullDirect{data: payload}
			loads := &ownerPullSubmitter{}
			rdr := &Reader{
				Group: "g", Layout: layout, Topology: ownerPullTopo{ring},
				RPC: rpc, Direct: direct, Loads: loads,
				Timeout: 2 * time.Second, Attempt: 500 * time.Millisecond,
				ColdReadPolicy: ColdReadOwnerPull,
			}
			_, err := rdr.ReadMapping(context.Background(), mapping, 0, make([]byte, 2))
			if !errors.Is(err, cg.Denied) {
				t.Fatalf("got %v, want Denied", err)
			}
			if direct.calls.Load() != 0 || rpc.reselects.Load() != 0 || loads.count.Load() != 0 {
				t.Fatalf("denied bypassed: direct=%d reselect=%d loads=%d", direct.calls.Load(), rpc.reselects.Load(), loads.count.Load())
			}
		})
	}
}

func TestOwnerPullFallbackOnBusyAndNoSourceErrorRetry(t *testing.T) {
	layout, ring, mapping, payload := newOwnerPullFixture(t)

	// Busy -> controlled fallback to Direct, no Loads submission.
	rpc := &ownerPullRPC{payload: payload, cached: map[cg.BlockKey]bool{}, rtStatus: cg.Busy}
	direct := &ownerPullDirect{data: payload}
	loads := &ownerPullSubmitter{}
	rdr := &Reader{
		Group: "g", Layout: layout, Topology: ownerPullTopo{ring},
		RPC: rpc, Direct: direct, Loads: loads,
		Timeout: 2 * time.Second, Attempt: 500 * time.Millisecond,
		ColdReadPolicy: ColdReadOwnerPull,
	}
	buf := make([]byte, 2)
	if n, err := rdr.ReadMapping(context.Background(), mapping, 1, buf); err != nil || n != 2 || string(buf) != "bc" {
		t.Fatalf("fallback failed: n=%d err=%v buf=%q", n, err, buf)
	}
	if direct.calls.Load() != 1 || loads.count.Load() != 0 {
		t.Fatalf("unexpected fallback counters: direct=%d loads=%d", direct.calls.Load(), loads.count.Load())
	}

	// SourceError -> do NOT retry via Direct.
	rpc.rtStatus = cg.SourceError
	direct.calls.Store(0)
	if _, err := rdr.ReadMapping(context.Background(), mapping, 0, buf); !errors.Is(err, cg.SourceError) || direct.calls.Load() != 0 {
		t.Fatalf("source error fallback: err=%v direct=%d", err, direct.calls.Load())
	}

	// Direct == nil works on healthy ReadThrough.
	rpc.rtStatus = ""
	rdr.Direct = nil
	if n, err := rdr.ReadMapping(context.Background(), mapping, 0, buf); err != nil || n != 2 || string(buf) != "ab" {
		t.Fatalf("direct=nil owner_pull failed: n=%d err=%v buf=%q", n, err, buf)
	}

	// Invalid policy rejected immediately.
	rdr.ColdReadPolicy = "unknown"
	if _, err := rdr.ReadMapping(context.Background(), mapping, 0, buf); !errors.Is(err, cg.Invalid) {
		t.Fatalf("invalid policy err=%v", err)
	}
}

type slowOwnerRPC struct {
	delay        time.Duration
	payload      []byte
	seenDeadline time.Time
	cachedCalls  atomic.Int64
	throughCalls atomic.Int64
}

func (s *slowOwnerRPC) Call(ctx context.Context, _ cg.RoutingMember, q cg.Request) cg.Reply {
	if q.Operation == cg.ReadCached {
		s.cachedCalls.Add(1)
		return cg.Reply{Status: cg.Miss}
	}
	s.throughCalls.Add(1)
	s.seenDeadline = q.Deadline
	select {
	case <-time.After(s.delay):
		return cg.Reply{Status: cg.Data, Bytes: append([]byte(nil), s.payload[q.Range.Offset:q.Range.Offset+q.Range.Length]...)}
	case <-ctx.Done():
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return cg.Reply{Status: cg.Deadline}
		}
		return cg.Reply{Status: cg.Canceled}
	}
}

func TestOwnerPullBudgetDependsOnDirectCapability(t *testing.T) {
	layout, ring, mapping, payload := newOwnerPullFixture(t)

	// Without Direct, ReadThrough receives the full remaining budget D and succeeds
	// even when the owner takes longer than Attempt.
	slow := &slowOwnerRPC{delay: 120 * time.Millisecond, payload: payload}
	rdr := &Reader{
		Group: "g", Layout: layout, Topology: ownerPullTopo{ring},
		RPC: slow, Direct: nil,
		Timeout: 400 * time.Millisecond, Attempt: 50 * time.Millisecond,
		ColdReadPolicy: ColdReadOwnerPull,
	}
	buf := make([]byte, 2)
	start := time.Now()
	if n, err := rdr.ReadMapping(context.Background(), mapping, 0, buf); err != nil || n != 2 || string(buf) != "ab" {
		t.Fatalf("direct=nil slow owner failed: n=%d err=%v buf=%q", n, err, buf)
	}
	if rem := slow.seenDeadline.Sub(start); rem < 300*time.Millisecond {
		t.Fatalf("expected full remaining budget for ReadThrough without Direct, got %s", rem)
	}

	// Shorter parent deadline must never be extended.
	parent, cancel := context.WithTimeout(context.Background(), 90*time.Millisecond)
	defer cancel()
	parentDeadline, _ := parent.Deadline()
	slowParent := &slowOwnerRPC{delay: 200 * time.Millisecond, payload: payload}
	rdr.RPC = slowParent
	if _, err := rdr.ReadMapping(parent, mapping, 0, buf); !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, cg.Deadline) {
		t.Fatalf("expected deadline error under short parent ctx, got %v", err)
	}
	if slowParent.seenDeadline.After(parentDeadline.Add(time.Millisecond)) {
		t.Fatalf("owner deadline %s exceeded parent deadline %s", slowParent.seenDeadline, parentDeadline)
	}

	// With Direct, ReadThrough is capped at Attempt so room remains for Direct.
	slowWithDirect := &slowOwnerRPC{delay: 180 * time.Millisecond, payload: payload}
	direct := &ownerPullDirect{data: payload}
	rdr.RPC = slowWithDirect
	rdr.Direct = direct
	if n, err := rdr.ReadMapping(context.Background(), mapping, 1, buf); err != nil || n != 2 || string(buf) != "bc" {
		t.Fatalf("with-Direct fallback failed: n=%d err=%v buf=%q", n, err, buf)
	}
	if direct.calls.Load() != 1 {
		t.Fatalf("expected 1 Direct fallback after Attempt cap, got %d", direct.calls.Load())
	}
}

type scriptedOwnerRPC struct {
	fn func(context.Context, cg.RoutingMember, cg.Request) cg.Reply
}

func (s scriptedOwnerRPC) Call(ctx context.Context, m cg.RoutingMember, q cg.Request) cg.Reply {
	return s.fn(ctx, m, q)
}

func TestOwnerPullBusyRetryAndTerminalOrder(t *testing.T) {
	layout, ring, mapping, payload := newOwnerPullFixture(t)
	buf := make([]byte, 2)

	// 1. Busy -> backoff -> Data on the same owner without Direct.
	var rtCalls atomic.Int64
	var owners []string
	var gens []uint64
	rdr := &Reader{
		Group: "g", Layout: layout, Topology: ownerPullTopo{ring},
		RPC: scriptedOwnerRPC{fn: func(_ context.Context, m cg.RoutingMember, q cg.Request) cg.Reply {
			if q.Operation == cg.ReadCached {
				return cg.Reply{Status: cg.Miss}
			}
			owners = append(owners, m.NodeID)
			gens = append(gens, m.Generation)
			if rtCalls.Add(1) == 1 {
				return cg.Reply{Status: cg.Busy}
			}
			return cg.Reply{Status: cg.Data, Bytes: append([]byte(nil), payload[q.Range.Offset:q.Range.Offset+q.Range.Length]...)}
		}},
		Timeout: 500 * time.Millisecond, Attempt: 100 * time.Millisecond,
		ColdReadPolicy: ColdReadOwnerPull,
	}
	start := time.Now()
	if n, err := rdr.ReadMapping(context.Background(), mapping, 0, buf); err != nil || n != 2 || string(buf) != "ab" {
		t.Fatalf("Busy->Data retry failed: n=%d err=%v buf=%q", n, err, buf)
	}
	if rtCalls.Load() != 2 || time.Since(start) < busyBackoffMin || owners[0] != owners[1] || gens[0] != gens[1] {
		t.Fatalf("unexpected retry behavior: calls=%d elapsed=%s owners=%v gens=%v", rtCalls.Load(), time.Since(start), owners, gens)
	}

	// 2. Sustained Busy exits after exactly 2 ReadThrough calls.
	rtCalls.Store(0)
	rdr.RPC = scriptedOwnerRPC{fn: func(_ context.Context, _ cg.RoutingMember, q cg.Request) cg.Reply {
		if q.Operation == cg.ReadCached {
			return cg.Reply{Status: cg.Miss}
		}
		rtCalls.Add(1)
		return cg.Reply{Status: cg.Busy}
	}}
	if _, err := rdr.ReadMapping(context.Background(), mapping, 0, buf); !errors.Is(err, cg.Busy) || rtCalls.Load() != 2 {
		t.Fatalf("sustained Busy: err=%v calls=%d", err, rtCalls.Load())
	}

	// 3. Busy with insufficient remaining time returns immediately without retrying.
	rtCalls.Store(0)
	rdr.Timeout = 40 * time.Millisecond
	rdr.Attempt = 10 * time.Millisecond
	if _, err := rdr.ReadMapping(context.Background(), mapping, 0, buf); !errors.Is(err, cg.Busy) || rtCalls.Load() != 1 {
		t.Fatalf("short budget Busy: err=%v calls=%d", err, rtCalls.Load())
	}
	rdr.Timeout = 500 * time.Millisecond
	rdr.Attempt = 100 * time.Millisecond

	// 4. Cancel during Busy backoff returns context.Canceled cleanly.
	ctxCancel, cancel := context.WithCancel(context.Background())
	rdr.RPC = scriptedOwnerRPC{fn: func(_ context.Context, _ cg.RoutingMember, q cg.Request) cg.Reply {
		if q.Operation == cg.ReadCached {
			return cg.Reply{Status: cg.Miss}
		}
		go func() {
			time.Sleep(10 * time.Millisecond)
			cancel()
		}()
		return cg.Reply{Status: cg.Busy}
	}}
	if _, err := rdr.ReadMapping(ctxCancel, mapping, 0, buf); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected Canceled during backoff, got %v", err)
	}

	// 5. Busy -> Denied stops immediately without further retries.
	rtCalls.Store(0)
	rdr.RPC = scriptedOwnerRPC{fn: func(_ context.Context, _ cg.RoutingMember, q cg.Request) cg.Reply {
		if q.Operation == cg.ReadCached {
			return cg.Reply{Status: cg.Miss}
		}
		if rtCalls.Add(1) == 1 {
			return cg.Reply{Status: cg.Busy}
		}
		return cg.Reply{Status: cg.Denied}
	}}
	if _, err := rdr.ReadMapping(context.Background(), mapping, 0, buf); !errors.Is(err, cg.Denied) || rtCalls.Load() != 2 {
		t.Fatalf("Busy->Denied: err=%v calls=%d", err, rtCalls.Load())
	}

	// 6. Empty topology with Direct == nil returns Unavailable (not Miss).
	emptyRdr := &Reader{
		Group: "g", Layout: layout, Topology: ownerPullTopo{nil},
		RPC: rdr.RPC, Timeout: 200 * time.Millisecond, Attempt: 50 * time.Millisecond,
		ColdReadPolicy: ColdReadOwnerPull,
	}
	if _, err := emptyRdr.ReadMapping(context.Background(), mapping, 0, buf); !errors.Is(err, cg.Unavailable) {
		t.Fatalf("empty topology err=%v, want Unavailable", err)
	}

	// 7. Late Data arriving after parent cancellation is NOT delivered.
	lateCtx, lateCancel := context.WithCancel(context.Background())
	rdr.RPC = scriptedOwnerRPC{fn: func(_ context.Context, _ cg.RoutingMember, q cg.Request) cg.Reply {
		if q.Operation == cg.ReadCached {
			return cg.Reply{Status: cg.Miss}
		}
		lateCancel()
		return cg.Reply{Status: cg.Data, Bytes: []byte("ab")}
	}}
	if _, err := rdr.ReadMapping(lateCtx, mapping, 0, buf); !errors.Is(err, context.Canceled) {
		t.Fatalf("late Data after cancel err=%v, want context.Canceled", err)
	}

	// 8. Explicit Denied wins even when parent context is canceled simultaneously.
	denCtx, denCancel := context.WithCancel(context.Background())
	rdr.RPC = scriptedOwnerRPC{fn: func(_ context.Context, _ cg.RoutingMember, q cg.Request) cg.Reply {
		denCancel()
		return cg.Reply{Status: cg.Denied}
	}}
	if _, err := rdr.ReadMapping(denCtx, mapping, 0, buf); !errors.Is(err, cg.Denied) {
		t.Fatalf("Denied+cancel err=%v, want Denied", err)
	}
}

type countingOwnerTopo struct {
	ring      *cg.RingView
	refreshes atomic.Int64
}

func (t *countingOwnerTopo) Current() *cg.RingView { return t.ring }
func (t *countingOwnerTopo) Refresh(context.Context) error {
	t.refreshes.Add(1)
	return nil
}

func newTwoNodeOwnerFixture(t *testing.T) (cg.VolumeLayout, *cg.RingView, cg.RoutingMember, cg.SliceMapping, []byte) {
	t.Helper()
	layout := cg.VolumeLayout{UUID: [16]byte{9}, BlockSize: 4, MaxSliceSize: 16}
	snap := cg.TopologySnapshot{
		Major:    cg.ProtocolMajor,
		GroupID:  "g",
		RingSpec: cg.RingSpecV1,
		Revision: 1,
		Members: []cg.RoutingMember{
			{NodeID: "n1", Address: "127.0.0.1:9444", Weight: 1, Generation: 11},
			{NodeID: "n2", Address: "127.0.0.1:9445", Weight: 1, Generation: 22},
		},
	}
	v, st := (cg.SnapshotView{}).Update(snap, "g", cg.RingSpecV1)
	if st != cg.OK {
		t.Fatal(st)
	}
	ring, st := cg.BuildRing(v)
	if st != cg.OK {
		t.Fatal(st)
	}
	mapping := cg.SliceMapping{ID: 77, Size: 4, Length: 4}
	key, _, err := mapping.Next(layout, 0, 2)
	if err != nil {
		t.Fatal(err)
	}
	owner, ok := ring.Owner(key)
	if !ok {
		t.Fatal("missing owner")
	}
	return layout, ring, owner, mapping, []byte("wxyz")
}

func TestReadCachedBusyStaysOnOwner(t *testing.T) {
	layout, ring, owner, mapping, payload := newTwoNodeOwnerFixture(t)
	buf := make([]byte, 2)

	// 1. owner_pull without Direct: Busy -> backoff -> ReadCached Data on the same owner,
	// zero Refresh, zero backup node traffic, zero ReadThrough.
	t.Run("owner_pull_no_direct_retry_data", func(t *testing.T) {
		topo := &countingOwnerTopo{ring: ring}
		var mu sync.Mutex
		var seen []string
		var gens []uint64
		var cachedCalls, rtCalls atomic.Int64
		rdr := &Reader{
			Group: "g", Layout: layout, Topology: topo,
			RPC: scriptedOwnerRPC{fn: func(_ context.Context, m cg.RoutingMember, q cg.Request) cg.Reply {
				mu.Lock()
				seen = append(seen, m.NodeID)
				gens = append(gens, m.Generation)
				mu.Unlock()
				if q.Operation == cg.ReadThrough {
					rtCalls.Add(1)
					return cg.Reply{Status: cg.SourceError}
				}
				if cachedCalls.Add(1) == 1 {
					return cg.Reply{Status: cg.Busy}
				}
				return cg.Reply{Status: cg.Data, Bytes: append([]byte(nil), payload[q.Range.Offset:q.Range.Offset+q.Range.Length]...)}
			}},
			Timeout: 500 * time.Millisecond, Attempt: 100 * time.Millisecond,
			ColdReadPolicy: ColdReadOwnerPull,
		}
		start := time.Now()
		n, err := rdr.ReadMapping(context.Background(), mapping, 0, buf)
		elapsed := time.Since(start)
		if err != nil || n != 2 || string(buf) != "wx" {
			t.Fatalf("got n=%d err=%v buf=%q", n, err, buf)
		}
		if cachedCalls.Load() != 2 || rtCalls.Load() != 0 || topo.refreshes.Load() != 0 || elapsed < cacheBusyBackoffMin {
			t.Fatalf("cached=%d rt=%d refreshes=%d elapsed=%s", cachedCalls.Load(), rtCalls.Load(), topo.refreshes.Load(), elapsed)
		}
		if len(seen) != 2 || seen[0] != owner.NodeID || seen[1] != owner.NodeID || gens[0] != owner.Generation || gens[1] != owner.Generation {
			t.Fatalf("expected same owner %s/%d, got nodes=%v gens=%v", owner.NodeID, owner.Generation, seen, gens)
		}
	})

	// 2. owner_pull without Direct: sustained Busy stops after 2 ReadCached calls (zero ReadThrough).
	t.Run("owner_pull_no_direct_sustained_busy", func(t *testing.T) {
		topo := &countingOwnerTopo{ring: ring}
		var cachedCalls, rtCalls atomic.Int64
		rdr := &Reader{
			Group: "g", Layout: layout, Topology: topo,
			RPC: scriptedOwnerRPC{fn: func(_ context.Context, m cg.RoutingMember, q cg.Request) cg.Reply {
				if m.NodeID != owner.NodeID {
					t.Errorf("reselected non-owner %s (owner=%s)", m.NodeID, owner.NodeID)
				}
				if q.Operation == cg.ReadThrough {
					rtCalls.Add(1)
					return cg.Reply{Status: cg.SourceError}
				}
				cachedCalls.Add(1)
				return cg.Reply{Status: cg.Busy}
			}},
			Timeout: 500 * time.Millisecond, Attempt: 100 * time.Millisecond,
			ColdReadPolicy: ColdReadOwnerPull,
		}
		if _, err := rdr.ReadMapping(context.Background(), mapping, 0, buf); !errors.Is(err, cg.Busy) {
			t.Fatalf("got err=%v, want Busy", err)
		}
		if cachedCalls.Load() != 2 || rtCalls.Load() != 0 || topo.refreshes.Load() != 0 {
			t.Fatalf("cached=%d rt=%d refreshes=%d", cachedCalls.Load(), rtCalls.Load(), topo.refreshes.Load())
		}
	})

	// 3. owner_pull without Direct: Busy -> Miss proceeds to ReadThrough on the same owner.
	t.Run("owner_pull_no_direct_busy_then_miss", func(t *testing.T) {
		topo := &countingOwnerTopo{ring: ring}
		var cachedCalls, rtCalls atomic.Int64
		rdr := &Reader{
			Group: "g", Layout: layout, Topology: topo,
			RPC: scriptedOwnerRPC{fn: func(_ context.Context, m cg.RoutingMember, q cg.Request) cg.Reply {
				if m.NodeID != owner.NodeID {
					t.Errorf("non-owner %s called", m.NodeID)
				}
				if q.Operation == cg.ReadCached {
					if cachedCalls.Add(1) == 1 {
						return cg.Reply{Status: cg.Busy}
					}
					return cg.Reply{Status: cg.Miss}
				}
				rtCalls.Add(1)
				return cg.Reply{Status: cg.Data, Bytes: append([]byte(nil), payload[q.Range.Offset:q.Range.Offset+q.Range.Length]...)}
			}},
			Timeout: 500 * time.Millisecond, Attempt: 100 * time.Millisecond,
			ColdReadPolicy: ColdReadOwnerPull,
		}
		if n, err := rdr.ReadMapping(context.Background(), mapping, 1, buf); err != nil || n != 2 || string(buf) != "xy" {
			t.Fatalf("got n=%d err=%v buf=%q", n, err, buf)
		}
		if cachedCalls.Load() != 2 || rtCalls.Load() != 1 || topo.refreshes.Load() != 0 {
			t.Fatalf("cached=%d rt=%d refreshes=%d", cachedCalls.Load(), rtCalls.Load(), topo.refreshes.Load())
		}
	})

	// 4. owner_pull without Direct: Busy -> Denied (with concurrent cancel) returns Denied.
	t.Run("owner_pull_no_direct_busy_then_denied", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		var cachedCalls, rtCalls atomic.Int64
		rdr := &Reader{
			Group: "g", Layout: layout, Topology: &countingOwnerTopo{ring: ring},
			RPC: scriptedOwnerRPC{fn: func(_ context.Context, _ cg.RoutingMember, q cg.Request) cg.Reply {
				if q.Operation == cg.ReadThrough {
					rtCalls.Add(1)
					return cg.Reply{Status: cg.SourceError}
				}
				if cachedCalls.Add(1) == 1 {
					return cg.Reply{Status: cg.Busy}
				}
				cancel()
				return cg.Reply{Status: cg.Denied}
			}},
			Timeout: 500 * time.Millisecond, Attempt: 100 * time.Millisecond,
			ColdReadPolicy: ColdReadOwnerPull,
		}
		if _, err := rdr.ReadMapping(ctx, mapping, 0, buf); !errors.Is(err, cg.Denied) {
			t.Fatalf("got err=%v, want Denied", err)
		}
		if cachedCalls.Load() != 2 || rtCalls.Load() != 0 {
			t.Fatalf("cached=%d rt=%d", cachedCalls.Load(), rtCalls.Load())
		}
	})

	// 5. owner_pull without Direct: short budget or cancel during backoff skips retry.
	t.Run("owner_pull_no_direct_short_budget_and_cancel", func(t *testing.T) {
		var cachedCalls atomic.Int64
		rdr := &Reader{
			Group: "g", Layout: layout, Topology: &countingOwnerTopo{ring: ring},
			RPC: scriptedOwnerRPC{fn: func(_ context.Context, _ cg.RoutingMember, _ cg.Request) cg.Reply {
				cachedCalls.Add(1)
				return cg.Reply{Status: cg.Busy}
			}},
			Timeout: 8 * time.Millisecond, Attempt: 4 * time.Millisecond,
			ColdReadPolicy: ColdReadOwnerPull,
		}
		if _, err := rdr.ReadMapping(context.Background(), mapping, 0, buf); !errors.Is(err, cg.Busy) || cachedCalls.Load() != 1 {
			t.Fatalf("short budget: err=%v cached=%d", err, cachedCalls.Load())
		}

		ctx, cancel := context.WithCancel(context.Background())
		cachedCalls.Store(0)
		rdr.Timeout = 500 * time.Millisecond
		rdr.Attempt = 100 * time.Millisecond
		rdr.RPC = scriptedOwnerRPC{fn: func(_ context.Context, _ cg.RoutingMember, _ cg.Request) cg.Reply {
			cachedCalls.Add(1)
			go func() {
				time.Sleep(2 * time.Millisecond)
				cancel()
			}()
			return cg.Reply{Status: cg.Busy}
		}}
		if _, err := rdr.ReadMapping(ctx, mapping, 0, buf); !errors.Is(err, context.Canceled) || cachedCalls.Load() != 1 {
			t.Fatalf("cancel during backoff: err=%v cached=%d", err, cachedCalls.Load())
		}
	})

	// 6. owner_pull with Direct: ReadCached Busy skips ReselectNode AND ReadThrough, goes straight to Direct.
	t.Run("owner_pull_with_direct_skips_reselect_and_through", func(t *testing.T) {
		topo := &countingOwnerTopo{ring: ring}
		direct := &ownerPullDirect{data: payload}
		loads := &ownerPullSubmitter{}
		var cachedCalls, rtCalls atomic.Int64
		rdr := &Reader{
			Group: "g", Layout: layout, Topology: topo,
			Direct: direct, Loads: loads,
			RPC: scriptedOwnerRPC{fn: func(_ context.Context, m cg.RoutingMember, q cg.Request) cg.Reply {
				if m.NodeID != owner.NodeID {
					t.Errorf("non-owner %s called", m.NodeID)
				}
				if q.Operation == cg.ReadThrough {
					rtCalls.Add(1)
					return cg.Reply{Status: cg.SourceError}
				}
				cachedCalls.Add(1)
				return cg.Reply{Status: cg.Busy}
			}},
			Timeout: 500 * time.Millisecond, Attempt: 100 * time.Millisecond,
			ColdReadPolicy: ColdReadOwnerPull,
		}
		if n, err := rdr.ReadMapping(context.Background(), mapping, 0, buf); err != nil || n != 2 || string(buf) != "wx" {
			t.Fatalf("got n=%d err=%v buf=%q", n, err, buf)
		}
		if cachedCalls.Load() != 1 || rtCalls.Load() != 0 || direct.calls.Load() != 1 || topo.refreshes.Load() != 0 || loads.count.Load() != 0 {
			t.Fatalf("cached=%d rt=%d direct=%d refreshes=%d loads=%d", cachedCalls.Load(), rtCalls.Load(), direct.calls.Load(), topo.refreshes.Load(), loads.count.Load())
		}
	})

	// 7. direct_first with and without Direct: ReadCached Busy never reselects non-owner.
	t.Run("direct_first_busy_no_reselect", func(t *testing.T) {
		topo := &countingOwnerTopo{ring: ring}
		direct := &ownerPullDirect{data: payload}
		var cachedCalls atomic.Int64
		rdr := &Reader{
			Group: "g", Layout: layout, Topology: topo, Direct: direct,
			RPC: scriptedOwnerRPC{fn: func(_ context.Context, m cg.RoutingMember, _ cg.Request) cg.Reply {
				if m.NodeID != owner.NodeID {
					t.Errorf("non-owner %s called", m.NodeID)
				}
				cachedCalls.Add(1)
				return cg.Reply{Status: cg.Busy}
			}},
			Timeout: 500 * time.Millisecond, Attempt: 100 * time.Millisecond,
			ColdReadPolicy: ColdReadDirectFirst,
		}
		if n, err := rdr.ReadMapping(context.Background(), mapping, 0, buf); err != nil || n != 2 || string(buf) != "wx" {
			t.Fatalf("direct_first with Direct: n=%d err=%v buf=%q", n, err, buf)
		}
		if cachedCalls.Load() != 1 || direct.calls.Load() != 1 || topo.refreshes.Load() != 0 {
			t.Fatalf("direct_first with Direct: cached=%d direct=%d refreshes=%d", cachedCalls.Load(), direct.calls.Load(), topo.refreshes.Load())
		}

		// Without Direct, ReadThrough stays on the same owner.
		cachedCalls.Store(0)
		var rtCalls atomic.Int64
		rdr.Direct = nil
		rdr.RPC = scriptedOwnerRPC{fn: func(_ context.Context, m cg.RoutingMember, q cg.Request) cg.Reply {
			if m.NodeID != owner.NodeID {
				t.Errorf("non-owner %s called", m.NodeID)
			}
			if q.Operation == cg.ReadCached {
				cachedCalls.Add(1)
				return cg.Reply{Status: cg.Busy}
			}
			rtCalls.Add(1)
			return cg.Reply{Status: cg.Data, Bytes: append([]byte(nil), payload[q.Range.Offset:q.Range.Offset+q.Range.Length]...)}
		}}
		if n, err := rdr.ReadMapping(context.Background(), mapping, 2, buf); err != nil || n != 2 || string(buf) != "yz" {
			t.Fatalf("direct_first no Direct: n=%d err=%v buf=%q", n, err, buf)
		}
		if cachedCalls.Load() != 1 || rtCalls.Load() != 1 || topo.refreshes.Load() != 0 {
			t.Fatalf("direct_first no Direct: cached=%d rt=%d refreshes=%d", cachedCalls.Load(), rtCalls.Load(), topo.refreshes.Load())
		}
	})
}
