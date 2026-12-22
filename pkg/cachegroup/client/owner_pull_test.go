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

func (t ownerPullTopo) Current() *cg.RingView          { return t.ring }
func (t ownerPullTopo) Refresh(context.Context) error  { return nil }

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
