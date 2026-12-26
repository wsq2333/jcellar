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
	"bytes"
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
)

type intoTestRPC struct {
	calls     atomic.Int32
	intoCalls atomic.Int32
	fn        func(context.Context, cg.RoutingMember, cg.Request, []byte) cg.Reply
}

func (f *intoTestRPC) Call(ctx context.Context, m cg.RoutingMember, q cg.Request) cg.Reply {
	f.calls.Add(1)
	return f.fn(ctx, m, q, nil)
}

func (f *intoTestRPC) CallInto(ctx context.Context, m cg.RoutingMember, q cg.Request, dst []byte) cg.Reply {
	f.intoCalls.Add(1)
	return f.fn(ctx, m, q, dst)
}

type callOnlyRPC struct {
	calls atomic.Int32
	data  []byte
}

func (f *callOnlyRPC) Call(_ context.Context, _ cg.RoutingMember, q cg.Request) cg.Reply {
	f.calls.Add(1)
	return cg.Reply{Status: cg.Data, Bytes: f.data[q.Range.Offset : q.Range.Offset+q.Range.Length]}
}

type intoStaticTopo struct{ ring *cg.RingView }

func (t *intoStaticTopo) Current() *cg.RingView         { return t.ring }
func (t *intoStaticTopo) Refresh(context.Context) error { return nil }

func newIntoTopology(t *testing.T, nodeID string) *intoStaticTopo {
	t.Helper()
	snap := cg.TopologySnapshot{
		Major:    cg.ProtocolMajor,
		GroupID:  "g",
		RingSpec: cg.RingSpecV1,
		Revision: 1,
		Members:  []cg.RoutingMember{{NodeID: nodeID, Address: "127.0.0.1:9444", Weight: 1, Generation: 1}},
	}
	v, st := (cg.SnapshotView{}).Update(snap, "g", cg.RingSpecV1)
	if st != cg.OK {
		t.Fatal(st)
	}
	ring, st := cg.BuildRing(v)
	if st != cg.OK {
		t.Fatal(st)
	}
	return &intoStaticTopo{ring: ring}
}

func TestReadMappingUsesIntoRPCZeroSelfCopy(t *testing.T) {
	layout := cg.VolumeLayout{UUID: [16]byte{1}, BlockSize: 4096, MaxSliceSize: 16384}
	topo := newIntoTopology(t, "n1")
	payload := bytes.Repeat([]byte("abcd1234"), 1024) // 8 KiB across two 4 KiB blocks
	rpc := &intoTestRPC{fn: func(_ context.Context, _ cg.RoutingMember, q cg.Request, dst []byte) cg.Reply {
		if dst == nil || len(dst) != int(q.Range.Length) {
			t.Errorf("expected dst of len %d, got %v", q.Range.Length, dst)
			return cg.Reply{Status: cg.Invalid}
		}
		start := int(q.Key.BlockIndex)*4096 + int(q.Range.Offset)
		copy(dst, payload[start:start+int(q.Range.Length)])
		return cg.Reply{Status: cg.Data, Bytes: dst}
	}}
	r := &Reader{
		Group: "g", Layout: layout, Topology: topo, RPC: rpc,
		Timeout: time.Second, Attempt: 200 * time.Millisecond, ColdReadPolicy: ColdReadOwnerPull,
	}
	dst := make([]byte, len(payload))
	n, err := r.ReadMapping(t.Context(), cg.SliceMapping{ID: 1, Size: uint32(len(payload)), Length: uint32(len(payload))}, 0, dst)
	if err != nil || n != len(payload) || !bytes.Equal(dst, payload) {
		t.Fatalf("unexpected result: n=%d err=%v", n, err)
	}
	if rpc.intoCalls.Load() != 2 || rpc.calls.Load() != 0 {
		t.Fatalf("expected 2 CallInto and 0 Call, got into=%d call=%d", rpc.intoCalls.Load(), rpc.calls.Load())
	}
}

func TestReadMappingFallsBackWithoutIntoRPC(t *testing.T) {
	layout := cg.VolumeLayout{UUID: [16]byte{2}, BlockSize: 4096, MaxSliceSize: 16384}
	topo := newIntoTopology(t, "n1")
	payload := bytes.Repeat([]byte("wxyz"), 512)
	rpc := &callOnlyRPC{data: payload}
	r := &Reader{
		Group: "g", Layout: layout, Topology: topo, RPC: rpc,
		Timeout: time.Second, Attempt: 200 * time.Millisecond,
	}
	dst := make([]byte, len(payload))
	n, err := r.ReadMapping(t.Context(), cg.SliceMapping{ID: 1, Size: uint32(len(payload)), Length: uint32(len(payload))}, 0, dst)
	if err != nil || n != len(payload) || !bytes.Equal(dst, payload) || rpc.calls.Load() != 1 {
		t.Fatalf("unexpected fallback result: n=%d err=%v calls=%d", n, err, rpc.calls.Load())
	}
}

func TestReadMappingIntoRPCFailureAndDenied(t *testing.T) {
	layout := cg.VolumeLayout{UUID: [16]byte{3}, BlockSize: 4096, MaxSliceSize: 16384}
	topo := newIntoTopology(t, "n1")

	t.Run("partial_dirty_write_excluded_on_error", func(t *testing.T) {
		rpc := &intoTestRPC{fn: func(_ context.Context, _ cg.RoutingMember, q cg.Request, dst []byte) cg.Reply {
			if q.Key.BlockIndex == 0 {
				copy(dst, bytes.Repeat([]byte("A"), len(dst)))
				return cg.Reply{Status: cg.Data, Bytes: dst}
			}
			copy(dst[:64], bytes.Repeat([]byte("X"), 64))
			return cg.Reply{Status: cg.Corrupt}
		}}
		r := &Reader{
			Group: "g", Layout: layout, Topology: topo, RPC: rpc,
			Timeout: time.Second, Attempt: 200 * time.Millisecond, ColdReadPolicy: ColdReadOwnerPull,
		}
		dst := make([]byte, 8192)
		n, err := r.ReadMapping(t.Context(), cg.SliceMapping{ID: 1, Size: 8192, Length: 8192}, 0, dst)
		if !errors.Is(err, cg.Corrupt) || n != 4096 {
			t.Fatalf("expected (4096, Corrupt), got (%d, %v)", n, err)
		}
		if !bytes.Equal(dst[:4096], bytes.Repeat([]byte("A"), 4096)) {
			t.Fatal("first verified block corrupted")
		}
	})

	t.Run("denied_after_partial_write_wins_over_cancel", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		direct := &ownerPullDirect{err: cg.Unavailable}
		rpc := &intoTestRPC{fn: func(_ context.Context, _ cg.RoutingMember, _ cg.Request, dst []byte) cg.Reply {
			copy(dst[:32], bytes.Repeat([]byte("Z"), 32))
			cancel()
			return cg.Reply{Status: cg.Denied}
		}}
		r := &Reader{
			Group: "g", Layout: layout, Topology: topo, RPC: rpc,
			Direct:         direct,
			Timeout:        time.Second,
			Attempt:        200 * time.Millisecond,
			ColdReadPolicy: ColdReadOwnerPull,
		}
		dst := make([]byte, 4096)
		n, err := r.ReadMapping(ctx, cg.SliceMapping{ID: 1, Size: 4096, Length: 4096}, 0, dst)
		if !errors.Is(err, cg.Denied) || n != 0 || direct.calls.Load() != 0 {
			t.Fatalf("expected (0, Denied) with 0 direct calls, got (%d, %v, direct=%d)", n, err, direct.calls.Load())
		}
	})

	t.Run("owner_pull_busy_retry_reuses_dst", func(t *testing.T) {
		want := bytes.Repeat([]byte("Q"), 4096)
		var rtCalls atomic.Int32
		rpc := &intoTestRPC{fn: func(_ context.Context, _ cg.RoutingMember, q cg.Request, dst []byte) cg.Reply {
			if q.Operation == cg.ReadCached {
				return cg.Reply{Status: cg.Miss}
			}
			if rtCalls.Add(1) == 1 {
				copy(dst[:16], bytes.Repeat([]byte("!"), 16))
				return cg.Reply{Status: cg.Busy}
			}
			copy(dst, want)
			return cg.Reply{Status: cg.Data, Bytes: dst}
		}}
		r := &Reader{
			Group: "g", Layout: layout, Topology: topo, RPC: rpc,
			Timeout: time.Second, Attempt: 200 * time.Millisecond, ColdReadPolicy: ColdReadOwnerPull,
		}
		dst := make([]byte, 4096)
		n, err := r.ReadMapping(t.Context(), cg.SliceMapping{ID: 1, Size: 4096, Length: 4096}, 0, dst)
		if err != nil || n != 4096 || !bytes.Equal(dst, want) || rtCalls.Load() != 2 {
			t.Fatalf("unexpected retry result: n=%d err=%v rtCalls=%d", n, err, rtCalls.Load())
		}
	})
}
