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

package rpc_test

import (
	"bytes"
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
	"github.com/wsq2333/jcellar/pkg/cachegroup/auth"
	"github.com/wsq2333/jcellar/pkg/cachegroup/rpc"
)

type gatedHandler struct {
	data    []byte
	entered chan struct{}
	release chan struct{}
}

func (h *gatedHandler) HandlePOSIX(ctx context.Context, _ auth.Peer, r cg.Request) cg.Reply {
	if h.entered != nil {
		select {
		case h.entered <- struct{}{}:
		default:
		}
		select {
		case <-h.release:
		case <-ctx.Done():
			return cg.Reply{Status: cg.Canceled}
		}
	}
	return cg.Reply{Status: cg.Data, Bytes: h.data[r.Range.Offset : r.Range.Offset+r.Range.Length]}
}

func (h *gatedHandler) HandleKV(context.Context, auth.Peer, rpc.Op, []byte) (cg.Status, []byte) {
	return cg.Unsupported, nil
}

type connCountingHandler struct {
	data    []byte
	gate    chan struct{}
	entered atomic.Int32
}

func (h *connCountingHandler) HandlePOSIX(ctx context.Context, _ auth.Peer, r cg.Request) cg.Reply {
	if h.gate != nil && r.Key.SliceID == 1 {
		h.entered.Add(1)
		select {
		case <-h.gate:
		case <-ctx.Done():
		}
	}
	return cg.Reply{Status: cg.Data, Bytes: h.data[:r.Range.Length]}
}

func (h *connCountingHandler) HandleKV(context.Context, auth.Peer, rpc.Op, []byte) (cg.Status, []byte) {
	return cg.Unsupported, nil
}

type countingListener struct {
	net.Listener
	mu     sync.Mutex
	counts []int
}

func (l *countingListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	l.mu.Lock()
	idx := len(l.counts)
	l.counts = append(l.counts, 0)
	l.mu.Unlock()
	return &readCountConn{Conn: c, l: l, idx: idx}, nil
}

type readCountConn struct {
	net.Conn
	l   *countingListener
	idx int
}

func (c *readCountConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 {
		c.l.mu.Lock()
		c.l.counts[c.idx] += n
		c.l.mu.Unlock()
	}
	return n, err
}

func TestCallIntoCancelNoPostReturnWrite(t *testing.T) {
	const size = 512 << 10 // > MaxFramePayload so multiple frames arrive
	data := bytes.Repeat([]byte("M"), size)
	serverPol, clientPol := newTestPolicies(t)
	h := &gatedHandler{
		data:    data,
		entered: make(chan struct{}, 2000),
		release: make(chan struct{}),
	}
	srv, err := rpc.NewServer(serverPol, h, rpc.ServerConfig{MaxConns: 64, MaxInFlight: 512})
	if err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ctx, l) }()
	defer func() {
		close(h.release)
		cancel()
		<-done
	}()

	pool, err := rpc.NewMuxPool(clientPol, rpc.MuxPoolConfig{ConnsPerNode: 4, MaxStreamsPerConn: 256})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	member := cg.RoutingMember{NodeID: "node-A", Address: l.Addr().String(), Generation: 1}
	var wg sync.WaitGroup
	var completed atomic.Int32
	for i := range 1000 {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			dst := make([]byte, size)
			cctx, ccancel := context.WithTimeout(ctx, time.Duration(1+i%5)*time.Millisecond)
			defer ccancel()
			req := cg.Request{
				Major: cg.ProtocolMajor, Operation: cg.ReadCached, GroupID: "g",
				Key:      cg.BlockKey{VolumeUUID: [16]byte{1}, SliceID: uint64(i + 1), BlockLength: size},
				Range:    cg.BlockRange{Offset: 0, Length: size},
				Deadline: time.Now().Add(time.Second),
			}
			_ = pool.CallInto(cctx, member, req, dst)
			// Overwrite dst immediately upon return; -race catches any post-return readLoop write.
			clear(dst)
			dst[0] = byte(i)
			completed.Add(1)
		}(i)
	}
	wg.Wait()
	if completed.Load() != 1000 {
		t.Fatalf("expected 1000 completed, got %d", completed.Load())
	}
	if pending := pool.PendingCount(); pending != 0 {
		t.Fatalf("leaked pending streams: %d", pending)
	}
}

func TestMuxRoundRobinBalance(t *testing.T) {
	const conns = 8
	serverPol, clientPol := newTestPolicies(t)
	h := &connCountingHandler{
		data: bytes.Repeat([]byte("R"), 4096),
		gate: make(chan struct{}),
	}
	srv, err := rpc.NewServer(serverPol, h, rpc.ServerConfig{MaxConns: 64, MaxInFlight: 64})
	if err != nil {
		t.Fatal(err)
	}
	rawL, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	cl := &countingListener{Listener: rawL}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ctx, cl) }()
	defer func() {
		cancel()
		<-done
	}()

	// Default ConnsPerNode must be 8.
	pool, err := rpc.NewMuxPool(clientPol, rpc.MuxPoolConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	member := cg.RoutingMember{NodeID: "node-A", Address: rawL.Addr().String(), Generation: 1}
	// Launch warmup calls sequentially while holding previous ones in-flight so
	// lazy dial opens all 8 distinct connections deterministically.
	var wg sync.WaitGroup
	for i := range conns {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			req := cg.Request{
				Major: cg.ProtocolMajor, Operation: cg.ReadCached, GroupID: "g",
				Key:      cg.BlockKey{VolumeUUID: [16]byte{2}, SliceID: 1, BlockIndex: uint32(i), BlockLength: 4096},
				Range:    cg.BlockRange{Offset: 0, Length: 64},
				Deadline: time.Now().Add(5 * time.Second),
			}
			rep := pool.CallInto(ctx, member, req, make([]byte, 64))
			if rep.Status != cg.Data {
				t.Errorf("warmup call failed: %s", rep.Status)
			}
		}(i)
		deadline := time.Now().Add(5 * time.Second)
		for h.entered.Load() < int32(i+1) {
			if time.Now().After(deadline) {
				close(h.gate)
				wg.Wait()
				t.Fatalf("warmup call %d did not enter handler (got %d)", i, h.entered.Load())
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
	close(h.gate)
	wg.Wait()

	// Snapshot baseline bytes, then run 80 sequential calls (10 per conn under round-robin).
	cl.mu.Lock()
	base := append([]int(nil), cl.counts...)
	cl.mu.Unlock()
	for i := range 80 {
		req := cg.Request{
			Major: cg.ProtocolMajor, Operation: cg.ReadCached, GroupID: "g",
			Key:      cg.BlockKey{VolumeUUID: [16]byte{2}, SliceID: 2, BlockIndex: uint32(i), BlockLength: 4096},
			Range:    cg.BlockRange{Offset: 0, Length: 128},
			Deadline: time.Now().Add(5 * time.Second),
		}
		rep := pool.CallInto(ctx, member, req, make([]byte, 128))
		if rep.Status != cg.Data {
			t.Fatalf("seq call %d failed: %s", i, rep.Status)
		}
	}
	cl.mu.Lock()
	after := append([]int(nil), cl.counts...)
	cl.mu.Unlock()
	if len(after) != conns {
		t.Fatalf("expected %d conns, got %d", conns, len(after))
	}
	total := 0
	minDelta, maxDelta := int(^uint(0)>>1), 0
	for i := range conns {
		d := after[i] - base[i]
		total += d
		if d < minDelta {
			minDelta = d
		}
		if d > maxDelta {
			maxDelta = d
		}
	}
	if minDelta == 0 || maxDelta > minDelta*2 {
		t.Fatalf("uneven round-robin distribution across %d conns: min=%d max=%d total=%d base=%v after=%v",
			conns, minDelta, maxDelta, total, base, after)
	}
}
