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
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
	"github.com/wsq2333/jcellar/pkg/cachegroup/auth"
	"github.com/wsq2333/jcellar/pkg/cachegroup/rpc"
)

type slowThenOKHandler struct {
	data  []byte
	sleep time.Duration
}

func (h *slowThenOKHandler) HandlePOSIX(ctx context.Context, _ auth.Peer, r cg.Request) cg.Reply {
	if r.Operation == cg.ReadThrough {
		t := time.NewTimer(h.sleep)
		defer t.Stop()
		select {
		case <-t.C:
		case <-ctx.Done():
			return cg.Reply{Status: cg.Canceled}
		}
	}
	return cg.Reply{Status: cg.Data, Bytes: h.data[:r.Range.Length]}
}

func (h *slowThenOKHandler) HandleKV(context.Context, auth.Peer, rpc.Op, []byte) (cg.Status, []byte) {
	return cg.Unsupported, nil
}

func TestServerSlowHandlerNotCutShortByIdleTimeout(t *testing.T) {
	serverPol, clientPol := newTestPolicies(t)
	// Simulate IdleTimeout == WorkTimeout (default runtime config): a ReadThrough
	// arriving shortly after a previous frame must still get the full IdleTimeout.
	const idleTimeout = 300 * time.Millisecond
	srv, err := rpc.NewServer(serverPol, &slowThenOKHandler{
		data:  bytes.Repeat([]byte("S"), 4096),
		sleep: 260 * time.Millisecond,
	}, rpc.ServerConfig{MaxConns: 16, MaxInFlight: 16, IdleTimeout: idleTimeout})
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
		cancel()
		<-done
	}()

	pool, err := rpc.NewMuxPool(clientPol, rpc.MuxPoolConfig{ConnsPerNode: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	member := cg.RoutingMember{NodeID: "node-A", Address: l.Addr().String(), Generation: 1}
	warmup := cg.Request{
		Major: cg.ProtocolMajor, Operation: cg.ReadCached, GroupID: "g",
		Key:      cg.BlockKey{VolumeUUID: [16]byte{5}, SliceID: 1, BlockLength: 4096},
		Range:    cg.BlockRange{Offset: 0, Length: 64},
		Deadline: time.Now().Add(2 * time.Second),
	}
	if rep := pool.CallInto(ctx, member, warmup, make([]byte, 64)); rep.Status != cg.Data {
		t.Fatalf("warmup failed: %s", rep.Status)
	}
	// Wait ~0.20*IdleTimeout (inside the removed timeout/4 window).
	time.Sleep(60 * time.Millisecond)

	slowReq := warmup
	slowReq.Operation = cg.ReadThrough
	slowReq.Deadline = time.Now().Add(2 * time.Second)
	rep := pool.CallInto(ctx, member, slowReq, make([]byte, 64))
	if rep.Status != cg.Data || len(rep.Bytes) != 64 {
		t.Fatalf("slow ReadThrough prematurely interrupted: status=%s len=%d", rep.Status, len(rep.Bytes))
	}
}

func TestMaxWriteBytesValidation(t *testing.T) {
	serverPol, clientPol := newTestPolicies(t)
	h := &slowThenOKHandler{data: make([]byte, 64)}
	tooSmall := rpc.MaxFramePayload // missing HeaderSize (32B)
	exactMin := rpc.HeaderSize + rpc.MaxFramePayload

	if _, err := rpc.NewServer(serverPol, h, rpc.ServerConfig{MaxWriteBytes: tooSmall}); !errors.Is(err, cg.Invalid) {
		t.Fatalf("NewServer with MaxWriteBytes=%d: got %v, want Invalid", tooSmall, err)
	}
	if _, err := rpc.NewMuxPool(clientPol, rpc.MuxPoolConfig{MaxWriteBytes: tooSmall}); !errors.Is(err, cg.Invalid) {
		t.Fatalf("NewMuxPool with MaxWriteBytes=%d: got %v, want Invalid", tooSmall, err)
	}
	if _, err := rpc.NewServer(serverPol, h, rpc.ServerConfig{MaxWriteBytes: exactMin}); err != nil {
		t.Fatalf("NewServer with MaxWriteBytes=%d failed: %v", exactMin, err)
	}
	p, err := rpc.NewMuxPool(clientPol, rpc.MuxPoolConfig{MaxWriteBytes: exactMin})
	if err != nil {
		t.Fatalf("NewMuxPool with MaxWriteBytes=%d failed: %v", exactMin, err)
	}
	p.Close()
}

type connCountingHandler struct {
	data    []byte
	gates   []chan struct{}
	entered []atomic.Bool
}

func (h *connCountingHandler) HandlePOSIX(ctx context.Context, _ auth.Peer, r cg.Request) cg.Reply {
	if r.Key.SliceID == 1 {
		idx := int(r.Key.BlockIndex)
		h.entered[idx].Store(true)
		select {
		case <-h.gates[idx]:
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

func openEightConns(t *testing.T, ctx context.Context, pool *rpc.MuxPool, member cg.RoutingMember, h *connCountingHandler, wg *sync.WaitGroup) {
	t.Helper()
	const conns = 8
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
				t.Errorf("warmup call %d failed: %s", i, rep.Status)
			}
		}(i)
		deadline := time.Now().Add(5 * time.Second)
		for !h.entered[i].Load() {
			if time.Now().After(deadline) {
				for _, g := range h.gates {
					close(g)
				}
				wg.Wait()
				t.Fatalf("warmup call %d did not enter handler", i)
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
}

func TestMuxRoundRobinBalance(t *testing.T) {
	const conns = 8
	serverPol, clientPol := newTestPolicies(t)
	gates := make([]chan struct{}, conns)
	for i := range gates {
		gates[i] = make(chan struct{})
	}
	h := &connCountingHandler{
		data:    bytes.Repeat([]byte("R"), 4096),
		gates:   gates,
		entered: make([]atomic.Bool, conns),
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
	var wg sync.WaitGroup
	openEightConns(t, ctx, pool, member, h, &wg)
	for _, g := range gates {
		close(g)
	}
	wg.Wait()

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
	minDelta, maxDelta := int(^uint(0)>>1), 0
	for i := range conns {
		d := after[i] - base[i]
		if d < minDelta {
			minDelta = d
		}
		if d > maxDelta {
			maxDelta = d
		}
	}
	if minDelta == 0 || maxDelta > minDelta*2 {
		t.Fatalf("uneven round-robin across %d conns: min=%d max=%d base=%v after=%v",
			conns, minDelta, maxDelta, base, after)
	}
}

func TestMuxRoundRobinPartialBusy(t *testing.T) {
	const conns = 8
	serverPol, clientPol := newTestPolicies(t)
	gates := make([]chan struct{}, conns)
	for i := range gates {
		gates[i] = make(chan struct{})
	}
	h := &connCountingHandler{
		data:    bytes.Repeat([]byte("P"), 4096),
		gates:   gates,
		entered: make([]atomic.Bool, conns),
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

	pool, err := rpc.NewMuxPool(clientPol, rpc.MuxPoolConfig{ConnsPerNode: conns})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	member := cg.RoutingMember{NodeID: "node-A", Address: rawL.Addr().String(), Generation: 1}
	var wg sync.WaitGroup
	openEightConns(t, ctx, pool, member, h, &wg)

	// Keep connections 0..5 busy and release only 6 and 7.
	close(gates[6])
	close(gates[7])
	// Wait briefly until the two released warmup calls finish on the client.
	time.Sleep(50 * time.Millisecond)

	cl.mu.Lock()
	base := append([]int(nil), cl.counts...)
	cl.mu.Unlock()

	for i := range 80 {
		req := cg.Request{
			Major: cg.ProtocolMajor, Operation: cg.ReadCached, GroupID: "g",
			Key:      cg.BlockKey{VolumeUUID: [16]byte{3}, SliceID: 2, BlockIndex: uint32(i), BlockLength: 4096},
			Range:    cg.BlockRange{Offset: 0, Length: 128},
			Deadline: time.Now().Add(5 * time.Second),
		}
		rep := pool.CallInto(ctx, member, req, make([]byte, 128))
		if rep.Status != cg.Data {
			t.Fatalf("partial-busy call %d failed: %s", i, rep.Status)
		}
	}

	cl.mu.Lock()
	after := append([]int(nil), cl.counts...)
	cl.mu.Unlock()
	for i := range 6 {
		close(gates[i])
	}
	wg.Wait()

	deltas := make([]int, conns)
	active := 0
	minActive, maxActive := int(^uint(0)>>1), 0
	for i := range conns {
		d := after[i] - base[i]
		deltas[i] = d
		if d > 0 {
			active++
			if d < minActive {
				minActive = d
			}
			if d > maxActive {
				maxActive = d
			}
		}
	}
	// Under start+1 bias, conn 6 took ~70/80 and conn 7 took ~10/80 (ratio 7x).
	// Advancing cursor to bestIdx+1 splits the 80 calls ~40/40 (ratio ~1x).
	if active != 2 || maxActive > minActive*3/2 {
		t.Fatalf("expected 2 idle conns balanced ~40/40, got active=%d deltas=%v", active, deltas)
	}
}
