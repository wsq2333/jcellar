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

package rpc

import (
	"context"
	"io"
	"net"
	"runtime"
	"testing"
	"time"

	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
	"github.com/wsq2333/jcellar/pkg/cachegroup/auth"
)

func TestWriterCancellationBudget(t *testing.T) {
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	peer, err := net.Dial("tcp4", l.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	conn, err := l.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := peer.(*net.TCPConn).SetReadBuffer(4096); err != nil {
		t.Fatal(err)
	}
	if err := conn.(*net.TCPConn).SetWriteBuffer(4096); err != nil {
		t.Fatal(err)
	}
	w := newPriorityWriter(conn, 15*time.Second, 4, frameClassSize(MaxFramePayload)+frameClassSize(1))
	defer w.close()
	h := FrameHeader{Op: OpKVPut, StreamID: 1, Flags: FlagEndStream}
	if err := w.enqueue(&outFrame{header: h}, make([]byte, MaxFramePayload)); err != nil {
		t.Fatal(err)
	}
	// Consume only the header. Leave the bulk write blocked in the kernel.
	_ = peer.SetReadDeadline(time.Now().Add(2 * time.Second))
	var b [HeaderSize]byte
	if _, err := io.ReadFull(peer, b[:]); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for i := range 1000 {
		h.StreamID = uint64(2 + i)
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func(h FrameHeader) { done <- w.sendFrame(ctx, h, []byte{1}, false) }(h)
		for {
			w.mu.Lock()
			queued := w.queues[0].Len()
			frames, used := w.frames, w.bytes
			w.mu.Unlock()
			if queued == 1 {
				if frames != 2 || used != w.maxBytes {
					cancel()
					t.Fatal("incorrect pooled reservation", frames, used)
				}
				break
			}
			if time.Now().After(deadline) {
				cancel()
				t.Fatal("writer not blocked")
			}
			runtime.Gosched()
		}
		if err := w.enqueue(&outFrame{header: h}, []byte{2}); err != cg.Busy {
			cancel()
			t.Fatal("byte admission", err)
		}
		cancel()
		if err := <-done; err != context.Canceled {
			t.Fatal(err)
		}
		w.mu.Lock()
		frames, used := w.frames, w.bytes
		w.mu.Unlock()
		if frames != 1 || used != frameClassSize(MaxFramePayload) {
			t.Fatal("leaked queued frame", frames, used)
		}
	}
	if !w.sendHeader(h) || !w.sendHeader(h) || w.sendHeader(h) {
		t.Fatal("data frame limit")
	}
	h.Flags |= FlagReset
	if !w.sendHeader(h) || w.sendHeader(h) {
		t.Fatal("control frame limit")
	}
	w.close()
	if w.frames != 0 || w.bytes != 0 {
		t.Fatal("write reservation leak", w.frames, w.bytes)
	}
}

func TestPartialAggregateBudget(t *testing.T) {
	cfg := ServerConfig{MaxTotalPartialBytes: 10, MaxPartialBytes: 10}.withDefaults()
	s := &Server{cfg: cfg, inFlight: make(chan struct{}, 1)}
	a, b := net.Pipe()
	defer b.Close()
	w := newPriorityWriter(a, time.Second, 8, 0)
	defer w.close()
	x, y := newAssembly(s, w, func() {}), newAssembly(s, w, func() {})
	defer x.close()
	defer y.close()
	part := func(a *assembly, id uint64, n int) {
		t.Helper()
		req, ok := a.accept(t.Context(), FrameHeader{StreamID: id, Op: OpKVPut}, make([]byte, n))
		if !ok || req != nil {
			t.Fatal("unexpected dispatch")
		}
	}
	part(x, 1, 6)
	part(y, 2, 4)
	if n := s.partialBytes.Load(); n != 10 {
		t.Fatal(n)
	}
	part(y, 3, 1)
	if n := s.partialBytes.Load(); n != 10 {
		t.Fatal(n)
	}
	x.reset(1)
	// Growing from 4 to 7 requires at least 11 live bytes.
	part(y, 2, 3)
	if n := s.partialBytes.Load(); n != 0 {
		t.Fatal("growth exceeded budget", n)
	}
	_ = b.SetReadDeadline(time.Now().Add(time.Second))
	for _, id := range []uint64{3, 2} {
		var raw [HeaderSize]byte
		if _, err := io.ReadFull(b, raw[:]); err != nil {
			t.Fatal(err)
		}
		if h, st := DecodeHeader(&raw); st != cg.OK || h.StreamID != id || h.Status != WireBusy {
			t.Fatal(h, st)
		}
		req, ok := y.accept(t.Context(), FrameHeader{Op: OpKVPut, StreamID: id, Flags: FlagEndStream}, nil)
		if !ok || req != nil {
			t.Fatal("accepted rejected tail")
		}
	}
	part(x, 4, 10)
	x.close()
	if n := s.partialBytes.Load(); n != 0 {
		t.Fatal(n)
	}
}

type trackedHandler struct{ released chan struct{} }

func (h trackedHandler) BeginResponse() func() { return func() { close(h.released) } }
func (trackedHandler) HandlePOSIX(context.Context, auth.Peer, cg.Request) cg.Reply {
	return cg.Reply{Status: cg.Data, Bytes: []byte("data")}
}

func (trackedHandler) HandleKV(context.Context, auth.Peer, Op, []byte) (cg.Status, []byte) {
	return cg.Unsupported, nil
}

func TestResponseLifetimeDuringBlockedWrite(t *testing.T) {
	a, b := net.Pipe()
	defer b.Close()
	w := newPriorityWriter(a, 3*time.Second, 4, 0)
	defer w.close()
	h := trackedHandler{make(chan struct{})}
	s := Server{handler: h}
	body, st := EncodePOSIXRequest(cg.Request{Operation: cg.ReadCached, GroupID: "g", Key: cg.BlockKey{BlockLength: 4}, Range: cg.BlockRange{Length: 4}})
	if st != cg.OK {
		t.Fatal(st)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go s.dispatch(ctx, w, auth.Peer{}, 1, OpReadCached, time.Now().Add(time.Second).UnixMilli(), body)
	_ = b.SetReadDeadline(time.Now().Add(2 * time.Second))
	var header [HeaderSize]byte
	if _, err := io.ReadFull(b, header[:]); err != nil {
		t.Fatal(err)
	}
	cancel()
	select {
	case <-h.released:
		t.Fatal("released before payload write")
	case <-time.After(20 * time.Millisecond):
	}
	data := make([]byte, 4)
	if _, err := io.ReadFull(b, data); err != nil || string(data) != "data" {
		t.Fatal(data, err)
	}
	select {
	case <-h.released:
	case <-time.After(time.Second):
		t.Fatal("reference leak")
	}
}
