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
	"bytes"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
	"github.com/wsq2333/jcellar/pkg/cachegroup/auth"
)

type writeCountingConn struct {
	net.Conn
	mu     sync.Mutex
	writes [][]byte
	dlCnt  atomic.Int32
}

func (c *writeCountingConn) Write(p []byte) (int, error) {
	cp := make([]byte, len(p))
	copy(cp, p)
	c.mu.Lock()
	c.writes = append(c.writes, cp)
	c.mu.Unlock()
	return c.Conn.Write(p)
}

func (c *writeCountingConn) SetWriteDeadline(t time.Time) error {
	c.dlCnt.Add(1)
	return c.Conn.SetWriteDeadline(t)
}

func TestPriorityWriterSingleWriteCoalesced(t *testing.T) {
	a, b := net.Pipe()
	defer b.Close()
	wc := &writeCountingConn{Conn: a}
	w := newPriorityWriter(wc, 10*time.Second, 16, 0)
	defer w.close()

	payload := bytes.Repeat([]byte("Z"), 4096)
	doneRead := make(chan []byte, 1)
	go func() {
		out := make([]byte, HeaderSize+len(payload)+HeaderSize)
		if _, err := io.ReadFull(b, out); err != nil {
			doneRead <- nil
			return
		}
		doneRead <- out
	}()

	h := FrameHeader{Op: OpReadCached, Flags: FlagEndStream, Status: WireData, StreamID: 7}
	if _, err := w.sendChunked(t.Context(), h, payload, true); err != nil {
		t.Fatal(err)
	}
	if err := w.sendFrame(t.Context(), FrameHeader{Op: OpControl, Flags: FlagPing | FlagEndStream}, nil, true); err != nil {
		t.Fatal(err)
	}
	raw := <-doneRead
	if raw == nil {
		t.Fatal("pipe read failed")
	}

	wc.mu.Lock()
	writes := wc.writes
	wc.mu.Unlock()
	if len(writes) != 2 {
		t.Fatalf("expected 2 single writes (coalesced data + header), got %d", len(writes))
	}
	if len(writes[0]) != HeaderSize+len(payload) {
		t.Fatalf("data write length=%d, want %d", len(writes[0]), HeaderSize+len(payload))
	}
	gotHdr, st := DecodeHeader((*[HeaderSize]byte)(raw[:HeaderSize]))
	if st != cg.OK || gotHdr.StreamID != 7 || int(gotHdr.BodyLen) != len(payload) {
		t.Fatalf("bad decoded header: st=%s hdr=%+v", st, gotHdr)
	}
	if !bytes.Equal(raw[HeaderSize:HeaderSize+len(payload)], payload) {
		t.Fatal("payload mismatch")
	}
	if len(writes[1]) != HeaderSize {
		t.Fatalf("header-only write length=%d, want %d", len(writes[1]), HeaderSize)
	}
	if got := wc.dlCnt.Load(); got != 2 {
		t.Fatalf("expected per-frame SetWriteDeadline (2 calls), got %d", got)
	}
}

func TestCallIntoCancelMidStreamTrailingFrame(t *testing.T) {
	a, b := net.Pipe()
	defer b.Close()
	pool, err := NewMuxPool(new(auth.Policy), MuxPoolConfig{})
	if err != nil {
		t.Fatal(err)
	}
	mc := newMuxConn(pool, connKey{nodeID: "n1"}, a, auth.Peer{})
	defer func() {
		mc.fail(cg.Canceled)
		<-mc.done
	}()

	const totalSize = 2 * MaxFramePayload
	dst := make([]byte, totalSize)
	ps := &pendingStream{
		op:       OpReadCached,
		dst:      dst,
		expected: totalSize,
		done:     make(chan struct{}),
	}
	if st := mc.register(3, ps); st != cg.OK {
		t.Fatalf("register stream 3: %s", st)
	}

	writeFrame := func(h FrameHeader, payload []byte) {
		t.Helper()
		h.BodyLen = uint32(len(payload))
		var hdr [HeaderSize]byte
		h.Encode(&hdr)
		if _, err := b.Write(hdr[:]); err != nil {
			t.Fatal(err)
		}
		if len(payload) > 0 {
			if _, err := b.Write(payload); err != nil {
				t.Fatal(err)
			}
		}
	}

	// 1. Server delivers the first 256 KiB Data frame (without EndStream).
	firstFrame := bytes.Repeat([]byte{0x11}, MaxFramePayload)
	writeFrame(FrameHeader{Op: OpReadCached, Status: WireData, StreamID: 3}, firstFrame)

	// 2. Wait deterministically until client readLoop has copied frame 1 into dst.
	deadline := time.Now().Add(2 * time.Second)
	for {
		mc.mu.Lock()
		pos := ps.pos
		mc.mu.Unlock()
		if pos == MaxFramePayload {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("client readLoop did not consume frame 1 (pos=%d)", pos)
		}
		time.Sleep(time.Millisecond)
	}

	// 3. Cancel stream 3 and wait for the terminal done barrier.
	resetSeen := make(chan FrameHeader, 1)
	go func() {
		var hdr [HeaderSize]byte
		if _, err := io.ReadFull(b, hdr[:]); err != nil {
			return
		}
		if h, st := DecodeHeader(&hdr); st == cg.OK {
			resetSeen <- h
		}
	}()
	mc.abort(3, cg.Canceled, true)
	<-ps.done
	select {
	case h := <-resetSeen:
		if h.StreamID != 3 || h.Flags != FlagReset|FlagEndStream {
			t.Fatalf("unexpected reset header: %+v", h)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("reset frame not observed on server")
	}

	// 4. Caller immediately reuses dst with sentinel bytes.
	sentinel := bytes.Repeat([]byte{0xAA}, totalSize)
	copy(dst, sentinel)

	// 5. Register a fence stream 5, then send trailing frame 2 for canceled stream 3
	// followed immediately by the complete response for stream 5 so <-ps5.done
	// proves readLoop has finished processing the late trailing frame.
	ps5 := &pendingStream{
		op:       OpReadCached,
		dst:      make([]byte, 4),
		expected: 4,
		done:     make(chan struct{}),
	}
	if st := mc.register(5, ps5); st != cg.OK {
		t.Fatalf("register stream 5: %s", st)
	}
	trailingFrame := bytes.Repeat([]byte{0x22}, MaxFramePayload)
	writeFrame(FrameHeader{Op: OpReadCached, Flags: FlagEndStream, Status: WireData, StreamID: 3}, trailingFrame)
	writeFrame(FrameHeader{Op: OpReadCached, Flags: FlagEndStream, Status: WireData, StreamID: 5}, []byte("done"))

	select {
	case <-ps5.done:
	case <-time.After(2 * time.Second):
		t.Fatal("fence stream 5 did not complete")
	}
	if ps5.status != cg.Data || string(ps5.dst) != "done" {
		t.Fatalf("fence stream 5 bad reply: status=%s dst=%q", ps5.status, ps5.dst)
	}

	// 6. Verify dst was never mutated after abort returned and no streams leaked.
	if !bytes.Equal(dst, sentinel) {
		t.Fatal("late trailing frame mutated caller dst after cancellation")
	}
	if got := mc.inFlight.Load(); got != 0 {
		t.Fatalf("expected 0 in-flight streams, got %d", got)
	}
}
