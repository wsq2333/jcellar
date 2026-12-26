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
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
)

func TestDeadlineGuard(t *testing.T) {
	var dg deadlineGuard
	var calls int
	var last time.Time
	set := func(ts time.Time) error {
		calls++
		last = ts
		return nil
	}

	base := time.Unix(1000, 0)
	// timeout <= 0 is a no-op.
	dg.refresh(0, base, set)
	if calls != 0 {
		t.Fatalf("expected 0 calls for zero timeout, got %d", calls)
	}

	timeout := 4 * time.Second
	dg.refresh(timeout, base, set)
	if calls != 1 || !last.Equal(base.Add(timeout)) {
		t.Fatalf("initial call failed: calls=%d last=%v", calls, last)
	}
	// Within timeout/4: throttled (effective deadline stays > 0.75*timeout).
	dg.refresh(timeout, base.Add(999*time.Millisecond), set)
	if calls != 1 {
		t.Fatalf("expected throttled call, got %d", calls)
	}
	// At timeout/4: refreshed to now+timeout.
	t1 := base.Add(time.Second)
	dg.refresh(timeout, t1, set)
	if calls != 2 || !last.Equal(t1.Add(timeout)) {
		t.Fatalf("expected refresh at timeout/4: calls=%d last=%v", calls, last)
	}
	// After a long idle gap (>= timeout/4): refreshed to full timeout.
	t2 := t1.Add(3 * time.Second)
	dg.refresh(timeout, t2, set)
	if calls != 3 || !last.Equal(t2.Add(timeout)) {
		t.Fatalf("expected refresh after long idle: calls=%d last=%v", calls, last)
	}
}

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
		got := 0
		for got < len(out) {
			n, err := b.Read(out[got:])
			if err != nil {
				doneRead <- nil
				return
			}
			got += n
		}
		doneRead <- out
	}()

	h := FrameHeader{Op: OpReadCached, Flags: FlagEndStream, Status: WireData, StreamID: 7}
	if _, err := w.sendChunked(t.Context(), h, payload, true); err != nil {
		t.Fatal(err)
	}
	// Second immediate header-only frame stays inside timeout/4 -> no extra SetWriteDeadline.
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
	if got := wc.dlCnt.Load(); got != 1 {
		t.Fatalf("expected SetWriteDeadline called once inside timeout/4, got %d", got)
	}
}
