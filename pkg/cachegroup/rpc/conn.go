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
	"container/list"
	"context"
	"net"
	"sync"
	"sync/atomic"
	"time"

	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
)

// Dedicated send-frame pools include the 32B header prefix so data frames are
// encrypted and written in one call without spilling 256 KiB payloads into the
// generic 1 MiB buffer class.
var (
	framePoolClasses = [...]int{
		HeaderSize + (64 << 10),
		HeaderSize + MaxFramePayload,
	}
	framePools [len(framePoolClasses)]sync.Pool
)

func init() {
	for i, size := range framePoolClasses {
		sz := size
		framePools[i].New = func() any {
			b := make([]byte, sz)
			return &b
		}
	}
}

func framePoolIndex(payloadLen int) int {
	total := HeaderSize + payloadLen
	for i, size := range framePoolClasses {
		if total <= size {
			return i
		}
	}
	return -1
}

func frameClassSize(payloadLen int) int {
	if payloadLen == 0 {
		return 0
	}
	idx := framePoolIndex(payloadLen)
	if idx < 0 {
		return -1
	}
	return framePoolClasses[idx]
}

type frameBuf struct {
	bytes    []byte
	poolIdx  int
	backing  *[]byte
	released atomic.Bool
}

func acquireFrameBuf(payloadLen int) *frameBuf {
	idx := framePoolIndex(payloadLen)
	bp := framePools[idx].Get().(*[]byte)
	return &frameBuf{bytes: (*bp)[:HeaderSize+payloadLen], poolIdx: idx, backing: bp}
}

func (b *frameBuf) Release() {
	if b == nil || !b.released.CompareAndSwap(false, true) {
		return
	}
	framePools[b.poolIdx].Put(b.backing)
	b.bytes = nil
	b.backing = nil
}

// deadlineGuard throttles SetReadDeadline / SetWriteDeadline syscalls on active
// streams while keeping the effective timeout within [0.75*timeout, timeout].
type deadlineGuard struct {
	last time.Time
}

func (g *deadlineGuard) refresh(timeout time.Duration, now time.Time, set func(time.Time) error) {
	if timeout <= 0 {
		return
	}
	if g.last.IsZero() || now.Sub(g.last) >= timeout/4 {
		_ = set(now.Add(timeout))
		g.last = now
	}
}

type outFrame struct {
	header FrameHeader
	frame  *frameBuf
	charge int
	elem   *list.Element // non-nil only while linked, under mu
	done   chan error
}

// The reservation covers copying, queueing and the actual socket write.
// Only the owner that unlinks the frame may release its buffer.
type priorityWriter struct {
	conn               net.Conn
	writeTimeout       time.Duration
	maxQueue, maxBytes int
	mu                 sync.Mutex
	queues             [3]list.List
	frames, bytes      int
	closed             bool
	notify             chan struct{}
	done               chan struct{}
}

func newPriorityWriter(conn net.Conn, timeout time.Duration, maxQueue, maxBytes int) *priorityWriter {
	if maxBytes <= 0 {
		maxBytes = 32 << 20
	}
	w := &priorityWriter{
		conn: conn, writeTimeout: timeout,
		maxQueue: maxQueue, maxBytes: maxBytes,
		notify: make(chan struct{}, 1), done: make(chan struct{}),
	}
	go w.loop()
	return w
}

func (w *priorityWriter) wake() {
	select {
	case w.notify <- struct{}{}:
	default:
	}
}

func (w *priorityWriter) enqueue(f *outFrame, payload []byte) error {
	limit := w.maxQueue
	if f.header.Flags&(FlagPing|FlagReset) == 0 {
		limit--
	}
	f.charge = frameClassSize(len(payload))
	if f.charge < 0 {
		return cg.Invalid
	}
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return net.ErrClosed
	}
	if w.frames >= limit || f.charge > w.maxBytes-w.bytes {
		w.mu.Unlock()
		return cg.Busy
	}
	w.frames++
	w.bytes += f.charge
	if len(payload) > 0 {
		w.mu.Unlock()
		f.frame = acquireFrameBuf(len(payload))
		copy(f.frame.bytes[HeaderSize:], payload)
		w.mu.Lock()
		if w.closed {
			w.mu.Unlock()
			w.complete(f, net.ErrClosed)
			return net.ErrClosed
		}
	}
	q := &w.queues[f.header.Op.priority(f.header.Flags)]
	f.elem = q.PushBack(f)
	w.mu.Unlock()
	w.wake()
	return nil
}

func (w *priorityWriter) unlinkLocked(f *outFrame) {
	w.queues[f.header.Op.priority(f.header.Flags)].Remove(f.elem)
	f.elem = nil
}

func (w *priorityWriter) popLocked() *outFrame {
	for i := len(w.queues) - 1; i >= 0; i-- {
		if e := w.queues[i].Front(); e != nil {
			f := e.Value.(*outFrame)
			w.unlinkLocked(f)
			return f
		}
	}
	return nil
}

func (w *priorityWriter) complete(f *outFrame, err error) {
	f.frame.Release()
	w.mu.Lock()
	w.frames--
	w.bytes -= f.charge
	w.mu.Unlock()
	if f.done != nil {
		f.done <- err
	}
}

func (w *priorityWriter) loop() {
	defer close(w.done)
	var hdr [HeaderSize]byte
	var dg deadlineGuard
	for {
		w.mu.Lock()
		if w.closed {
			w.mu.Unlock()
			return
		}
		f := w.popLocked()
		w.mu.Unlock()
		if f == nil {
			<-w.notify
			continue
		}
		dg.refresh(w.writeTimeout, time.Now(), w.conn.SetWriteDeadline)
		var err error
		if f.frame != nil {
			f.header.BodyLen = uint32(len(f.frame.bytes) - HeaderSize)
			f.header.Encode((*[HeaderSize]byte)(f.frame.bytes[:HeaderSize]))
			err = writeFull(w.conn, f.frame.bytes)
		} else {
			f.header.BodyLen = 0
			f.header.Encode(&hdr)
			err = writeFull(w.conn, hdr[:])
		}
		w.complete(f, err)
		if err != nil {
			w.fail(err)
			return
		}
	}
}

func (w *priorityWriter) sendFrame(ctx context.Context, h FrameHeader, payload []byte, waitForWrite bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	f := &outFrame{header: h, done: make(chan error, 1)}
	if err := w.enqueue(f, payload); err != nil {
		return err
	}
	select {
	case err := <-f.done:
		return err
	case <-ctx.Done():
		w.mu.Lock()
		queued := f.elem != nil
		if queued {
			w.unlinkLocked(f)
		}
		w.mu.Unlock()
		if queued {
			w.complete(f, ctx.Err())
		} else if waitForWrite {
			// Drain must cover a write already handed to the kernel.
			return <-f.done
		}
		return ctx.Err()
	}
}

func (w *priorityWriter) sendHeader(h FrameHeader) bool {
	return w.enqueue(&outFrame{header: h}, nil) == nil
}

// The bool reports whether any frame has completed, so an overload
// after the first chunk can be distinguished from admission failure.
func (w *priorityWriter) sendChunked(ctx context.Context, h FrameHeader, body []byte, waitForWrite bool) (bool, error) {
	for off := 0; ; off += MaxFramePayload {
		end := min(off+MaxFramePayload, len(body))
		ch := h
		if end < len(body) {
			ch.Flags &^= FlagEndStream
		}
		if err := w.sendFrame(ctx, ch, body[off:end], waitForWrite); err != nil {
			return off != 0, err
		}
		if end == len(body) {
			return true, nil
		}
	}
}

func (w *priorityWriter) fail(err error) {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return
	}
	w.closed = true
	for f := w.popLocked(); f != nil; f = w.popLocked() {
		w.mu.Unlock()
		w.complete(f, err)
		w.mu.Lock()
	}
	w.mu.Unlock()
	w.wake()
	_ = w.conn.Close()
}

func (w *priorityWriter) close() {
	w.fail(net.ErrClosed)
	<-w.done
}

func writeFull(c net.Conn, b []byte) error {
	for len(b) > 0 {
		n, err := c.Write(b)
		if err != nil {
			return err
		}
		b = b[n:]
	}
	return nil
}
