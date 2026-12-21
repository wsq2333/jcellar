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
	"net"
	"sync"
	"time"
)

type outFrame struct {
	header   FrameHeader
	payload  []byte
	owned    *BufRef    // optional pooled copy so caller buffers stay safe after ctx.Done() (I13)
	canceled bool       // protected by priorityWriter.mu; skipped if canceled before write
	done     chan error // optional; closed after conn.Write finishes
}

// priorityWriter drains 3 FIFO queues (2=control/exists, 1=reads, 0=writes)
// over a single net.Conn so small probes are never starved by bulk transfers.
type priorityWriter struct {
	conn         net.Conn
	writeTimeout time.Duration
	maxQueue     int

	mu     sync.Mutex
	queues [3][]*outFrame
	heads  [3]int
	queued int
	closed bool
	err    error
	notify chan struct{}
	done   chan struct{}
}

func newPriorityWriter(conn net.Conn, writeTimeout time.Duration, maxQueue int) *priorityWriter {
	if writeTimeout <= 0 {
		writeTimeout = 30 * time.Second
	}
	if maxQueue <= 0 {
		maxQueue = 1024
	}
	w := &priorityWriter{
		conn:         conn,
		writeTimeout: writeTimeout,
		maxQueue:     maxQueue,
		notify:       make(chan struct{}, 1),
		done:         make(chan struct{}),
	}
	go w.loop()
	return w
}

func (w *priorityWriter) enqueue(f *outFrame, wait bool) bool {
	prio := f.header.Op.priority(f.header.Flags)
	w.mu.Lock()
	if w.closed || (!wait && w.queued >= w.maxQueue) {
		w.mu.Unlock()
		return false
	}
	w.queues[prio] = append(w.queues[prio], f)
	w.queued++
	w.mu.Unlock()
	select {
	case w.notify <- struct{}{}:
	default:
	}
	return true
}

func (w *priorityWriter) pop() (*outFrame, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for prio := 2; prio >= 0; prio-- {
		q := w.queues[prio]
		h := w.heads[prio]
		for h < len(q) {
			f := q[h]
			q[h] = nil
			h++
			w.queued--
			if f.canceled {
				if f.owned != nil {
					f.owned.Release()
				}
				continue
			}
			// Compact queue head periodically to prevent unbounded backing-array retention.
			if h == len(q) {
				w.queues[prio] = q[:0]
				w.heads[prio] = 0
			} else if h >= 64 && h*2 >= len(q) {
				n := copy(q, q[h:])
				for i := n; i < len(q); i++ {
					q[i] = nil
				}
				w.queues[prio] = q[:n]
				w.heads[prio] = 0
			} else {
				w.heads[prio] = h
			}
			return f, true
		}
		if h == len(q) && len(q) > 0 {
			w.queues[prio] = q[:0]
			w.heads[prio] = 0
		}
	}
	return nil, false
}

func (w *priorityWriter) loop() {
	defer close(w.done)
	var hdr [HeaderSize]byte
	for {
		f, ok := w.pop()
		if !ok {
			w.mu.Lock()
			closed := w.closed
			w.mu.Unlock()
			if closed {
				return
			}
			<-w.notify
			continue
		}
		f.header.BodyLen = uint32(len(f.payload))
		f.header.Encode(&hdr)
		if w.writeTimeout > 0 {
			_ = w.conn.SetWriteDeadline(time.Now().Add(w.writeTimeout))
		}
		err := writeFull(w.conn, hdr[:])
		if err == nil && len(f.payload) > 0 {
			err = writeFull(w.conn, f.payload)
		}
		if f.owned != nil {
			f.owned.Release()
		}
		if f.done != nil {
			f.done <- err
			close(f.done)
		}
		if err != nil {
			w.fail(err)
			return
		}
	}
}

func (w *priorityWriter) sendFrame(ctx context.Context, h FrameHeader, payload []byte) error {
	var owned *BufRef
	wirePayload := payload
	if len(payload) > 0 {
		// Copy into a pooled buffer owned by the writer so callers may safely
		// reuse/overwrite payload immediately after ctx.Done() (strict I13).
		owned = AcquireBuf(len(payload))
		copy(owned.Bytes, payload)
		wirePayload = owned.Bytes
	}
	done := make(chan error, 1)
	f := &outFrame{header: h, payload: wirePayload, owned: owned, done: done}
	if !w.enqueue(f, true) {
		if owned != nil {
			owned.Release()
		}
		return net.ErrClosed
	}
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		// Prevent queued-but-unsent chunks from overtaking FlagReset.
		w.mu.Lock()
		f.canceled = true
		w.mu.Unlock()
		return ctx.Err()
	case <-w.done:
		return w.lastErr()
	}
}

func (w *priorityWriter) sendBestEffort(h FrameHeader, payload []byte) {
	w.enqueue(&outFrame{header: h, payload: payload}, false)
}

func (w *priorityWriter) sendChunked(ctx context.Context, h FrameHeader, body []byte) error {
	if len(body) == 0 {
		h.Flags |= FlagEndStream
		h.BodyLen = 0
		return w.sendFrame(ctx, h, nil)
	}
	// Chunk payloads to MaxFramePayload so large blocks interleave cleanly with small streams.
	for off := 0; off < len(body); off += MaxFramePayload {
		end := off + MaxFramePayload
		chunkFlags := h.Flags &^ FlagEndStream
		if end >= len(body) {
			end = len(body)
			chunkFlags |= h.Flags & FlagEndStream
		}
		ch := h
		ch.Flags = chunkFlags
		if err := w.sendFrame(ctx, ch, body[off:end]); err != nil {
			return err
		}
	}
	return nil
}

func (w *priorityWriter) fail(err error) {
	w.mu.Lock()
	if !w.closed {
		w.closed = true
		w.err = err
		for prio := range w.queues {
			for i := w.heads[prio]; i < len(w.queues[prio]); i++ {
				f := w.queues[prio][i]
				if f == nil {
					continue
				}
				if f.owned != nil {
					f.owned.Release()
				}
				if f.done != nil {
					f.done <- err
					close(f.done)
				}
			}
			w.queues[prio] = nil
			w.heads[prio] = 0
		}
		w.queued = 0
	}
	w.mu.Unlock()
	_ = w.conn.Close()
	select {
	case w.notify <- struct{}{}:
	default:
	}
}

func (w *priorityWriter) close() {
	w.fail(net.ErrClosed)
	<-w.done
}

func (w *priorityWriter) lastErr() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.err != nil {
		return w.err
	}
	return net.ErrClosed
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
