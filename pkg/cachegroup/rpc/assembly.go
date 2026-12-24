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
	"sync"
	"time"
)

type partialRequest struct {
	op       Op
	deadline int64
	expires  time.Time
	buf      []byte
}

type assembledRequest struct {
	ctx  context.Context
	body []byte
}

// assembly owns one connection's stream IDs. A rejected ID stays retired
// until End or Reset, so a late tail cannot start an independent request.
type assembly struct {
	server  *Server
	writer  *priorityWriter
	cancel  context.CancelFunc
	mu      sync.Mutex
	partial map[uint64]*partialRequest
	active  map[uint64]context.CancelFunc
	retired map[uint64]struct{}
	bytes   int
	timer   *time.Timer
	closed  bool
}

func newAssembly(s *Server, w *priorityWriter, cancel context.CancelFunc) *assembly {
	return &assembly{
		server: s, writer: w, cancel: cancel,
		partial: make(map[uint64]*partialRequest),
		active:  make(map[uint64]context.CancelFunc),
		retired: make(map[uint64]struct{}),
	}
}

func (a *assembly) reserve(n int) bool {
	if n > a.server.cfg.MaxPartialBytes-a.bytes {
		return false
	}
	total := &a.server.partialBytes
	for {
		used := total.Load()
		if int64(n) > a.server.cfg.MaxTotalPartialBytes-used {
			return false
		}
		if total.CompareAndSwap(used, used+int64(n)) {
			a.bytes += n
			return true
		}
	}
}

func (a *assembly) release(n int) {
	a.bytes -= n
	a.server.partialBytes.Add(-int64(n))
}

func (a *assembly) extend(p *partialRequest, payload []byte) bool {
	required := len(p.buf) + len(payload)
	if required > MaxMessageBytes {
		return false
	}
	if old := cap(p.buf); required > old {
		// Charge the peak while both arrays are live. Under pressure,
		// try exact growth before rejecting a request that would fit.
		size := min(MaxMessageBytes, max(required, old*2))
		if !a.reserve(size) {
			if size == required || !a.reserve(required) {
				return false
			}
			size = required
		}
		buf := make([]byte, len(p.buf), size)
		copy(buf, p.buf)
		p.buf = buf
		a.release(old)
	}
	p.buf = append(p.buf, payload...)
	return true
}

func (a *assembly) drop(id uint64) {
	if p := a.partial[id]; p != nil {
		a.release(cap(p.buf))
		delete(a.partial, id)
	}
}

func (a *assembly) reject(h FrameHeader, status uint16) bool {
	a.drop(h.StreamID)
	if h.Flags&FlagEndStream == 0 {
		if len(a.retired) >= a.server.cfg.MaxStreamsPerConn {
			return false
		}
		a.retired[h.StreamID] = struct{}{}
	}
	return a.writer.sendHeader(FrameHeader{Op: h.Op, StreamID: h.StreamID, Flags: FlagEndStream, Status: status})
}

func (a *assembly) schedule() {
	var next time.Time
	for _, p := range a.partial {
		if next.IsZero() || p.expires.Before(next) {
			next = p.expires
		}
	}
	if next.IsZero() {
		if a.timer != nil {
			a.timer.Stop()
		}
		return
	}
	if a.timer == nil {
		a.timer = time.AfterFunc(time.Until(next), a.expire)
	} else {
		a.timer.Reset(time.Until(next))
	}
}

func (a *assembly) expire() {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return
	}
	now := time.Now()
	for id, p := range a.partial {
		if !now.Before(p.expires) && !a.reject(FrameHeader{Op: p.op, StreamID: id}, WireDeadline) {
			a.cancel()
			return
		}
	}
	a.schedule()
}

// accept returns (nil,true) for a partial or rejected message, and
// (nil,false) when the connection can no longer be safely reused.
func (a *assembly) accept(ctx context.Context, h FrameHeader, payload []byte) (*assembledRequest, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	id := h.StreamID
	end := h.Flags&FlagEndStream != 0
	if _, ok := a.retired[id]; ok {
		if end {
			delete(a.retired, id)
		}
		return nil, true
	}
	if a.closed || a.active[id] != nil {
		return nil, false
	}
	now := time.Now()
	p := a.partial[id]
	if p == nil {
		if !IsKnownRequestOp(h.Op) {
			return nil, end && a.reject(h, WireUnsupported)
		}
		if len(a.active)+len(a.partial) >= a.server.cfg.MaxStreamsPerConn {
			a.server.busyStreams.Add(1)
			return nil, a.reject(h, WireBusy)
		}
		p = &partialRequest{op: h.Op, deadline: h.DeadlineUnixMs}
		a.partial[id] = p
	} else {
		if p.op != h.Op || p.deadline != h.DeadlineUnixMs {
			return nil, false
		}
		if !now.Before(p.expires) {
			return nil, a.reject(h, WireDeadline)
		}
	}
	p.expires = now.Add(a.server.cfg.StreamIdleTimeout)
	if p.deadline > 0 {
		deadline := time.UnixMilli(p.deadline)
		if !now.Before(deadline) {
			return nil, a.reject(h, WireDeadline)
		}
		if deadline.Before(p.expires) {
			p.expires = deadline
		}
	}
	if !a.extend(p, payload) {
		a.server.busyAssembly.Add(1)
		return nil, a.reject(h, WireBusy)
	}
	if !end {
		a.schedule()
		return nil, true
	}
	select {
	case a.server.inFlight <- struct{}{}:
	default:
		a.server.busyInFlight.Add(1)
		return nil, a.reject(h, WireBusy)
	}
	// Transfer the body to an admitted handler. The old timer may wake
	// early after a removal, but never later than the earliest deadline.
	a.drop(id)
	var cancel context.CancelFunc
	if p.deadline > 0 {
		ctx, cancel = context.WithDeadline(ctx, time.UnixMilli(p.deadline))
	} else {
		ctx, cancel = context.WithCancel(ctx)
	}
	a.active[id] = cancel
	return &assembledRequest{ctx, p.buf}, true
}

func (a *assembly) reset(id uint64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.drop(id)
	delete(a.retired, id)
	if cancel := a.active[id]; cancel != nil {
		cancel()
	}
}

func (a *assembly) finish(id uint64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.active[id]()
	delete(a.active, id)
	<-a.server.inFlight
}

func (a *assembly) close() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.closed = true
	if a.timer != nil {
		a.timer.Stop()
	}
	for id := range a.partial {
		a.drop(id)
	}
	for _, cancel := range a.active {
		cancel()
	}
}
