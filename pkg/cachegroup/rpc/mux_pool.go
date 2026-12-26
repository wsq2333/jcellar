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
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
	"github.com/wsq2333/jcellar/pkg/cachegroup/auth"
)

// MuxPoolConfig tunes per-node multiplexed mTLS connections.
type MuxPoolConfig struct {
	MaxWriteBytes     int           // Per connection, including socket writes (default 32 MiB)
	ConnsPerNode      int           // Persistent mTLS connections per (NodeID, Gen, Addr) (default 8)
	MaxStreamsPerConn int           // Concurrent streams per connection (default 256)
	DialTimeout       time.Duration // TCP + mTLS dial timeout (default 10s)
	WriteTimeout      time.Duration // Per-frame write deadline (default 30s)
	IdleTimeout       time.Duration // Idle read deadline on client connections (default 120s)
}

func (c MuxPoolConfig) withDefaults() MuxPoolConfig {
	if c.ConnsPerNode <= 0 {
		c.ConnsPerNode = 8
	}
	if c.MaxStreamsPerConn <= 0 {
		c.MaxStreamsPerConn = 256
	}
	if c.DialTimeout <= 0 {
		c.DialTimeout = 10 * time.Second
	}
	if c.WriteTimeout <= 0 {
		c.WriteTimeout = 30 * time.Second
	}
	if c.IdleTimeout <= 0 {
		c.IdleTimeout = 120 * time.Second
	}
	return c
}

type connKey struct {
	nodeID     string
	generation uint64
	address    string
	host       string
}

type pendingStream struct {
	op       Op
	dst      []byte // optional caller-owned destination slice for zero-copy reads
	expected int    // expected total byte length for dst (-1 if unknown)
	buf      []byte
	pos      int
	status   cg.Status
	hasResp  bool
	done     chan struct{}
}

type muxConn struct {
	pool   *MuxPool
	key    connKey
	conn   net.Conn
	peer   auth.Peer
	writer *priorityWriter

	nextStream atomic.Uint64
	inFlight   atomic.Int64

	mu      sync.Mutex
	closed  bool
	err     cg.Status
	pending map[uint64]*pendingStream
	done    chan struct{}
}

func newMuxConn(p *MuxPool, key connKey, conn net.Conn, peer auth.Peer) *muxConn {
	mc := &muxConn{
		pool:    p,
		key:     key,
		conn:    conn,
		peer:    peer,
		writer:  newPriorityWriter(conn, p.cfg.WriteTimeout, p.cfg.MaxStreamsPerConn*2, p.cfg.MaxWriteBytes),
		pending: make(map[uint64]*pendingStream),
		done:    make(chan struct{}),
	}
	mc.nextStream.Store(1) // odd client stream IDs
	go mc.readLoop()
	return mc
}

func (c *muxConn) isClosed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

// Every terminal path uses the same lock as the destination copy. Once
// done is closed neither the result nor the caller's buffer can change.
func (c *muxConn) finishLocked(id uint64, st cg.Status) {
	ps := c.pending[id]
	if ps == nil {
		return
	}
	delete(c.pending, id)
	c.inFlight.Add(-1)
	ps.status = st
	close(ps.done)
}

// BusyStreams reports requests rejected because MaxStreamsPerConn was full.
func (p *MuxPool) BusyStreams() uint64 { return p.busyStreams.Load() }

// BusyWriteQueue reports requests rejected because the client write queue was full.
func (p *MuxPool) BusyWriteQueue() uint64 { return p.busyWriteQueue.Load() }

func (c *muxConn) register(id uint64, ps *pendingStream) cg.Status {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return c.err
	}
	if len(c.pending) >= c.pool.cfg.MaxStreamsPerConn {
		c.pool.busyStreams.Add(1)
		return cg.Busy
	}
	c.pending[id] = ps
	c.inFlight.Add(1)
	return cg.OK
}

func (c *muxConn) abort(id uint64, st cg.Status, reset bool) {
	c.mu.Lock()
	ps := c.pending[id]
	if ps != nil {
		ps.buf = nil
	}
	c.finishLocked(id, st)
	c.mu.Unlock()
	if ps != nil && reset && !c.writer.sendHeader(FrameHeader{Op: ps.op, Flags: FlagReset | FlagEndStream, StreamID: id}) {
		c.fail(cg.Unavailable)
	}
}

func (c *muxConn) fail(st cg.Status) {
	c.mu.Lock()
	c.failAndUnlock(st)
}

func (c *muxConn) failAndUnlock(st cg.Status) {
	if c.closed {
		c.mu.Unlock()
		return
	}
	c.closed = true
	c.err = st
	for id, ps := range c.pending {
		ps.buf = nil
		c.finishLocked(id, st)
	}
	c.mu.Unlock()
	// Evict immediately so a blocked writer.close() never keeps a dead conn pooled.
	c.pool.evictConn(c)
	c.writer.close()
}

func (c *muxConn) readLoop() {
	defer close(c.done)
	var hdrBuf [HeaderSize]byte
	scratch := make([]byte, MaxFramePayload) // reused per-conn to eliminate per-chunk allocs
	for {
		if c.pool.cfg.IdleTimeout > 0 {
			_ = c.conn.SetReadDeadline(time.Now().Add(c.pool.cfg.IdleTimeout))
		}
		if _, err := io.ReadFull(c.conn, hdrBuf[:]); err != nil {
			c.fail(classifyReadErr(err))
			return
		}
		hdr, st := DecodeHeader(&hdrBuf)
		if st != cg.OK {
			c.fail(cg.Invalid)
			return
		}

		// A validated denial is authoritative even if its declared body
		// never arrives. Retire malformed streams before admitting new calls.
		if hdr.StreamID != 0 && hdr.Status == WireDenied {
			c.mu.Lock()
			if ps := c.pending[hdr.StreamID]; ps != nil {
				_, bad := ps.receive(hdr, nil)
				ps.buf = nil
				c.finishLocked(hdr.StreamID, cg.Denied)
				if bad || hdr.BodyLen != 0 {
					c.failAndUnlock(cg.Unavailable)
					return
				}
				c.mu.Unlock()
				continue
			}
			c.mu.Unlock()
		}
		var payload []byte
		if hdr.BodyLen > 0 {
			payload = scratch[:hdr.BodyLen]
			if _, err := io.ReadFull(c.conn, payload); err != nil {
				c.fail(classifyReadErr(err))
				return
			}
		}

		if hdr.StreamID == 0 {
			if hdr.Op != OpControl || hdr.Flags != FlagPing|FlagEndStream || hdr.Status != WireOK || hdr.BodyLen != 0 {
				c.fail(cg.Invalid)
				return
			}
			continue
		}
		c.mu.Lock()
		ps := c.pending[hdr.StreamID]
		if ps == nil {
			c.mu.Unlock()
			continue
		}
		st, bad := ps.receive(hdr, payload)
		if bad || hdr.Flags&FlagReset != 0 {
			ps.buf = nil
		}
		if bad || hdr.Flags&(FlagReset|FlagEndStream) != 0 {
			c.finishLocked(hdr.StreamID, st)
		}
		c.mu.Unlock()
		if bad {
			c.fail(cg.Unavailable)
			return
		}
	}
}

// receive validates a complete frame before exposing its bytes. A malformed
// denial is still terminal for this stream, even if we retire the connection.
func (ps *pendingStream) receive(h FrameHeader, payload []byte) (cg.Status, bool) {
	st, ok := DecodeStatus(h.Status)
	end := h.Flags&FlagEndStream != 0
	if st == cg.Denied {
		return st, h.Op != ps.op || h.Flags != FlagEndStream || ps.hasResp || len(payload) != 0
	}
	if !ok || h.Op != ps.op || h.Flags&FlagPing != 0 {
		return cg.Invalid, true
	}
	if h.Flags&FlagReset != 0 {
		if !end || len(payload) != 0 || st != cg.OK {
			return cg.Invalid, true
		}
		return cg.Canceled, false
	}
	if ps.hasResp && st != ps.status {
		return cg.Invalid, true
	}
	if op, posix := ps.op.ToPOSIX(); posix {
		if st == cg.Data {
			if op == cg.SubmitLoad {
				return cg.Invalid, true
			}
		} else if _, result := (cg.Request{Operation: op}).Result(cg.Reply{Status: st}); result != st {
			return cg.Invalid, true
		}
	}
	batch := ps.op == OpKVBatchExists || ps.op == OpKVBatchGet || ps.op == OpKVBatchPut
	if st != cg.Data && !batch && (len(payload) != 0 || !end) {
		return cg.Invalid, true
	}
	n := ps.pos + len(payload)
	if n > MaxMessageBytes || (ps.dst != nil && n > len(ps.dst)) ||
		(st == cg.Data && ps.expected >= 0 && (n > ps.expected || end && n != ps.expected)) {
		return cg.Corrupt, true
	}
	if ps.dst != nil {
		copy(ps.dst[ps.pos:], payload)
	} else {
		ps.buf = append(ps.buf, payload...)
	}
	ps.pos = n
	ps.status, ps.hasResp = st, true
	return st, false
}

func classifyReadErr(err error) cg.Status {
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return cg.Unavailable
	}
	var op *net.OpError
	if errors.As(err, &op) && (op.Timeout() || errors.Is(op, syscall.ECONNRESET) || errors.Is(op, syscall.EPIPE)) {
		return cg.Unavailable
	}
	// Preserve conservative TLS certificate-alert classification (I5).
	return cg.Denied
}

// PendingCount reports live in-flight streams across all pooled connections (for leak tests).
func (p *MuxPool) PendingCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	total := 0
	for _, list := range p.conns {
		for _, c := range list {
			c.mu.Lock()
			total += len(c.pending)
			c.mu.Unlock()
		}
	}
	return total
}

// MuxPool manages persistent multiplexed mTLS connections per (NodeID, Generation, Address).
type MuxPool struct {
	policy *auth.Policy
	cfg    MuxPoolConfig
	ctx    context.Context
	cancel context.CancelFunc

	busyStreams    atomic.Uint64
	busyWriteQueue atomic.Uint64
	mu             sync.Mutex
	conns          map[connKey][]*muxConn
	rr             map[connKey]uint64
	dialing        map[connKey]chan struct{}
}

func NewMuxPool(policy *auth.Policy, cfg MuxPoolConfig) (*MuxPool, error) {
	if policy == nil {
		return nil, cg.Invalid
	}
	if cfg.MaxWriteBytes > 0 && cfg.MaxWriteBytes < frameClassSize(MaxFramePayload) {
		return nil, cg.Invalid
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &MuxPool{
		policy:  policy,
		cfg:     cfg.withDefaults(),
		ctx:     ctx,
		cancel:  cancel,
		conns:   make(map[connKey][]*muxConn),
		rr:      make(map[connKey]uint64),
		dialing: make(map[connKey]chan struct{}),
	}, nil
}

func (p *MuxPool) Close() {
	p.cancel()
	p.mu.Lock()
	var all []*muxConn
	for k, list := range p.conns {
		all = append(all, list...)
		delete(p.conns, k)
		delete(p.rr, k)
	}
	p.mu.Unlock()
	for _, c := range all {
		c.fail(cg.Canceled)
		<-c.done
	}
}

func (p *MuxPool) evictConn(target *muxConn) {
	p.mu.Lock()
	defer p.mu.Unlock()
	list := p.conns[target.key]
	for i, c := range list {
		if c == target {
			last := len(list) - 1
			list[i] = list[last]
			list[last] = nil
			list = list[:last]
			if len(list) == 0 {
				delete(p.conns, target.key)
				delete(p.rr, target.key)
			} else {
				p.conns[target.key] = list
			}
			return
		}
	}
}

func (p *MuxPool) acquire(ctx context.Context, key connKey) (*muxConn, cg.Status) {
	for {
		if p.ctx.Err() != nil {
			return nil, cg.Canceled
		}
		if err := ctx.Err(); err != nil {
			if errors.Is(err, context.DeadlineExceeded) {
				return nil, cg.Deadline
			}
			return nil, cg.Canceled
		}

		p.mu.Lock()
		var best *muxConn
		list := p.conns[key]
		needDial := len(list) < p.cfg.ConnsPerNode
		if n := len(list); n > 0 {
			start := p.rr[key] % uint64(n)
			bestIdx := -1
			for i := range n {
				idx := int((start + uint64(i)) % uint64(n))
				c := list[idx]
				if c.isClosed() {
					continue
				}
				// Re-verify peer revocation/expiry before reusing an idle session (I5).
				if p.policy.CheckNode(c.peer, key.nodeID) != nil {
					p.mu.Unlock()
					c.fail(cg.Denied)
					return nil, cg.Denied
				}
				if best == nil || c.inFlight.Load() < best.inFlight.Load() {
					best = c
					bestIdx = idx
				}
			}
			if bestIdx >= 0 {
				p.rr[key] = uint64(bestIdx) + 1
			}
		}
		// Reuse existing healthy connection if pool is full or under light load.
		if best != nil && (!needDial || best.inFlight.Load() == 0) {
			p.mu.Unlock()
			return best, cg.OK
		}
		if ch, busy := p.dialing[key]; busy {
			p.mu.Unlock()
			if best != nil {
				return best, cg.OK
			}
			select {
			case <-ch:
				continue
			case <-ctx.Done():
				if errors.Is(ctx.Err(), context.DeadlineExceeded) {
					return nil, cg.Deadline
				}
				return nil, cg.Canceled
			case <-p.ctx.Done():
				return nil, cg.Canceled
			}
		}
		ch := make(chan struct{})
		p.dialing[key] = ch
		p.mu.Unlock()

		dialCtx, cancel := context.WithTimeout(ctx, p.cfg.DialTimeout)
		stop := context.AfterFunc(p.ctx, cancel)
		raw, err := new(net.Dialer).DialContext(dialCtx, "tcp", key.address)
		var mc *muxConn
		var failSt cg.Status
		if err != nil {
			stop()
			cancel()
			if p.ctx.Err() != nil {
				failSt = cg.Canceled
			} else if ctx.Err() != nil {
				if errors.Is(ctx.Err(), context.DeadlineExceeded) {
					failSt = cg.Deadline
				} else {
					failSt = cg.Canceled
				}
			} else {
				failSt = cg.Unavailable
			}
		} else {
			secure, peer, hsErr := p.policy.Connect(dialCtx, raw, key.host, key.nodeID)
			if hsErr == nil {
				hsErr = p.policy.CheckNode(peer, key.nodeID)
			}
			stop()
			cancel()
			if hsErr != nil {
				_ = raw.Close()
				if errors.Is(hsErr, cg.Unavailable) {
					failSt = cg.Unavailable
				} else if errors.Is(hsErr, context.DeadlineExceeded) {
					failSt = cg.Deadline
				} else if errors.Is(hsErr, context.Canceled) {
					failSt = cg.Canceled
				} else {
					failSt = cg.Denied
				}
			} else {
				mc = newMuxConn(p, key, secure, peer)
			}
		}

		p.mu.Lock()
		delete(p.dialing, key)
		close(ch)
		if mc != nil {
			if p.ctx.Err() != nil {
				p.mu.Unlock()
				mc.fail(cg.Canceled)
				return nil, cg.Canceled
			}
			if mc.isClosed() {
				p.mu.Unlock()
				return nil, mc.err
			}
			p.conns[key] = append(p.conns[key], mc)
			p.mu.Unlock()
			return mc, cg.OK
		}
		p.mu.Unlock()
		return nil, failSt
	}
}

// Call implements Transport and client.RPC.
func (p *MuxPool) Call(ctx context.Context, m cg.RoutingMember, r cg.Request) cg.Reply {
	return p.CallInto(ctx, m, r, nil)
}

// CallInto sends a POSIX request and, when dst is non-nil with len(dst) == r.Range.Length,
// writes Data bytes directly into dst without an extra full-payload allocation.
func (p *MuxPool) CallInto(ctx context.Context, m cg.RoutingMember, r cg.Request, dst []byte) cg.Reply {
	host, _, err := net.SplitHostPort(m.Address)
	if err != nil || r.Deadline.IsZero() || r.Key.BlockLength > MaxMessageBytes {
		return cg.Reply{Status: cg.Invalid}
	}
	op, ok := OpFromPOSIX(r.Operation)
	if !ok {
		return cg.Reply{Status: cg.Unsupported}
	}
	if dst != nil && len(dst) != int(r.Range.Length) {
		return cg.Reply{Status: cg.Invalid}
	}
	body, st := EncodePOSIXRequest(r)
	if st != cg.OK {
		return cg.Reply{Status: st}
	}
	expected := -1
	if r.Operation == cg.ReadCached || r.Operation == cg.ReadThrough {
		expected = int(r.Range.Length)
	}
	status, data := p.doCall(ctx, connKey{m.NodeID, m.Generation, m.Address, host}, op, r.Deadline, body, dst, expected)
	rep := cg.Reply{Status: status, Bytes: data}
	if status == cg.Data && dst != nil && expected >= 0 {
		// Validate exact byte count returned into caller-provided dst.
		if data == nil {
			return cg.Reply{Status: cg.Corrupt}
		}
	}
	checked, finalSt := r.Result(rep)
	return cg.Reply{Status: finalSt, Bytes: checked}
}

// CallKV sends a raw KV opcode payload and returns the decoded status and response bytes.
func (p *MuxPool) CallKV(ctx context.Context, m cg.RoutingMember, op Op, deadline time.Time, body []byte) (cg.Status, []byte) {
	host, _, err := net.SplitHostPort(m.Address)
	if err != nil || deadline.IsZero() || len(body) > MaxMessageBytes {
		return cg.Invalid, nil
	}
	return p.doCall(ctx, connKey{m.NodeID, m.Generation, m.Address, host}, op, deadline, body, nil, -1)
}

func (p *MuxPool) doCall(ctx context.Context, key connKey, op Op, deadline time.Time, body, dst []byte, expected int) (cg.Status, []byte) {
	ctx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	stop := context.AfterFunc(p.ctx, cancel)
	defer stop()

	mc, st := p.acquire(ctx, key)
	if st != cg.OK {
		return st, nil
	}
	// Re-check node authorization right before allocating a stream slot (I5).
	if p.policy.CheckNode(mc.peer, key.nodeID) != nil {
		mc.fail(cg.Denied)
		return cg.Denied, nil
	}

	streamID := mc.nextStream.Add(2)
	ps := &pendingStream{
		op:       op,
		dst:      dst,
		expected: expected,
		done:     make(chan struct{}),
	}

	if st := mc.register(streamID, ps); st != cg.OK {
		return st, nil
	}

	hdr := FrameHeader{
		Op:             op,
		Flags:          FlagEndStream,
		StreamID:       streamID,
		DeadlineUnixMs: deadline.UnixMilli(),
	}
	if sent, err := mc.writer.sendChunked(ctx, hdr, body, false); err != nil {
		st := cg.Unavailable
		switch {
		case errors.Is(err, context.DeadlineExceeded):
			st = cg.Deadline
		case errors.Is(err, context.Canceled):
			st = cg.Canceled
		case errors.Is(err, cg.Denied):
			st = cg.Denied
		case errors.Is(err, cg.Busy):
			st = cg.Busy
			mc.pool.busyWriteQueue.Add(1)
		}
		mc.abort(streamID, st, sent || st != cg.Busy)
	} else {
		select {
		case <-ps.done:
		case <-ctx.Done():
			st := cg.Canceled
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				st = cg.Deadline
			}
			mc.abort(streamID, st, true)
		}
	}
	<-ps.done
	if ps.status == cg.Data && ps.dst != nil {
		return cg.Data, ps.dst[:ps.pos]
	}

	return ps.status, ps.buf
}
