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
	ConnsPerNode      int           // Persistent mTLS connections per (NodeID, Gen, Addr) (default 2)
	MaxStreamsPerConn int           // Concurrent streams per connection (default 256)
	DialTimeout       time.Duration // TCP + mTLS dial timeout (default 10s)
	WriteTimeout      time.Duration // Per-frame write deadline (default 30s)
	IdleTimeout       time.Duration // Idle read deadline on client connections (default 120s)
}

func (c MuxPoolConfig) withDefaults() MuxPoolConfig {
	if c.ConnsPerNode <= 0 {
		c.ConnsPerNode = 2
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
		writer:  newPriorityWriter(conn, p.cfg.WriteTimeout, p.cfg.MaxStreamsPerConn*2),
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

func (c *muxConn) fail(st cg.Status) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	c.closed = true
	c.err = st
	waiters := c.pending
	c.pending = make(map[uint64]*pendingStream)
	c.mu.Unlock()

	for _, ps := range waiters {
		ps.status = st
		ps.hasResp = true
		close(ps.done)
	}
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
			c.fail(cg.Unavailable)
			return
		}

		var payload []byte
		if hdr.BodyLen > 0 {
			payload = scratch[:hdr.BodyLen]
			if _, err := io.ReadFull(c.conn, payload); err != nil {
				c.fail(classifyReadErr(err))
				return
			}
		}

		if hdr.Flags&FlagPing != 0 {
			continue
		}

		c.mu.Lock()
		ps := c.pending[hdr.StreamID]
		if ps == nil {
			c.mu.Unlock()
			continue
		}
		if hdr.Flags&FlagReset != 0 {
			delete(c.pending, hdr.StreamID)
			c.inFlight.Add(-1)
			ps.status = cg.Canceled
			ps.hasResp = true
			close(ps.done)
			c.mu.Unlock()
			continue
		}

		if len(payload) > 0 {
			if ps.dst != nil {
				if ps.pos+len(payload) > len(ps.dst) {
					delete(c.pending, hdr.StreamID)
					c.inFlight.Add(-1)
					ps.status = cg.Corrupt
					ps.hasResp = true
					close(ps.done)
					c.mu.Unlock()
					// Drop the connection on framing/length corruption (I11-a).
					c.fail(cg.Unavailable)
					return
				}
				copy(ps.dst[ps.pos:], payload)
				ps.pos += len(payload)
			} else {
				if len(ps.buf)+len(payload) > MaxMessageBytes {
					delete(c.pending, hdr.StreamID)
					c.inFlight.Add(-1)
					ps.status = cg.Corrupt
					ps.hasResp = true
					close(ps.done)
					c.mu.Unlock()
					c.fail(cg.Unavailable)
					return
				}
				ps.buf = append(ps.buf, payload...)
			}
		}

		if hdr.Flags&FlagEndStream != 0 {
			delete(c.pending, hdr.StreamID)
			c.inFlight.Add(-1)
			decoded, ok := DecodeStatus(hdr.Status)
			if !ok {
				ps.status = cg.Unsupported
			} else {
				ps.status = decoded
			}
			ps.hasResp = true
			close(ps.done)
		}
		c.mu.Unlock()
	}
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

	mu      sync.Mutex
	conns   map[connKey][]*muxConn
	dialing map[connKey]chan struct{}
}

func NewMuxPool(policy *auth.Policy, cfg MuxPoolConfig) (*MuxPool, error) {
	if policy == nil {
		return nil, cg.Invalid
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &MuxPool{
		policy:  policy,
		cfg:     cfg.withDefaults(),
		ctx:     ctx,
		cancel:  cancel,
		conns:   make(map[connKey][]*muxConn),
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
		for _, c := range list {
			if c.isClosed() {
				continue
			}
			// Re-verify peer revocation/expiry before reusing an idle session (I5).
			if p.policy.CheckNode(c.peer, key.nodeID) != nil {
				go c.fail(cg.Denied)
				continue
			}
			if best == nil || c.inFlight.Load() < best.inFlight.Load() {
				best = c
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
		go mc.fail(cg.Denied)
		return cg.Denied, nil
	}

	streamID := mc.nextStream.Add(2)
	ps := &pendingStream{
		op:       op,
		dst:      dst,
		expected: expected,
		done:     make(chan struct{}),
	}

	mc.mu.Lock()
	if mc.closed {
		mc.mu.Unlock()
		return cg.Unavailable, nil
	}
	if len(mc.pending) >= p.cfg.MaxStreamsPerConn {
		mc.mu.Unlock()
		return cg.Busy, nil
	}
	mc.pending[streamID] = ps
	mc.inFlight.Add(1)
	mc.mu.Unlock()

	cleanup := func(sendReset bool) {
		mc.mu.Lock()
		if _, ok := mc.pending[streamID]; ok {
			delete(mc.pending, streamID)
			mc.inFlight.Add(-1)
		}
		mc.mu.Unlock()
		if sendReset {
			mc.writer.sendBestEffort(FrameHeader{
				Op:       op,
				Flags:    FlagReset | FlagEndStream,
				StreamID: streamID,
			}, nil)
		}
	}

	hdr := FrameHeader{
		Op:             op,
		Flags:          FlagEndStream,
		StreamID:       streamID,
		DeadlineUnixMs: deadline.UnixMilli(),
	}
	if err := mc.writer.sendChunked(ctx, hdr, body); err != nil {
		cleanup(true)
		if errors.Is(err, context.DeadlineExceeded) {
			return cg.Deadline, nil
		}
		if errors.Is(err, context.Canceled) {
			return cg.Canceled, nil
		}
		return cg.Unavailable, nil
	}

	select {
	case <-ps.done:
		if ps.status == cg.Data && ps.dst != nil {
			if ps.pos != ps.expected {
				return cg.Corrupt, nil
			}
			return cg.Data, ps.dst[:ps.pos]
		}
		return ps.status, ps.buf
	case <-ctx.Done():
		cleanup(true)
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return cg.Deadline, nil
		}
		return cg.Canceled, nil
	}
}
