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
	"time"

	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
	"github.com/wsq2333/jcellar/pkg/cachegroup/auth"
	"golang.org/x/net/netutil"
)

// ServerConfig decouples TCP connection capacity from in-flight request concurrency.
type ServerConfig struct {
	MaxConns          int           // TCP connections accepted simultaneously (default 4096)
	MaxInFlight       int           // Global active request handlers (default 512)
	MaxStreamsPerConn int           // Concurrent streams allowed per connection (default 256)
	MaxPartialBytes   int           // Total buffered bytes across incomplete streams per conn (default 32 MiB)
	StreamIdleTimeout time.Duration // Expiry for incomplete partial streams (default 30s)
	HandshakeTimeout  time.Duration // mTLS handshake deadline (default 10s)
	WriteTimeout      time.Duration // Per-frame write deadline (default 30s)
	IdleTimeout       time.Duration // Per-connection idle read deadline (default 120s)
}

func (c ServerConfig) withDefaults() ServerConfig {
	if c.MaxConns <= 0 {
		c.MaxConns = 4096
	}
	if c.MaxInFlight <= 0 {
		c.MaxInFlight = 512
	}
	if c.MaxStreamsPerConn <= 0 {
		c.MaxStreamsPerConn = 256
	}
	if c.MaxPartialBytes <= 0 {
		c.MaxPartialBytes = 32 << 20
	}
	if c.StreamIdleTimeout <= 0 {
		c.StreamIdleTimeout = 30 * time.Second
	}
	if c.HandshakeTimeout <= 0 {
		c.HandshakeTimeout = 10 * time.Second
	}
	if c.WriteTimeout <= 0 {
		c.WriteTimeout = 30 * time.Second
	}
	if c.IdleTimeout <= 0 {
		c.IdleTimeout = 120 * time.Second
	}
	return c
}

// Server serves the 32B binary multiplexed mTLS RPC protocol.
type Server struct {
	cfg      ServerConfig
	policy   *auth.Policy
	handler  Handler
	inFlight chan struct{}
	wg       sync.WaitGroup
}

func NewServer(policy *auth.Policy, handler Handler, cfg ServerConfig) (*Server, error) {
	if policy == nil || handler == nil {
		return nil, cg.Invalid
	}
	cfg = cfg.withDefaults()
	return &Server{
		cfg:      cfg,
		policy:   policy,
		handler:  handler,
		inFlight: make(chan struct{}, cfg.MaxInFlight),
	}, nil
}

// Serve accepts connections on l until ctx is canceled, then waits for active
// connection loops and in-flight handlers to exit.
func (s *Server) Serve(ctx context.Context, l net.Listener) error {
	limited := netutil.LimitListener(l, s.cfg.MaxConns)
	stop := context.AfterFunc(ctx, func() { _ = limited.Close() })
	defer stop()

	for {
		raw, err := limited.Accept()
		if err != nil {
			s.wg.Wait()
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return nil
			}
			return err
		}
		s.wg.Add(1)
		go func(c net.Conn) {
			defer s.wg.Done()
			s.serveConn(ctx, c)
		}(raw)
	}
}

type serverStream struct {
	op       Op
	deadline int64
	lastSeen time.Time
	buf      []byte
	cancel   context.CancelFunc
}

func (s *Server) serveConn(ctx context.Context, raw net.Conn) {
	// Run mTLS handshake on the connection goroutine so slow peers never block Accept.
	hsCtx, hsCancel := context.WithTimeout(ctx, s.cfg.HandshakeTimeout)
	secure, peer, err := s.policy.Accept(hsCtx, raw)
	hsCancel()
	if err != nil {
		_ = raw.Close()
		return
	}

	connCtx, connCancel := context.WithCancel(ctx)
	writer := newPriorityWriter(secure, s.cfg.WriteTimeout, s.cfg.MaxStreamsPerConn*2)
	defer func() {
		connCancel()
		writer.close()
	}()

	var (
		mu           sync.Mutex
		partial      = make(map[uint64]*serverStream)
		partialBytes int
		active       = make(map[uint64]context.CancelFunc)
		hWG          sync.WaitGroup
	)
	sweepPartial := func(now time.Time) {
		for id, ps := range partial {
			if now.Sub(ps.lastSeen) > s.cfg.StreamIdleTimeout {
				partialBytes -= len(ps.buf)
				delete(partial, id)
				if ps.cancel != nil {
					ps.cancel()
				}
			}
		}
	}
	defer func() {
		mu.Lock()
		for _, c := range active {
			c()
		}
		mu.Unlock()
		hWG.Wait()
	}()

	var hdrBuf [HeaderSize]byte
	scratch := make([]byte, MaxFramePayload) // reused per-conn to avoid per-frame allocs
	for {
		if s.cfg.IdleTimeout > 0 {
			_ = secure.SetReadDeadline(time.Now().Add(s.cfg.IdleTimeout))
		}
		if _, err := io.ReadFull(secure, hdrBuf[:]); err != nil {
			return
		}
		hdr, st := DecodeHeader(&hdrBuf)
		if st != cg.OK {
			// Protocol/CRC/length violation: drop the connection immediately (I11-a).
			return
		}

		var payload []byte
		if hdr.BodyLen > 0 {
			payload = scratch[:hdr.BodyLen]
			if _, err := io.ReadFull(secure, payload); err != nil {
				return
			}
		}

		if hdr.Flags&FlagPing != 0 {
			if hdr.StreamID != 0 || hdr.BodyLen != 0 {
				return
			}
			writer.sendBestEffort(FrameHeader{
				Op:       OpControl,
				Flags:    FlagPing | FlagEndStream,
				Status:   WireOK,
				StreamID: 0,
			}, nil)
			continue
		}

		if hdr.StreamID == 0 {
			return
		}

		now := time.Now()
		if hdr.Flags&FlagReset != 0 {
			mu.Lock()
			sweepPartial(now)
			if ps, ok := partial[hdr.StreamID]; ok {
				partialBytes -= len(ps.buf)
				delete(partial, hdr.StreamID)
				if ps.cancel != nil {
					ps.cancel()
				}
			}
			if c, ok := active[hdr.StreamID]; ok {
				c()
			}
			mu.Unlock()
			continue
		}

		mu.Lock()
		sweepPartial(now)
		ps := partial[hdr.StreamID]
		if ps == nil {
			if !IsKnownRequestOp(hdr.Op) {
				mu.Unlock()
				if hdr.Flags&FlagEndStream == 0 {
					return
				}
				writer.sendBestEffort(FrameHeader{
					Op:       hdr.Op,
					Flags:    FlagEndStream,
					Status:   WireUnsupported,
					StreamID: hdr.StreamID,
				}, nil)
				continue
			}
			if _, dup := active[hdr.StreamID]; dup {
				mu.Unlock()
				return
			}
			if len(partial)+len(active) >= s.cfg.MaxStreamsPerConn {
				mu.Unlock()
				writer.sendBestEffort(FrameHeader{
					Op:       hdr.Op,
					Flags:    FlagEndStream,
					Status:   WireBusy,
					StreamID: hdr.StreamID,
				}, nil)
				continue
			}
			ps = &serverStream{op: hdr.Op, deadline: hdr.DeadlineUnixMs, lastSeen: now}
			partial[hdr.StreamID] = ps
		} else if ps.op != hdr.Op {
			mu.Unlock()
			return
		}
		if len(ps.buf)+len(payload) > MaxMessageBytes || partialBytes+len(payload) > s.cfg.MaxPartialBytes {
			partialBytes -= len(ps.buf)
			delete(partial, hdr.StreamID)
			mu.Unlock()
			return
		}
		if len(payload) > 0 {
			ps.buf = append(ps.buf, payload...)
			partialBytes += len(payload)
		}
		ps.lastSeen = now
		if hdr.Flags&FlagEndStream == 0 {
			mu.Unlock()
			continue
		}
		partialBytes -= len(ps.buf)
		delete(partial, hdr.StreamID)

		// Non-blocking acquire decouples connection count from handler concurrency (I11-d).
		select {
		case s.inFlight <- struct{}{}:
		default:
			mu.Unlock()
			writer.sendBestEffort(FrameHeader{
				Op:       ps.op,
				Flags:    FlagEndStream,
				Status:   WireBusy,
				StreamID: hdr.StreamID,
			}, nil)
			continue
		}

		reqCtx := connCtx
		var reqCancel context.CancelFunc
		if ps.deadline > 0 {
			reqCtx, reqCancel = context.WithDeadline(connCtx, time.UnixMilli(ps.deadline))
		} else {
			reqCtx, reqCancel = context.WithCancel(connCtx)
		}
		active[hdr.StreamID] = reqCancel
		mu.Unlock()

		streamID := hdr.StreamID
		streamOp := ps.op
		streamDL := ps.deadline
		body := ps.buf

		hWG.Add(1)
		go func() {
			defer hWG.Done()
			defer func() {
				reqCancel()
				<-s.inFlight
				mu.Lock()
				delete(active, streamID)
				mu.Unlock()
			}()
			s.dispatch(reqCtx, writer, peer, streamID, streamOp, streamDL, body)
		}()
	}
}

func (s *Server) dispatch(ctx context.Context, writer *priorityWriter, peer auth.Peer, streamID uint64, op Op, deadlineMs int64, body []byte) {
	if err := ctx.Err(); err != nil {
		st := cg.Canceled
		if errors.Is(err, context.DeadlineExceeded) {
			st = cg.Deadline
		}
		writer.sendBestEffort(FrameHeader{Op: op, Flags: FlagEndStream, Status: EncodeStatus(st), StreamID: streamID}, nil)
		return
	}

	var status cg.Status
	var resp []byte
	if _, isPOSIX := op.ToPOSIX(); isPOSIX {
		req, st := DecodePOSIXRequest(op, deadlineMs, body)
		if st != cg.OK {
			status = st
		} else {
			rep := s.handler.HandlePOSIX(ctx, peer, req)
			status, resp = rep.Status, rep.Bytes
		}
	} else {
		switch op {
		case OpKVExists, OpKVBatchExists, OpKVGet, OpKVBatchGet, OpKVPut, OpKVBatchPut:
			status, resp = s.handler.HandleKV(ctx, peer, op, body)
		case OpKVRepair:
			status = cg.Unsupported
		default:
			status = cg.Unsupported
		}
	}

	if ctx.Err() != nil {
		return
	}
	if status != cg.Data && op != OpKVBatchExists && op != OpKVBatchGet && op != OpKVBatchPut {
		resp = nil
	}
	h := FrameHeader{
		Op:       op,
		Flags:    FlagEndStream,
		Status:   EncodeStatus(status),
		StreamID: streamID,
	}
	if len(resp) <= MaxFramePayload {
		_ = writer.sendFrame(ctx, h, resp)
		return
	}
	if err := writer.sendChunked(ctx, h, resp); err != nil {
		writer.sendBestEffort(FrameHeader{Op: op, Flags: FlagReset | FlagEndStream, StreamID: streamID}, nil)
	}
}
