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
	"time"

	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
	"github.com/wsq2333/jcellar/pkg/cachegroup/auth"
	"golang.org/x/net/netutil"
)

// ServerConfig decouples TCP connection capacity from in-flight request concurrency.
type ServerConfig struct {
	MaxConns             int           // TCP connections accepted simultaneously (default 4096)
	MaxInFlight          int           // Global active request handlers (default 512)
	MaxStreamsPerConn    int           // Concurrent streams allowed per connection (default 256)
	MaxWriteBytes        int           // Per-connection buffered writes (default 32 MiB)
	MaxTotalPartialBytes int64         // Capacity of all partial requests (default 256 MiB)
	MaxPartialBytes      int           // Total buffered bytes across incomplete streams per conn (default 32 MiB)
	StreamIdleTimeout    time.Duration // Expiry for incomplete partial streams (default 30s)
	HandshakeTimeout     time.Duration // mTLS handshake deadline (default 10s)
	WriteTimeout         time.Duration // Per-frame write deadline (default 30s)
	IdleTimeout          time.Duration // Per-connection idle read deadline (default 120s)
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
	if c.MaxTotalPartialBytes <= 0 {
		c.MaxTotalPartialBytes = 256 << 20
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

// ServerStats reports binary RPC server admission and queue rejections.
type ServerStats struct {
	BusyStreams       uint64
	BusyInFlight      uint64
	BusyAssemblyBytes uint64
	BusyWriteQueue    uint64
}

// Server serves the 32B binary multiplexed mTLS RPC protocol.
type Server struct {
	cfg            ServerConfig
	policy         *auth.Policy
	handler        Handler
	inFlight       chan struct{}
	wg             sync.WaitGroup
	partialBytes   atomic.Int64
	busyStreams    atomic.Uint64
	busyInFlight   atomic.Uint64
	busyAssembly   atomic.Uint64
	busyWriteQueue atomic.Uint64
}

// Stats returns a snapshot of binary RPC server rejection counters.
func (s *Server) Stats() ServerStats {
	return ServerStats{
		BusyStreams:       s.busyStreams.Load(),
		BusyInFlight:      s.busyInFlight.Load(),
		BusyAssemblyBytes: s.busyAssembly.Load(),
		BusyWriteQueue:    s.busyWriteQueue.Load(),
	}
}

func NewServer(policy *auth.Policy, handler Handler, cfg ServerConfig) (*Server, error) {
	if policy == nil || handler == nil {
		return nil, cg.Invalid
	}
	if cfg.MaxWriteBytes > 0 && cfg.MaxWriteBytes < frameClassSize(MaxFramePayload) {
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
	connections, cancel := context.WithCancel(ctx)
	defer cancel()
	limited := netutil.LimitListener(l, s.cfg.MaxConns)
	stop := context.AfterFunc(ctx, func() { _ = limited.Close() })
	defer stop()

	for {
		raw, err := limited.Accept()
		if err != nil {
			cancel()
			s.wg.Wait()
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return nil
			}
			return err
		}
		s.wg.Add(1)
		go func(c net.Conn) {
			defer s.wg.Done()
			s.serveConn(connections, c)
		}(raw)
	}
}

func (s *Server) serveConn(ctx context.Context, raw net.Conn) {
	connCtx, connCancel := context.WithCancel(ctx)
	stop := context.AfterFunc(connCtx, func() { _ = raw.Close() })
	defer stop()
	defer connCancel()
	// Run mTLS handshake on the connection goroutine so slow peers never block Accept.
	hsCtx, hsCancel := context.WithTimeout(ctx, s.cfg.HandshakeTimeout)
	secure, peer, err := s.policy.Accept(hsCtx, raw)
	hsCancel()
	if err != nil {
		_ = raw.Close()
		return
	}

	writer := newPriorityWriter(secure, s.cfg.WriteTimeout, s.cfg.MaxStreamsPerConn*2, s.cfg.MaxWriteBytes)
	streams := newAssembly(s, writer, connCancel)
	var handlers sync.WaitGroup
	defer func() {
		connCancel()
		_ = raw.Close()
		streams.close()
		writer.close()
		handlers.Wait()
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

		if hdr.Status != WireOK {
			return
		}
		if hdr.Flags&FlagPing != 0 {
			if hdr.Op != OpControl || hdr.StreamID != 0 || hdr.BodyLen != 0 || hdr.Flags&FlagReset != 0 {
				return
			}
			if !writer.sendHeader(FrameHeader{Op: OpControl, Flags: FlagPing | FlagEndStream}) {
				return
			}
			continue
		}
		if hdr.StreamID == 0 {
			return
		}
		if hdr.Flags&FlagReset != 0 {
			if hdr.BodyLen != 0 || hdr.Flags != FlagReset|FlagEndStream {
				return
			}
			streams.reset(hdr.StreamID)
			continue
		}
		req, ok := streams.accept(connCtx, hdr, payload)
		if !ok {
			return
		}
		if req == nil {
			continue
		}
		handlers.Add(1)
		go func() {
			defer handlers.Done()
			defer streams.finish(hdr.StreamID)
			s.dispatch(req.ctx, writer, peer, hdr.StreamID, hdr.Op, hdr.DeadlineUnixMs, req.body)
		}()
	}
}

// ResponseTracker extends the handler lifetime through the final socket
// write. A nil release means admission is closed. The handler must still
// check authorization before reporting drain status.
type ResponseTracker interface{ BeginResponse() func() }

func (s *Server) dispatch(ctx context.Context, writer *priorityWriter, peer auth.Peer, streamID uint64, op Op, deadlineMs int64, body []byte) {
	if err := ctx.Err(); err != nil {
		st := cg.Canceled
		if errors.Is(err, context.DeadlineExceeded) {
			st = cg.Deadline
		}
		if !writer.sendHeader(FrameHeader{Op: op, Flags: FlagEndStream, Status: EncodeStatus(st), StreamID: streamID}) {
			writer.fail(net.ErrClosed)
		}
		return
	}

	var status cg.Status
	var resp []byte
	if _, isPOSIX := op.ToPOSIX(); isPOSIX {
		req, st := DecodePOSIXRequest(op, deadlineMs, body)
		if st != cg.OK {
			status = st
		} else {
			if tracker, ok := s.handler.(ResponseTracker); ok {
				if release := tracker.BeginResponse(); release != nil {
					defer release()
				}
			}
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
	sent, err := writer.sendChunked(ctx, h, resp, true)
	if err == nil {
		return
	}
	if !sent && errors.Is(err, cg.Busy) {
		s.busyWriteQueue.Add(1)
		// Preserve terminal header-only replies, especially Denied.
		if len(resp) > 0 {
			h.Status = WireBusy
		}
	} else {
		h.Flags = FlagReset | FlagEndStream
		h.Status = WireOK
	}
	// This terminal frame is part of the same drain reference.
	if err := writer.sendFrame(context.Background(), h, nil, true); err != nil {
		writer.fail(err)
	}
}
