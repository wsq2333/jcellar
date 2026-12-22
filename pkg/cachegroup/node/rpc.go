/*
 * JuiceFS, Copyright 2022 Juicedata, Inc.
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

package node

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"strconv"
	"sync"
	"syscall"
	"time"

	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
	"github.com/wsq2333/jcellar/pkg/cachegroup/auth"
	"golang.org/x/net/netutil"
)

const path = "/v1/block"
const statusHeader = "X-JuiceFS-Status"
const maxEnvelope = 8192

// The handshake runs on the HTTP connection goroutine. A stalled peer does
// not block acceptance of another connection.
type peerConn struct {
	net.Conn
	once   sync.Once
	policy *auth.Policy
	ctx    context.Context
	secure net.Conn
	peer   auth.Peer
	err    error
}

func (c *peerConn) handshake() { c.secure, c.peer, c.err = c.policy.Accept(c.ctx, c.Conn) }
func (c *peerConn) Read(b []byte) (int, error) {
	c.once.Do(c.handshake)
	if c.err != nil {
		return 0, c.err
	}
	return c.secure.Read(b)
}
func (c *peerConn) Write(b []byte) (int, error) {
	c.once.Do(c.handshake)
	if c.err != nil {
		return 0, c.err
	}
	return c.secure.Write(b)
}

type peerListener struct {
	net.Listener
	policy *auth.Policy
	ctx    context.Context
}

func (l peerListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &peerConn{Conn: c, policy: l.policy, ctx: l.ctx}, nil
}

type connKey struct{}

// Serve owns l until ctx is canceled. Close the Node after Serve exits.
func (n *Node) Serve(ctx context.Context, l net.Listener) error {
	p := n.transportPolicy
	timeout := n.cfg.WorkTimeout
	server := &http.Server{ReadHeaderTimeout: timeout, ReadTimeout: timeout, WriteTimeout: timeout, IdleTimeout: timeout, MaxHeaderBytes: maxEnvelope,
		ConnContext: func(ctx context.Context, c net.Conn) context.Context {
			return context.WithValue(ctx, connKey{}, c.(*peerConn))
		},
		Handler: http.HandlerFunc(n.rpc)}
	stop := context.AfterFunc(ctx, func() { server.Close() })
	defer stop()
	maxConns := n.cfg.MaxConns
	if maxConns <= 0 {
		maxConns = n.cfg.MaxRequests
	}
	err := server.Serve(peerListener{netutil.LimitListener(l, maxConns), p, ctx})
	if errors.Is(err, http.ErrServerClosed) && ctx.Err() != nil {
		return nil
	}
	return err
}

func (n *Node) rpc(w http.ResponseWriter, h *http.Request) {
	if h.URL.Path != path || h.Method != http.MethodPost {
		http.NotFound(w, h)
		return
	}
	body := http.MaxBytesReader(w, h.Body, maxEnvelope)
	dec := json.NewDecoder(body)
	dec.DisallowUnknownFields()
	// JSON arrays decoded straight into [16]byte silently truncate or pad.
	var input struct {
		Operation cg.Operation
		Major     uint32
		GroupID   string
		Key       struct {
			VolumeUUID              []uint16
			SliceID                 uint64
			BlockIndex, BlockLength uint32
		}
		Range        cg.BlockRange
		Deadline     time.Time
		SeenRevision uint64
	}
	reply := answer(cg.Invalid)
	if dec.Decode(&input) == nil && dec.Decode(new(any)) == io.EOF && len(input.Key.VolumeUUID) == 16 {
		r := cg.Request{Operation: input.Operation, Major: input.Major, GroupID: input.GroupID, Range: input.Range, Deadline: input.Deadline, SeenRevision: input.SeenRevision}
		r.Key.SliceID = input.Key.SliceID
		r.Key.BlockIndex = input.Key.BlockIndex
		r.Key.BlockLength = input.Key.BlockLength
		valid := true
		for i, v := range input.Key.VolumeUUID {
			if v > 255 {
				valid = false
				break
			}
			r.Key.VolumeUUID[i] = byte(v)
		}
		if valid {
			n.mu.Lock()
			if !n.draining && !n.closed {
				n.wg.Add(1)
				defer n.wg.Done()
				defer func() { _ = http.NewResponseController(w).Flush() }()
			}
			n.mu.Unlock()
			reply = n.Handle(h.Context(), h.Context().Value(connKey{}).(*peerConn).peer, r)
		}
	}
	w.Header().Set(statusHeader, string(reply.Status))
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.Itoa(len(reply.Bytes)))
	w.WriteHeader(http.StatusOK)
	if len(reply.Bytes) > 0 {
		_, _ = w.Write(reply.Bytes)
	}
}

// Call executes one RPC to the ring-selected address. Each call establishes
// a fresh authenticated session; only the original node ID can serve it.
func Call(ctx context.Context, p *auth.Policy, address, serverName, nodeID string, r cg.Request) cg.Reply {
	if p == nil || r.Deadline.IsZero() || r.Key.BlockLength > 16<<20 {
		return answer(cg.Invalid)
	}
	tr := &http.Transport{DisableKeepAlives: true, DisableCompression: true, MaxResponseHeaderBytes: maxEnvelope}
	tr.DialTLSContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		raw, err := new(net.Dialer).DialContext(ctx, network, addr)
		if err != nil {
			return nil, errors.Join(cg.Unavailable, err)
		}
		secure, peer, err := p.Connect(ctx, raw, serverName, nodeID)
		if err != nil {
			raw.Close()
			return nil, err
		}
		if err := p.CheckNode(peer, nodeID); err != nil {
			raw.Close()
			return nil, err
		}
		return secure, nil
	}
	defer tr.CloseIdleConnections()
	return send(ctx, tr, address, r)
}

func send(ctx context.Context, tr *http.Transport, address string, r cg.Request) cg.Reply {
	ctx, cancel := context.WithDeadline(ctx, r.Deadline)
	defer cancel()
	body, err := json.Marshal(r)
	if err != nil || len(body) > maxEnvelope {
		return answer(cg.Invalid)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+address+path, bytes.NewReader(body))
	if err != nil {
		return answer(cg.Invalid)
	}
	res, err := tr.RoundTrip(req)
	if err != nil {
		if ctx.Err() != nil {
			return answer(failure(ctx.Err()))
		}
		var status cg.Status
		if errors.As(err, &status) {
			return answer(status)
		}
		// Dial and handshake errors are already classified by DialTLSContext.
		// An authenticated peer may close before writing any response headers.
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return answer(cg.Unavailable)
		}
		var op *net.OpError
		if errors.As(err, &op) && (op.Timeout() || errors.Is(op, syscall.ECONNRESET) || errors.Is(op, syscall.EPIPE)) {
			return answer(cg.Unavailable)
		}
		// A TLS client may receive a certificate alert after the handshake.
		return answer(cg.Denied)
	}
	defer res.Body.Close()
	return decodeReply(ctx, r, res)
}

func decodeReply(ctx context.Context, r cg.Request, res *http.Response) cg.Reply {
	st := cg.Status(res.Header.Get(statusHeader))
	if st == cg.Denied {
		return answer(st)
	}
	if res.StatusCode != http.StatusOK {
		return answer(cg.Invalid)
	}
	reply := answer(st)
	if st == cg.Data {
		if res.ContentLength != int64(r.Range.Length) || res.ContentLength > int64(r.Key.BlockLength) {
			return answer(cg.Corrupt)
		}
		reply.Bytes = make([]byte, res.ContentLength)
		if _, err := io.ReadFull(res.Body, reply.Bytes); err != nil {
			if ctx.Err() != nil {
				return answer(failure(ctx.Err()))
			}
			return answer(cg.Corrupt)
		}
	} else if res.ContentLength != 0 {
		return answer(cg.Invalid)
	}
	data, status := r.Result(reply)
	return cg.Reply{Status: status, Bytes: data}
}
