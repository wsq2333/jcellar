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

package rpc_test

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
	"github.com/wsq2333/jcellar/pkg/cachegroup/auth"
	"github.com/wsq2333/jcellar/pkg/cachegroup/rpc"
)

func newTestPolicies(tb testing.TB) (serverPol, clientPol *auth.Policy) {
	tb.Helper()
	now := time.Now().UTC()
	caPub, caKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		tb.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-ca"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(24 * time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, caPub, caKey)
	if err != nil {
		tb.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		tb.Fatal(err)
	}
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})

	issue := func(id auth.PeerIdentity, serial int64) (certPEM, keyPEM []byte) {
		pub, priv, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			tb.Fatal(err)
		}
		u, _ := url.Parse("spiffe://" + id.Domain + "/" + string(id.Role) + "/" + id.ID)
		tmpl := &x509.Certificate{
			SerialNumber: big.NewInt(serial),
			URIs:         []*url.URL{u},
			DNSNames:     []string{"cache.test"},
			IPAddresses:  []net.IP{net.IPv4(127, 0, 0, 1)},
			NotBefore:    now.Add(-time.Hour),
			NotAfter:     now.Add(24 * time.Hour),
			KeyUsage:     x509.KeyUsageDigitalSignature,
			ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth},
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, caCert, pub, caKey)
		if err != nil {
			tb.Fatal(err)
		}
		pkcs8, err := x509.MarshalPKCS8PrivateKey(priv)
		if err != nil {
			tb.Fatal(err)
		}
		return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
			pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pkcs8})
	}

	srvID := auth.PeerIdentity{Domain: "train", Role: auth.Node, ID: "node-A"}
	cliID := auth.PeerIdentity{Domain: "train", Role: auth.Mount, ID: "mount-A"}
	srvCert, srvKey := issue(srvID, 2)
	cliCert, cliKey := issue(cliID, 3)

	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(caPEM) {
		tb.Fatal("failed to parse CA PEM")
	}

	srvPol, err := auth.New(auth.Config{
		Self:    srvID,
		CertPEM: srvCert,
		KeyPEM:  srvKey,
		Roots:   roots,
	})
	if err != nil {
		tb.Fatal(err)
	}
	cliPol, err := auth.New(auth.Config{
		Self:    cliID,
		CertPEM: cliCert,
		KeyPEM:  cliKey,
		Roots:   roots,
	})
	if err != nil {
		tb.Fatal(err)
	}
	return srvPol, cliPol
}

type stubHandler struct {
	data   []byte
	hang   atomic.Bool
	slowCh chan struct{}
	calls  atomic.Int64
	kvHook func(ctx context.Context, op rpc.Op, body []byte) (cg.Status, []byte)
}

func (h *stubHandler) HandlePOSIX(ctx context.Context, _ auth.Peer, r cg.Request) cg.Reply {
	h.calls.Add(1)
	if h.hang.Load() {
		<-ctx.Done()
		return cg.Reply{Status: cg.Canceled}
	}
	if h.slowCh != nil && r.Key.SliceID == 999 {
		select {
		case <-h.slowCh:
		case <-ctx.Done():
			return cg.Reply{Status: cg.Canceled}
		}
	}
	if r.Operation == cg.SubmitLoad {
		return cg.Reply{Status: cg.Accepted}
	}
	start := int(r.Range.Offset)
	end := start + int(r.Range.Length)
	if end > len(h.data) {
		return cg.Reply{Status: cg.Miss}
	}
	return cg.Reply{Status: cg.Data, Bytes: h.data[start:end]}
}

func (h *stubHandler) HandleKV(ctx context.Context, _ auth.Peer, op rpc.Op, body []byte) (cg.Status, []byte) {
	if h.kvHook != nil {
		return h.kvHook(ctx, op, body)
	}
	return cg.Unsupported, nil
}

func startServer(t *testing.T, serverPol *auth.Policy, h rpc.Handler, cfg rpc.ServerConfig) (string, func()) {
	t.Helper()
	srv, err := rpc.NewServer(serverPol, h, cfg)
	if err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ctx, l) }()
	return l.Addr().String(), func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("server exit: %v", err)
		}
	}
}

func makeReq(slice uint64, blockLen, off, length uint32) cg.Request {
	return cg.Request{
		Major:     cg.ProtocolMajor,
		Operation: cg.ReadCached,
		GroupID:   "g",
		Key:       cg.BlockKey{VolumeUUID: [16]byte{1}, SliceID: slice, BlockLength: blockLen},
		Range:     cg.BlockRange{Offset: off, Length: length},
		Deadline:  time.Now().Add(5 * time.Second),
	}
}

func TestMuxRoundTripChunkedAndZeroCopyDst(t *testing.T) {
	const blockSize = 1 << 20 // 1 MiB (4 frames of 256 KiB)
	payload := make([]byte, blockSize)
	for i := range payload {
		payload[i] = byte(i*29 + 7)
	}
	serverPol, clientPol := newTestPolicies(t)
	h := &stubHandler{data: payload}
	addr, stop := startServer(t, serverPol, h, rpc.ServerConfig{MaxConns: 64, MaxInFlight: 32})
	defer stop()

	pool, err := rpc.NewMuxPool(clientPol, rpc.MuxPoolConfig{ConnsPerNode: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	m := cg.RoutingMember{NodeID: "node-A", Address: addr, Generation: 1}
	ctx := context.Background()

	// Normal chunked Call (> 256 KiB).
	rep := pool.Call(ctx, m, makeReq(1, blockSize, 0, blockSize))
	if rep.Status != cg.Data || !bytes.Equal(rep.Bytes, payload) {
		t.Fatalf("Call mismatch: status=%s len=%d", rep.Status, len(rep.Bytes))
	}

	// Zero-copy CallInto writes directly into caller-owned dst slice.
	dst := make([]byte, blockSize)
	rep = pool.CallInto(ctx, m, makeReq(1, blockSize, 0, blockSize), dst)
	if rep.Status != cg.Data || &rep.Bytes[0] != &dst[0] || !bytes.Equal(dst, payload) {
		t.Fatalf("CallInto did not write directly into dst: status=%s len=%d", rep.Status, len(rep.Bytes))
	}

	// KV op round-trip (default Unsupported).
	st, _ := pool.CallKV(ctx, m, rpc.OpKVExists, time.Now().Add(time.Second), []byte{1, 'g'})
	if st != cg.Unsupported {
		t.Fatalf("expected Unsupported for default HandleKV, got %s", st)
	}

	// Wrong nodeID fails closed with Denied (I5).
	badMember := cg.RoutingMember{NodeID: "wrong-node", Address: addr, Generation: 1}
	if rep = pool.Call(ctx, badMember, makeReq(1, blockSize, 0, 64)); rep.Status != cg.Denied {
		t.Fatalf("expected Denied for mismatched nodeID, got %s", rep.Status)
	}

	// Revoked client certificate must immediately fail closed without reuse (I5).
	clientPol.Revoke()
	if rep = pool.Call(ctx, m, makeReq(1, blockSize, 0, 64)); rep.Status != cg.Denied {
		t.Fatalf("expected Denied after client revoke, got %s", rep.Status)
	}
}

func TestMuxSlowStreamDoesNotStarveProbe(t *testing.T) {
	serverPol, clientPol := newTestPolicies(t)
	h := &stubHandler{data: make([]byte, 4096), slowCh: make(chan struct{})}
	addr, stop := startServer(t, serverPol, h, rpc.ServerConfig{MaxConns: 16, MaxInFlight: 16})
	defer stop()

	pool, err := rpc.NewMuxPool(clientPol, rpc.MuxPoolConfig{ConnsPerNode: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	m := cg.RoutingMember{NodeID: "node-A", Address: addr, Generation: 1}
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = pool.Call(context.Background(), m, makeReq(999, 4096, 0, 4096))
	}()

	time.Sleep(30 * time.Millisecond)
	start := time.Now()
	rep := pool.Call(context.Background(), m, makeReq(1, 4096, 0, 64))
	elapsed := time.Since(start)
	close(h.slowCh)
	wg.Wait()

	if rep.Status != cg.Data || len(rep.Bytes) != 64 {
		t.Fatalf("fast stream failed: status=%s len=%d", rep.Status, len(rep.Bytes))
	}
	if elapsed > 500*time.Millisecond {
		t.Fatalf("fast stream blocked by slow stream: %v", elapsed)
	}
}

func TestMuxCancelZeroLeak(t *testing.T) {
	serverPol, clientPol := newTestPolicies(t)
	h := &stubHandler{data: make([]byte, 64)}
	h.hang.Store(true)
	addr, stop := startServer(t, serverPol, h, rpc.ServerConfig{MaxConns: 16, MaxInFlight: 32})
	defer stop()

	pool, err := rpc.NewMuxPool(clientPol, rpc.MuxPoolConfig{ConnsPerNode: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	m := cg.RoutingMember{NodeID: "node-A", Address: addr, Generation: 1}
	for range 100 {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Millisecond)
		r := makeReq(1, 64, 0, 64)
		r.Deadline = time.Now().Add(time.Second)
		rep := pool.Call(ctx, m, r)
		cancel()
		if rep.Status != cg.Deadline && rep.Status != cg.Canceled && rep.Status != cg.Unavailable {
			t.Fatalf("unexpected status on canceled call: %s", rep.Status)
		}
	}
	if got := pool.PendingCount(); got != 0 {
		t.Fatalf("pending stream leak: %d", got)
	}
}

func TestMuxMaxConnsDecoupledFromMaxInFlight(t *testing.T) {
	serverPol, clientPol := newTestPolicies(t)
	h := &stubHandler{data: []byte("abcd")}
	const maxInFlight = 2
	addr, stop := startServer(t, serverPol, h, rpc.ServerConfig{MaxConns: 32, MaxInFlight: maxInFlight})
	defer stop()

	// Open MaxInFlight+8 idle mTLS connections.
	var idle []*rpc.MuxPool
	for range maxInFlight + 8 {
		p, err := rpc.NewMuxPool(clientPol, rpc.MuxPoolConfig{ConnsPerNode: 1})
		if err != nil {
			t.Fatal(err)
		}
		idle = append(idle, p)
		m := cg.RoutingMember{NodeID: "node-A", Address: addr, Generation: 1}
		if rep := p.Call(context.Background(), m, makeReq(1, 4, 0, 4)); rep.Status != cg.Data {
			t.Fatalf("warmup failed: %s", rep.Status)
		}
	}
	defer func() {
		for _, p := range idle {
			p.Close()
		}
	}()

	// A brand-new client must still succeed despite idle connections > MaxInFlight (I11-d).
	fresh, err := rpc.NewMuxPool(clientPol, rpc.MuxPoolConfig{ConnsPerNode: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer fresh.Close()
	m := cg.RoutingMember{NodeID: "node-A", Address: addr, Generation: 1}
	rep := fresh.Call(context.Background(), m, makeReq(1, 4, 0, 4))
	if rep.Status != cg.Data || string(rep.Bytes) != "abcd" {
		t.Fatalf("fresh client starved by idle connections: %+v", rep)
	}
}

func TestMuxMalformedFrameDropsConnection(t *testing.T) {
	serverPol, clientPol := newTestPolicies(t)
	h := &stubHandler{data: []byte("ok")}
	addr, stop := startServer(t, serverPol, h, rpc.ServerConfig{MaxConns: 16, MaxInFlight: 8})
	defer stop()

	// Send garbage header on a raw authenticated mTLS connection; server must close it cleanly.
	raw, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	sec, _, err := clientPol.Connect(ctx, raw, "127.0.0.1", "node-A")
	if err != nil {
		raw.Close()
		t.Fatal(err)
	}
	var bad [rpc.HeaderSize]byte
	copy(bad[:], "BAD!")
	_, _ = sec.Write(bad[:])
	_ = sec.SetReadDeadline(time.Now().Add(time.Second))
	buf := make([]byte, 16)
	if _, err := sec.Read(buf); err == nil {
		sec.Close()
		t.Fatal("expected server to close connection on malformed header")
	}
	sec.Close()

	// Healthy client continues working unaffected.
	pool, err := rpc.NewMuxPool(clientPol, rpc.MuxPoolConfig{ConnsPerNode: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	m := cg.RoutingMember{NodeID: "node-A", Address: addr, Generation: 1}
	if rep := pool.Call(context.Background(), m, makeReq(1, 2, 0, 2)); rep.Status != cg.Data || string(rep.Bytes) != "ok" {
		t.Fatalf("healthy client affected by malformed peer: %+v", rep)
	}
}

func TestMuxUnknownOpRejectedOnFirstFrame(t *testing.T) {
	serverPol, clientPol := newTestPolicies(t)
	h := &stubHandler{data: []byte("ok")}
	addr, stop := startServer(t, serverPol, h, rpc.ServerConfig{MaxConns: 16, MaxInFlight: 8})
	defer stop()

	pool, err := rpc.NewMuxPool(clientPol, rpc.MuxPoolConfig{ConnsPerNode: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	m := cg.RoutingMember{NodeID: "node-A", Address: addr, Generation: 1}
	st, _ := pool.CallKV(context.Background(), m, rpc.Op(0xFE), time.Now().Add(time.Second), []byte("ignored"))
	if st != cg.Unsupported {
		t.Fatalf("expected Unsupported for unknown op, got %s", st)
	}
	if rep := pool.Call(context.Background(), m, makeReq(1, 2, 0, 2)); rep.Status != cg.Data {
		t.Fatalf("connection broken after single-frame unknown op: %s", rep.Status)
	}
}

func TestMuxPartialStreamByteLimit(t *testing.T) {
	serverPol, clientPol := newTestPolicies(t)
	h := &stubHandler{data: []byte("ok")}
	addr, stop := startServer(t, serverPol, h, rpc.ServerConfig{
		MaxConns:        16,
		MaxInFlight:     8,
		MaxPartialBytes: 1024,
	})
	defer stop()

	raw, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	sec, _, err := clientPol.Connect(ctx, raw, "127.0.0.1", "node-A")
	if err != nil {
		raw.Close()
		t.Fatal(err)
	}
	defer sec.Close()

	// Send an incomplete OpKVPut frame exceeding MaxPartialBytes (no FlagEndStream).
	var hdr [rpc.HeaderSize]byte
	payload := make([]byte, 2048)
	(rpc.FrameHeader{Op: rpc.OpKVPut, DeadlineUnixMs: time.Now().Add(time.Second).UnixMilli(), StreamID: 1, BodyLen: uint32(len(payload))}).Encode(&hdr)
	_, _ = sec.Write(hdr[:])
	_, _ = sec.Write(payload)
	_ = sec.SetReadDeadline(time.Now().Add(time.Second))
	if h := readFrame(t, sec); h.Status != rpc.WireBusy {
		t.Fatal(h)
	}
}
func readFrame(t *testing.T, c net.Conn) rpc.FrameHeader {
	t.Helper()
	var b [rpc.HeaderSize]byte
	if _, err := io.ReadFull(c, b[:]); err != nil {
		t.Fatal(err)
	}
	h, st := rpc.DecodeHeader(&b)
	if st != cg.OK || h.BodyLen != 0 {
		t.Fatal(h, st)
	}
	return h
}
func TestMuxPartialExpiry(t *testing.T) {
	server, client := newTestPolicies(t)
	addr, stop := startServer(t, server, &stubHandler{}, rpc.ServerConfig{StreamIdleTimeout: 80 * time.Millisecond})
	defer stop()
	raw, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	sec, _, err := client.Connect(t.Context(), raw, "127.0.0.1", "node-A")
	if err != nil {
		t.Fatal(err)
	}
	_ = sec.SetDeadline(time.Now().Add(3 * time.Second))
	send := func(h rpc.FrameHeader) {
		var b [rpc.HeaderSize]byte
		h.Encode(&b)
		if _, err := sec.Write(b[:]); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range []uint64{1, 3} {
		h := rpc.FrameHeader{StreamID: id, Op: rpc.OpKVPut, DeadlineUnixMs: time.Now().Add(time.Second).UnixMilli()}
		if id == 1 {
			h.DeadlineUnixMs = time.Now().Add(30 * time.Millisecond).UnixMilli()
		}
		send(h)
		ping := rpc.FrameHeader{Op: rpc.OpControl, Flags: rpc.FlagPing | rpc.FlagEndStream}
		if id == 3 {
			send(ping)
			if got := readFrame(t, sec); got.StreamID != 0 {
				t.Fatal(got)
			}
		}
		if got := readFrame(t, sec); got.StreamID != id || got.Status != rpc.WireDeadline {
			t.Fatal(got)
		}
		h.Flags = rpc.FlagEndStream
		send(h)
		send(ping)
		if got := readFrame(t, sec); got.StreamID != 0 {
			t.Fatal("replayed tail", got)
		}
	}
}
func TestMuxIdleShutdown(t *testing.T) {
	server, client := newTestPolicies(t)
	addr, stop := startServer(t, server, &stubHandler{}, rpc.ServerConfig{})
	raw, err := net.Dial("tcp", addr)
	if err != nil {
		stop()
		t.Fatal(err)
	}
	defer raw.Close()
	sec, _, err := client.Connect(t.Context(), raw, "127.0.0.1", "node-A")
	if err != nil {
		raw.Close()
		stop()
		t.Fatal(err)
	}
	// Ensure the server is already blocked in its post-handshake read.
	var ping [rpc.HeaderSize]byte
	(rpc.FrameHeader{Op: rpc.OpControl, Flags: rpc.FlagPing | rpc.FlagEndStream}).Encode(&ping)
	_ = sec.SetDeadline(time.Now().Add(4 * time.Second))
	if _, err := sec.Write(ping[:]); err != nil {
		raw.Close()
		stop()
		t.Fatal(err)
	}
	if _, err := io.ReadFull(sec, ping[:]); err != nil {
		raw.Close()
		stop()
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { stop(); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		raw.Close()
		<-done
		t.Fatal("shutdown waited for idle reader")
	}
}

func TestMuxCancelDuringChunkedWriteAndOverwrite(t *testing.T) {
	// Ensure strict I13: overwriting caller's payload slice immediately after ctx.Done()
	// must never race with priorityWriter.loop().
	serverPol, clientPol := newTestPolicies(t)
	h := &stubHandler{data: make([]byte, 64), kvHook: func(_ context.Context, _ rpc.Op, body []byte) (cg.Status, []byte) {
		return cg.Accepted, nil
	}}
	addr, stop := startServer(t, serverPol, h, rpc.ServerConfig{MaxConns: 16, MaxInFlight: 16})
	defer stop()

	pool, err := rpc.NewMuxPool(clientPol, rpc.MuxPoolConfig{ConnsPerNode: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	m := cg.RoutingMember{NodeID: "node-A", Address: addr, Generation: 1}
	buf := make([]byte, 512<<10) // 512 KiB (2 chunked frames)
	for i := range 20 {
		ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
		_, _ = pool.CallKV(ctx, m, rpc.OpKVPut, time.Now().Add(time.Second), buf)
		cancel()
		// Immediately mutate source buffer right after return; -race catches any unsynchronized read.
		for j := 0; j < len(buf); j += 4096 {
			buf[j] = byte(i + j)
		}
	}
	if rep := pool.Call(context.Background(), m, makeReq(1, 64, 0, 16)); rep.Status != cg.Data {
		t.Fatalf("pool unhealthy after canceled chunked writes: %s", rep.Status)
	}
}

func TestMuxDeniedBeforeBody(t *testing.T) {
	server, client := newTestPolicies(t)
	for _, into := range []bool{false, true} {
		for _, truncated := range []bool{false, true} {
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer ln.Close()
			pool, err := rpc.NewMuxPool(client, rpc.MuxPoolConfig{})
			if err != nil {
				t.Fatal(err)
			}
			defer pool.Close()
			m := cg.RoutingMember{NodeID: "node-A", Address: ln.Addr().String(), Generation: 1}
			dst := []byte("xxxx")
			ch := make(chan cg.Reply, 1)
			go func() {
				req := makeReq(1, 4, 0, 4)
				if into {
					ch <- pool.CallInto(t.Context(), m, req, dst)
				} else {
					ch <- pool.Call(t.Context(), m, req)
				}
			}()
			_ = ln.(*net.TCPListener).SetDeadline(time.Now().Add(3 * time.Second))
			raw, err := ln.Accept()
			if err != nil {
				t.Fatal(err)
			}
			defer raw.Close()
			_ = raw.SetDeadline(time.Now().Add(3 * time.Second))
			conn, _, err := server.Accept(t.Context(), raw)
			if err != nil {
				t.Fatal(err)
			}
			var buf [rpc.HeaderSize]byte
			if _, err = io.ReadFull(conn, buf[:]); err != nil {
				t.Fatal(err)
			}
			h, st := rpc.DecodeHeader(&buf)
			if st != cg.OK {
				t.Fatal(st)
			}
			if _, err = io.CopyN(io.Discard, conn, int64(h.BodyLen)); err != nil {
				t.Fatal(err)
			}
			h.Status = rpc.WireDenied
			h.BodyLen = 4
			h.Encode(&buf)
			if _, err = conn.Write(buf[:]); err != nil {
				t.Fatal(err)
			}
			if truncated {
				_, _ = conn.Write([]byte("x"))
				_ = conn.Close()
			}
			select {
			case reply := <-ch:
				if reply.Status != cg.Denied || len(reply.Bytes) != 0 || string(dst) != "xxxx" || pool.PendingCount() != 0 {
					t.Fatal(reply, dst)
				}
			case <-time.After(time.Second):
				t.Fatal("denial waited for payload")
			}
		}
	}
}
