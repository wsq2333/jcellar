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

package auth

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"net/url"
	"strings"
	"syscall"
	"testing"
	"time"

	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
	"github.com/wsq2333/jcellar/pkg/compress"
)

type fixture struct {
	root        *x509.Certificate
	key         *ecdsa.PrivateKey
	pool        *x509.CertPool
	now         time.Time
	mount, node Config
	keys        []string
	fail        error
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	f := &fixture{now: time.Now().Truncate(time.Second), pool: x509.NewCertPool()}
	f.key, _ = ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	ca := &x509.Certificate{SerialNumber: big.NewInt(1), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign, NotBefore: f.now.Add(-time.Hour), NotAfter: f.now.Add(6 * time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, ca, ca, &f.key.PublicKey, f.key)
	if err != nil {
		t.Fatal(err)
	}
	f.root, _ = x509.ParseCertificate(der)
	f.pool.AddCert(f.root)
	f.mount = f.config(t, PeerIdentity{"train", Mount, "mount-A"})
	f.node = f.config(t, PeerIdentity{"train", Node, "node-A"})
	for i, name := range []string{"clips", "labels"} {
		v := cg.VolumeLayout{UUID: [16]byte{byte(i + 1)}, BlockSize: 4, MaxSliceSize: 64}
		for _, cfg := range []*Config{&f.node, &f.mount} {
			who := cfg.Self
			b := VolumeBinding{Layout: v, Bucket: "infra", Name: name, HashPrefix: i == 1, Compression: []string{"none", "zstd"}[i]}
			b.Source = &ReadOnlySource{identity: who, bucket: b.Bucket, prefix: name + "/chunks/", get: func(ctx context.Context, k string) (io.ReadCloser, error) {
				f.keys = append(f.keys, string(who.Role)+" "+k)
				if f.fail != nil {
					return nil, f.fail
				}
				if i == 0 {
					return io.NopCloser(strings.NewReader("ab")), nil
				}
				c := compress.NewCompressor("zstd")
				buf := make([]byte, c.CompressBound(2))
				n, err := c.Compress(buf, []byte("XY"))
				if err != nil {
					return nil, err
				}
				return io.NopCloser(bytes.NewReader(buf[:n])), nil
			}}
			cfg.Volumes = append(cfg.Volumes, b)
		}
		f.mount.Grants = append(f.mount.Grants, Grant{f.mount.Self, "g", v.UUID, DirectRead})
	}
	for _, op := range []cg.Operation{cg.ReadCached, cg.SubmitLoad, cg.ReadThrough} {
		f.node.Grants = append(f.node.Grants, Grant{f.mount.Self, "g", f.node.Volumes[0].Layout.UUID, op})
	}
	return f
}

func (f *fixture) config(t *testing.T, id PeerIdentity) Config {
	t.Helper()
	key, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	u, err := url.Parse("spiffe://" + id.Domain + "/" + string(id.Role) + "/" + id.ID)
	if err != nil {
		t.Fatal(err)
	}
	c := &x509.Certificate{SerialNumber: big.NewInt(2), URIs: []*url.URL{u}, DNSNames: []string{"cache.test"}, IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)}, NotBefore: f.now.Add(-time.Hour), NotAfter: f.now.Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth}}
	der, err := x509.CreateCertificate(rand.Reader, c, f.root, &key.PublicKey, f.key)
	if err != nil {
		t.Fatal(err)
	}
	priv, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return Config{Self: id, Roots: f.pool, CertPEM: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), KeyPEM: pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: priv})}
}

func policy(t *testing.T, c Config) *Policy {
	t.Helper()
	p, err := New(c)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

type handshake struct {
	peer Peer
	err  error
}

func connect(t *testing.T, node, mount *Policy, id string) (handshake, handshake) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	result := make(chan handshake, 1)
	go func() {
		c, e := listener.Accept()
		if e != nil {
			result <- handshake{err: e}
			return
		}
		defer c.Close()
		_, p, e := node.Accept(ctx, c)
		result <- handshake{p, e}
	}()
	conn, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_, p, err := mount.Connect(ctx, conn, "cache.test", id)
	return <-result, handshake{p, err}
}

func TestVolumeRPC(t *testing.T) {
	f := newFixture(t)
	m, n := policy(t, f.mount), policy(t, f.node)
	server, client := connect(t, n, m, "node-A")
	if server.err != nil || client.err != nil {
		t.Fatal(server.err, client.err)
	}
	if err := m.CheckNode(client.peer, "node-A"); err != nil {
		t.Fatal(err)
	}
	r := cg.Request{Major: 1, GroupID: "g", Operation: cg.ReadCached, Key: cg.BlockKey{VolumeUUID: [16]byte{1}, SliceID: 1000001, BlockIndex: 1, BlockLength: 2}, Range: cg.BlockRange{Offset: 1, Length: 1}, Deadline: f.now.Add(time.Minute)}
	if err := n.Authorize(server.peer, r); err != nil {
		t.Fatal(err)
	}
	if _, err := n.ReadForPeer(context.Background(), server.peer, r); err != cg.Denied {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		group  string
		volume byte
		length uint32
		want   error
	}{{"other", 1, 1, cg.Denied}, {"g", 2, 1, cg.Denied}, {"g", 1, 2, cg.Invalid}} {
		bad := r
		bad.GroupID = tc.group
		bad.Key.VolumeUUID[0] = tc.volume
		bad.Range.Length = tc.length
		if err := n.Authorize(server.peer, bad); err != tc.want {
			t.Fatal(err)
		}
		bad.Operation = cg.ReadThrough
		if data, err := n.ReadForPeer(context.Background(), server.peer, bad); err != tc.want || len(data) != 0 {
			t.Fatal(data, err)
		}
	}
	if len(f.keys) != 0 {
		t.Fatal(f.keys)
	}
	for i, want := range []string{"b", "Y"} {
		r.Key.VolumeUUID[0] = byte(i + 1)
		data, err := m.ReadDirect(context.Background(), r)
		if err != nil || string(data) != want {
			t.Fatal(string(data), err)
		}
	}
	r.Key.VolumeUUID[0] = 1
	r.Operation = cg.ReadThrough
	data, err := n.ReadForPeer(context.Background(), server.peer, r)
	if err != nil || string(data) != "b" {
		t.Fatal(data, err)
	}
	r.Operation = cg.SubmitLoad
	r.Range = cg.BlockRange{}
	data, err = n.ReadForPeer(context.Background(), server.peer, r)
	if err != nil || string(data) != "ab" {
		t.Fatal(data, err)
	}
	if got := strings.Join(f.keys, ";"); got != "mount clips/chunks/1/1000/1000001_1_2;mount labels/chunks/41/1/1000001_1_2;node clips/chunks/1/1000/1000001_1_2;node clips/chunks/1/1000/1000001_1_2" {
		t.Fatal(got)
	}
	// Enqueue was allowed. Rotate to a cache-hit-only grant before starting I/O.
	f.node.Grants = f.node.Grants[:1]
	if err = n.Reload(f.node); err != nil {
		t.Fatal(err)
	}
	if _, err = n.ReadForPeer(context.Background(), server.peer, r); err != cg.Denied {
		t.Fatal(err)
	}
	server, client = connect(t, n, m, "node-A")
	if server.err != nil || client.err != nil {
		t.Fatal(server.err, client.err)
	}
	for _, op := range []cg.Operation{cg.SubmitLoad, cg.ReadThrough} {
		r.Operation = op
		if err = n.Authorize(server.peer, r); err != cg.Denied {
			t.Fatal(err)
		}
	}
	r.Operation = cg.ReadCached
	r.Range = cg.BlockRange{Length: 1}
	if err = n.Authorize(server.peer, r); err != nil {
		t.Fatal(err)
	}
	n.now = func() time.Time { return f.now.Add(time.Hour) }
	if err = n.Authorize(server.peer, r); err != cg.Denied || len(f.keys) != 4 {
		t.Fatal(err, f.keys)
	}
}

func TestPeerVerification(t *testing.T) {
	f := newFixture(t)
	n, m := policy(t, f.node), policy(t, f.mount)
	if _, c := connect(t, n, m, "node-B"); !errors.Is(c.err, cg.Denied) {
		t.Fatal(c.err)
	}
	for _, cfg := range []Config{f.config(t, PeerIdentity{"other", Mount, "mount-A"}), newFixture(t).mount} {
		s, c := connect(t, n, policy(t, cfg), "node-A")
		if s.err == nil || (c.err != nil && !errors.Is(c.err, cg.Denied)) {
			t.Fatal(s.err, c.err)
		}
	}
	// A TLS client that verifies the server but presents no client certificate.
	serverConn, clientConn := net.Pipe()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { _, _, err := n.Accept(ctx, serverConn); serverConn.Close(); done <- err }()
	conn := tls.Client(clientConn, &tls.Config{RootCAs: f.pool, ServerName: "cache.test"})
	_ = conn.HandshakeContext(ctx)
	clientConn.Close()
	if err := <-done; !errors.Is(err, cg.Denied) {
		t.Fatal(err)
	}
}

func TestSourceRotation(t *testing.T) {
	f := newFixture(t)
	m := policy(t, f.mount)
	r := cg.Request{Major: 1, GroupID: "g", Operation: cg.ReadCached, Key: cg.BlockKey{VolumeUUID: [16]byte{1}, SliceID: 1, BlockLength: 2}, Range: cg.BlockRange{Length: 2}, Deadline: f.now.Add(time.Minute)}
	for _, err := range []error{cg.Denied, cg.Unavailable, io.ErrUnexpectedEOF} {
		f.fail = err
		data, e := m.ReadDirect(context.Background(), r)
		if len(data) != 0 || !errors.Is(e, err) {
			t.Fatal(data, e)
		}
		var status cg.Status
		if !errors.As(e, &status) || (cg.AfterSourceRead(status) == cg.UseReadThrough) != (err == cg.Unavailable) {
			t.Fatal(e)
		}
	}
	f.fail = nil
	b := &f.mount.Volumes[0]
	b.Source = nil
	if err := m.Reload(f.mount); err == nil {
		t.Fatal("missing source accepted")
	}
	if data, err := m.ReadDirect(context.Background(), r); err != nil || string(data) != "ab" {
		t.Fatal(data, err)
	}
	b.NoDirectIdentity = true
	if err := m.Reload(f.mount); err != nil {
		t.Fatal(err)
	}
	if _, err := m.ReadDirect(context.Background(), r); err != cg.Unavailable {
		t.Fatal(err)
	}
	b.NoDirectIdentity = false
	source := *f.node.Volumes[0].Source
	b.Source = &source
	if err := m.Reload(f.mount); err == nil {
		t.Fatal("accepted node credentials on mount")
	}
	source.identity = f.mount.Self
	source.expires = f.now.Add(time.Second * 30)
	source.get = func(context.Context, string) (io.ReadCloser, error) {
		return io.NopCloser(strings.NewReader("cd")), nil
	}
	if err := m.Reload(f.mount); err != nil {
		t.Fatal(err)
	}
	if data, err := m.ReadDirect(context.Background(), r); err != nil || string(data) != "cd" {
		t.Fatal(data, err)
	}
	m.now = func() time.Time { return source.expires }
	if _, err := m.ReadDirect(context.Background(), r); err != cg.Denied {
		t.Fatal(err)
	}
}

func TestTrustAndCredentialWithdrawal(t *testing.T) {
	f := newFixture(t)
	m, n := policy(t, f.mount), policy(t, f.node)
	old, oldNode := connect(t, n, m, "node-A")
	if old.err != nil || oldNode.err != nil {
		t.Fatal(old.err, oldNode.err)
	}
	replacement := newFixture(t)
	n.Revoke()
	if err := n.Reload(Config{}); err == nil {
		t.Fatal("invalid replacement")
	}
	if err := n.Authorize(old.peer, cg.Request{}); err != cg.Denied {
		t.Fatal(err)
	}
	if err := n.Reload(replacement.node); err != nil {
		t.Fatal(err)
	}
	denied, _ := connect(t, n, m, "node-A")
	if denied.err == nil {
		t.Fatal("accepted retired root")
	}
	if err := m.Reload(replacement.mount); err != nil {
		t.Fatal(err)
	}
	if err := m.CheckNode(oldNode.peer, "node-A"); err != cg.Denied {
		t.Fatal(err)
	}
	server, client := connect(t, n, m, "node-A")
	if server.err != nil || client.err != nil {
		t.Fatal(server.err, client.err)
	}
	if err := m.CheckNode(client.peer, "node-A"); err != nil {
		t.Fatal(err)
	}
}

func TestCachedDispatch(t *testing.T) {
	f := newFixture(t)
	m, n := policy(t, f.mount), policy(t, f.node)
	server, client := connect(t, n, m, "node-A")
	if server.err != nil || client.err != nil {
		t.Fatal(server.err, client.err)
	}
	r := cg.Request{Major: 1, GroupID: "g", Operation: cg.ReadCached, Key: cg.BlockKey{VolumeUUID: [16]byte{1}, SliceID: 17, BlockLength: 2}, Range: cg.BlockRange{Offset: 1, Length: 1}, Deadline: f.now.Add(time.Minute)}
	cached := map[cg.BlockKey]string{r.Key: "ab"}
	hits, loads := 0, 0
	dispatch := func(r cg.Request) ([]byte, error) {
		if err := n.Authorize(server.peer, r); err != nil {
			return nil, err
		}
		switch r.Operation {
		case cg.SubmitLoad:
			loads++
			return nil, nil
		case cg.ReadCached:
			hits++
			block := cached[r.Key]
			return []byte(block[r.Range.Offset : r.Range.Offset+r.Range.Length]), nil
		default:
			return n.ReadForPeer(context.Background(), server.peer, r)
		}
	}
	data, err := dispatch(r)
	if string(data) != "b" || err != nil {
		t.Fatal(data, err)
	}
	r.Key.VolumeUUID[0] = 2
	for _, op := range []cg.Operation{cg.ReadCached, cg.ReadThrough, cg.SubmitLoad} {
		r.Operation = op
		if data, err := dispatch(r); err != cg.Denied || len(data) != 0 {
			t.Fatal(op, data, err)
		}
	}
	if hits != 1 || loads != 0 || len(f.keys) != 0 {
		t.Fatal(hits, loads, f.keys)
	}
}

func TestSourceFallbackBoundary(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		directError           error
		noDirect, allowBackup bool
		wantErr               error
		mountGets, nodeGets   int
	}{
		{"explicitly disabled", nil, true, true, nil, 0, 1},
		{"direct transport unavailable", cg.Unavailable, false, true, nil, 1, 1},
		{"direct permission denied", cg.Denied, false, true, cg.Denied, 1, 0},
		{"backup permission denied", cg.Unavailable, false, false, cg.Denied, 1, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			if tc.noDirect {
				f.mount.Volumes[0].NoDirectIdentity = true
				f.mount.Volumes[0].Source = nil
			}
			if !tc.allowBackup {
				f.node.Grants = f.node.Grants[:1]
			}
			mountGets := 0
			if !tc.noDirect {
				f.mount.Volumes[0].Source.get = func(context.Context, string) (io.ReadCloser, error) { mountGets++; return nil, tc.directError }
			}
			m, n := policy(t, f.mount), policy(t, f.node)
			server, client := connect(t, n, m, "node-A")
			if server.err != nil || client.err != nil {
				t.Fatal(server.err, client.err)
			}
			r := cg.Request{Major: 1, GroupID: "g", Operation: cg.ReadCached, Key: cg.BlockKey{VolumeUUID: [16]byte{1}, SliceID: 1, BlockLength: 2}, Range: cg.BlockRange{Length: 2}, Deadline: f.now.Add(time.Minute)}
			data, err := m.ReadDirect(context.Background(), r)
			var status cg.Status
			if errors.As(err, &status) && cg.AfterSourceRead(status) == cg.UseReadThrough {
				r.Operation = cg.ReadThrough
				data, err = n.ReadForPeer(context.Background(), server.peer, r)
			}
			if !errors.Is(err, tc.wantErr) || mountGets != tc.mountGets || len(f.keys) != tc.nodeGets || (err == nil && string(data) != "ab") || (err != nil && len(data) != 0) {
				t.Fatalf("data=%q err=%v mountGets=%d nodeGets=%d", data, err, mountGets, len(f.keys))
			}
		})
	}
}

type brokenSocket struct{ net.Conn }

func (brokenSocket) Write([]byte) (int, error) {
	return 0, &net.OpError{Op: "write", Net: "tcp", Err: syscall.ECONNRESET}
}

func TestHandshakeTransportFailure(t *testing.T) {
	f := newFixture(t)
	m := policy(t, f.mount)
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	_, _, err := m.Connect(context.Background(), brokenSocket{a}, "cache.test", "node-A")
	if err != cg.Unavailable {
		t.Fatal(err)
	}
}

func TestDirectRange(t *testing.T) {
	f := newFixture(t)
	b := &f.mount.Volumes[0]
	b.Layout.BlockSize = 4 << 20
	b.Layout.MaxSliceSize = 64 << 20
	var transferred int
	b.Source.getRange = func(_ context.Context, name string, span cg.BlockRange, total uint32) ([]byte, error) {
		if total != 4<<20 || span.Offset != 8192 || span.Length != 4096 || name != "clips/chunks/0/0/2_0_4194304" {
			t.Fatal(total, span, name)
		}
		transferred += int(span.Length)
		return bytes.Repeat([]byte{13}, 4096), nil
	}
	p := policy(t, f.mount)
	r := cg.Request{Major: 1, GroupID: "g", Operation: cg.ReadCached, Key: cg.BlockKey{VolumeUUID: b.Layout.UUID, SliceID: 2, BlockLength: 4 << 20}, Range: cg.BlockRange{Offset: 8192, Length: 4096}, Deadline: time.Now().Add(time.Second)}
	data, err := p.ReadDirect(context.Background(), r)
	if err != nil || len(data) != 4096 || data[0] != 13 || transferred != 4096 || len(f.keys) != 0 {
		t.Fatal(len(data), err, transferred)
	}
}

func TestSourceBudgetIsolation(t *testing.T) {
	source := &ReadOnlySource{identity: PeerIdentity{Role: Node}}
	limit := &SourceLimit{MaxInFlight: 1, BytesPerSecond: 1024, BurstBytes: 4}
	if err := source.BindSource(&SourceLimits{Through: limit, Load: limit}, nil); err != nil {
		t.Fatal(err)
	}
	load, through := source.paths["load"], source.paths["through"]
	if source.paths["probe"].sourceBudget != through.sourceBudget {
		t.Fatal("unbudgeted probe")
	}
	if err := load.admit(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer load.finish(nil)
	ctx, stop := context.WithCancel(context.Background())
	stop()
	if err := load.admit(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled waiter: %v", err)
	}
	if err := through.admit(context.Background()); err != nil {
		t.Fatal(err)
	}
	through.finish(nil)
	if load.active.Load() != 1 || through.active.Load() != 0 {
		t.Fatal("capacity leak")
	}
	body := &sourceReader{ctx: ctx, body: strings.NewReader("data"), path: load, remaining: 4}
	if n, err := body.Read(make([]byte, 4)); n != 0 || !errors.Is(err, context.Canceled) {
		t.Fatal(n, err)
	}
}
func TestSourceLimitValidation(t *testing.T) {
	good := &SourceLimit{1, 100, 10}
	for _, limit := range []*SourceLimits{
		{},
		{Through: good},
		{Direct: good, Through: good, Load: good},
		{Through: good, Load: &SourceLimit{1, 0, 1}},
		{Through: &SourceLimit{MaxThroughInFlight + 1, 100, 10}, Load: good},
		{Through: good, Load: &SourceLimit{MaxLoadInFlight + 1, 100, 10}},
	} {
		s := &ReadOnlySource{identity: PeerIdentity{Role: Node}}
		if err := s.BindSource(limit, nil); err != cg.Invalid {
			t.Fatalf("accepted invalid limits: %+v err=%v", limit, err)
		}
	}
	s := &ReadOnlySource{identity: PeerIdentity{Role: Node}}
	if err := s.BindSource(&SourceLimits{
		Through: &SourceLimit{MaxThroughInFlight, 100, 10},
		Load:    &SourceLimit{MaxLoadInFlight, 100, 10},
	}, nil); err != nil {
		t.Fatalf("rejected max valid limits: %v", err)
	}
}
