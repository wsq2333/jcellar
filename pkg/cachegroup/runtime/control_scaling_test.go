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

package runtime

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"math"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
	"github.com/wsq2333/jcellar/pkg/cachegroup/auth"
	"github.com/wsq2333/jcellar/pkg/cachegroup/mds"
	"github.com/wsq2333/jcellar/pkg/cachegroup/node"
)

type testCA struct {
	cert    *x509.Certificate
	key     *ecdsa.PrivateKey
	certPEM []byte
}

func newTestCA(t *testing.T) *testCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().Add(-time.Minute)
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		NotBefore:             now,
		NotAfter:              now.Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return &testCA{
		cert:    cert,
		key:     key,
		certPEM: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
	}
}

func (ca *testCA) issue(t *testing.T, spiffeURI string) (cert *x509.Certificate, certPEM, keyPEM []byte) {
	t.Helper()
	u, err := url.Parse(spiffeURI)
	if err != nil {
		t.Fatal(err)
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().Add(-time.Minute)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		NotBefore:    now,
		NotAfter:     now.Add(time.Hour),
		URIs:         []*url.URL{u},
		IPAddresses:  []net.IP{net.IPv4(127, 0, 0, 1)},
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err = x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	pkcs8, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return cert,
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pkcs8})
}

func (ca *testCA) writeCA(t *testing.T) string {
	t.Helper()
	return save(t, filepath.Join(t.TempDir(), "ca.pem"), ca.certPEM)
}

func (ca *testCA) writeIdentity(t *testing.T, uri string) (certFile, keyFile string) {
	t.Helper()
	_, cPEM, kPEM := ca.issue(t, uri)
	dir := t.TempDir()
	return save(t, filepath.Join(dir, "cert.pem"), cPEM), save(t, filepath.Join(dir, "key.pem"), kPEM)
}

type fakeControlStore struct {
	mu            sync.Mutex
	snap          cg.TopologySnapshot
	lastMutation  mds.Mutation
	snapshotCalls atomic.Int64
}

func (f *fakeControlStore) Snapshot(context.Context) (cg.TopologySnapshot, error) {
	f.snapshotCalls.Add(1)
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.snap, nil
}

func (f *fakeControlStore) Member(context.Context, string) (cg.MemberRecord, uint64, error) {
	return cg.MemberRecord{}, 0, mds.ErrConflict
}

func (f *fakeControlStore) Renew(context.Context, string, uint64, uint64) error {
	return nil
}

func (f *fakeControlStore) Apply(_ context.Context, caller string, m mds.Mutation) (mds.MutationReceipt, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastMutation = m
	f.snap.Revision++
	return mds.MutationReceipt{Caller: caller, Operation: m.Operation, Revision: f.snap.Revision, State: cg.Ready}, nil
}

func (f *fakeControlStore) Run(ctx context.Context, _ time.Duration) error {
	<-ctx.Done()
	return ctx.Err()
}

func withTLS(r *http.Request, leaf *x509.Certificate) *http.Request {
	r.TLS = &tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{leaf}}}
	return r
}

func TestWatchHubBroadcastLatency(t *testing.T) {
	ca := newTestCA(t)
	mountLeaf, _, _ := ca.issue(t, "spiffe://train/mount/m1")
	fake := &fakeControlStore{
		snap: cg.TopologySnapshot{Major: cg.ProtocolMajor, GroupID: "g", RingSpec: cg.RingSpecV1, Revision: 1},
	}
	wl := newWatchLeader(fake)
	wl.hub.publish(fake.snap)

	c := Config{Group: "g", Domain: "train", Mounts: []string{"m1"}}
	h := c.handler(wl)

	const watchers = 500
	var started, finished sync.WaitGroup
	started.Add(watchers)
	finished.Add(watchers)
	errCh := make(chan error, watchers)

	for range watchers {
		go func() {
			defer finished.Done()
			req := httptest.NewRequest(http.MethodGet, "/v1/topology?group=g&revision=1&watch=true", nil)
			req = withTLS(req, mountLeaf)
			rec := httptest.NewRecorder()
			started.Done()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				errCh <- fmt.Errorf("status=%d", rec.Code)
				return
			}
			var got cg.TopologySnapshot
			if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
				errCh <- err
				return
			}
			if got.Revision != 2 {
				errCh <- fmt.Errorf("got revision %d, want 2", got.Revision)
			}
		}()
	}

	started.Wait()
	// Wait long enough to confirm zero periodic DB polling while blocked.
	time.Sleep(80 * time.Millisecond)
	if calls := fake.snapshotCalls.Load(); calls != 0 {
		t.Fatalf("expected 0 Snapshot() calls while %d watchers wait, got %d", watchers, calls)
	}

	start := time.Now()
	_, err := wl.Apply(context.Background(), "spiffe://train/node/n1", mds.Mutation{
		Operation: mds.Register, NodeID: "n1", Address: "127.0.0.1:9444", Weight: 1, Generation: 1, RequestID: "r1", Deadline: time.Now().Add(time.Minute),
	})
	if err != nil {
		t.Fatal(err)
	}
	finished.Wait()
	elapsed := time.Since(start)
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
	if elapsed > 50*time.Millisecond {
		t.Fatalf("500 watchers woke in %v (want <= 50ms)", elapsed)
	}
	// Apply triggers exactly 1 refresh Snapshot() shared by all 500 watchers.
	if calls := fake.snapshotCalls.Load(); calls != 1 {
		t.Fatalf("expected exactly 1 Snapshot() call on Apply, got %d", calls)
	}
}

func TestNodeMetaWeightAndFaultDomain(t *testing.T) {
	ca := newTestCA(t)
	node1Leaf, _, _ := ca.issue(t, "spiffe://train/node/n1")
	node2Leaf, _, _ := ca.issue(t, "spiffe://train/node/n2")

	c := Config{
		Group:  "g",
		Domain: "train",
		Nodes: map[string]string{
			"n1": "10.0.0.1:9444",
			"n2": "10.0.0.2:9444",
		},
		NodeMeta: map[string]NodeSpec{
			"n1": {Address: "10.0.1.1:9444", Weight: 4, FaultDomain: "az-b"},
		},
	}

	// Verify memberMutation honors NodeMeta and falls back to Nodes.
	hb := heartbeat{Group: "g", Generation: 2, Operation: mds.Register, RequestID: "req-1", Deadline: time.Now().UTC().Add(time.Minute)}
	m1, err := c.memberMutation("spiffe://train/node/n1", hb)
	if err != nil || m1.Address != "10.0.1.1:9444" || m1.Weight != 4 || m1.FaultDomain != "az-b" {
		t.Fatalf("unexpected n1 mutation: %+v err=%v", m1, err)
	}
	m2, err := c.memberMutation("spiffe://train/node/n2", hb)
	if err != nil || m2.Address != "10.0.0.2:9444" || m2.Weight != 1 || m2.FaultDomain != "" {
		t.Fatalf("unexpected n2 mutation: %+v err=%v", m2, err)
	}

	fake := &fakeControlStore{
		snap: cg.TopologySnapshot{Major: cg.ProtocolMajor, GroupID: "g", RingSpec: cg.RingSpecV2, Revision: 1},
	}
	h := c.handler(fake)

	// Spoofing Weight or FaultDomain in heartbeat body must be rejected (400).
	spoof := `{"Group":"g","Generation":2,"Operation":"register","RequestID":"req-s","Deadline":"2030-01-01T00:00:00Z","Weight":999,"FaultDomain":"evil"}`
	req := httptest.NewRequest(http.MethodPost, "/v1/member", bytes.NewBufferString(spoof))
	req = withTLS(req, node1Leaf)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("spoofed heartbeat status=%d, want 400", rec.Code)
	}

	// Trusted heartbeat from n1 passes NodeMeta values to store.Apply.
	body, _ := json.Marshal(hb)
	req = httptest.NewRequest(http.MethodPost, "/v1/member", bytes.NewReader(body))
	req = withTLS(req, node1Leaf)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("n1 heartbeat status=%d, want 204", rec.Code)
	}
	if fake.lastMutation.Weight != 4 || fake.lastMutation.FaultDomain != "az-b" || fake.lastMutation.Address != "10.0.1.1:9444" {
		t.Fatalf("unexpected applied mutation: %+v", fake.lastMutation)
	}

	// Fallback heartbeat from n2 passes Weight=1, FaultDomain="".
	req = httptest.NewRequest(http.MethodPost, "/v1/member", bytes.NewReader(body))
	req = withTLS(req, node2Leaf)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("n2 heartbeat status=%d, want 204", rec.Code)
	}
	if fake.lastMutation.Weight != 1 || fake.lastMutation.FaultDomain != "" || fake.lastMutation.Address != "10.0.0.2:9444" {
		t.Fatalf("unexpected n2 applied mutation: %+v", fake.lastMutation)
	}
}

func TestHAFlexiblePeerCountAndTiming(t *testing.T) {
	ca := newTestCA(t)
	caFile := ca.writeCA(t)

	for _, count := range []int{1, 3, 5} {
		peers := map[string]string{}
		for i := range count {
			peers[fmt.Sprintf("mds-%d", i)] = fmt.Sprintf("127.0.0.1:%d", 19000+i)
		}
		certFile, keyFile := ca.writeIdentity(t, "spiffe://train/mds-peer/g/mds-0")
		c := Config{
			Group:  "g",
			Domain: "train",
			HA: &HAConfig{
				ID:       "mds-0",
				Listen:   "127.0.0.1:0",
				CertFile: certFile,
				KeyFile:  keyFile,
				CAFile:   caFile,
				Peers:    peers,
			},
		}
		p, err := newPeerNetwork(c)
		if err != nil {
			t.Fatalf("count=%d unexpected error: %v", count, err)
		}
		c.RingSpec = cg.RingSpecV1
		c.Timing.RenewIntervalSeconds = 2
		if q, err := newPeerNetwork(c); err != nil || q.digest != p.digest {
			t.Fatal("explicit defaults", err)
		}
		c.Timing.RenewIntervalSeconds = 3
		if q, err := newPeerNetwork(c); err != nil || q.digest == p.digest {
			t.Fatal("different HA timing accepted", err)
		}
	}

	// Empty peer map must still be rejected.
	certFile, keyFile := ca.writeIdentity(t, "spiffe://train/mds-peer/g/mds-0")
	if _, err := newPeerNetwork(Config{
		Group:  "g",
		Domain: "train",
		HA:     &HAConfig{ID: "mds-0", Listen: "127.0.0.1:0", CertFile: certFile, KeyFile: keyFile, CAFile: caFile},
	}); err == nil {
		t.Fatal("expected error for empty HA Peers")
	}

	// Default timing.
	cfg, renew, elec, err := (Config{Group: "g"}).mdsTiming()
	if err != nil || cfg.Lease != 15*time.Second || cfg.TakeoverWindow != 6*time.Second || cfg.RetryWindow != 30*time.Second || renew != 2*time.Second || elec != 11*time.Second || cfg.RingSpec != cg.RingSpecV1 {
		t.Fatalf("unexpected defaults: %+v renew=%v elec=%v err=%v", cfg, renew, elec, err)
	}

	// Custom timing + RingSpecV2.
	custom := Config{
		Group:    "g",
		RingSpec: cg.RingSpecV2,
		Timing: TimingConfig{
			LeaseSeconds:           30,
			TakeoverWindowSeconds:  10,
			RetryWindowSeconds:     60,
			RenewIntervalSeconds:   3,
			ElectionTimeoutSeconds: 20,
		},
	}
	cfg, renew, elec, err = custom.mdsTiming()
	if err != nil || cfg.Lease != 30*time.Second || cfg.TakeoverWindow != 10*time.Second || cfg.RetryWindow != 60*time.Second || renew != 3*time.Second || elec != 20*time.Second || cfg.RingSpec != cg.RingSpecV2 {
		t.Fatalf("unexpected custom timing: %+v renew=%v elec=%v err=%v", cfg, renew, elec, err)
	}

	// Invalid timing combinations.
	for _, bad := range []Config{
		{Timing: TimingConfig{LeaseSeconds: 11}},
		{Timing: TimingConfig{RetryWindowSeconds: 21}},
		{Timing: TimingConfig{RenewIntervalSeconds: 4, TakeoverWindowSeconds: 7}},
		{Timing: TimingConfig{RenewIntervalSeconds: 12, TakeoverWindowSeconds: 24, LeaseSeconds: 12}},
		{Timing: TimingConfig{LeaseSeconds: math.MaxInt}},
		{Timing: TimingConfig{TakeoverWindowSeconds: math.MaxInt}},
		{Group: "g", RingSpec: "invalid-spec"},
		{Group: "g", Timing: TimingConfig{TakeoverWindowSeconds: 5, RenewIntervalSeconds: 5}},
		{Group: "g", Timing: TimingConfig{TakeoverWindowSeconds: 6, ElectionTimeoutSeconds: 6}},
		{Group: "g", Timing: TimingConfig{LeaseSeconds: -1}},
	} {
		if _, _, _, err := bad.mdsTiming(); err == nil {
			t.Fatalf("expected error for invalid timing config: %+v", bad)
		}
	}
}

func TestProbeInspectMany(t *testing.T) {
	ca := newTestCA(t)
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM(ca.certPEM)

	_, nodeCertPEM, nodeKeyPEM := ca.issue(t, "spiffe://train/node/n1")
	_, mountCertPEM, mountKeyPEM := ca.issue(t, "spiffe://train/mount/m1")
	layout := cg.VolumeLayout{UUID: [16]byte{1, 2, 3, 4}, BlockSize: 64 << 10, MaxSliceSize: 64 << 20}
	nodeSelf := auth.PeerIdentity{Domain: "train", Role: auth.Node, ID: "n1"}
	src, err := auth.OSSSource(auth.OSSConfig{
		Identity:  nodeSelf,
		Bucket:    "infra",
		Volume:    "vol1",
		Endpoint:  "https://oss.example",
		Region:    "test-region",
		AccessKey: "ak",
		SecretKey: "sk",
	})
	if err != nil {
		t.Fatal(err)
	}
	nodeBinding := auth.VolumeBinding{Layout: layout, Bucket: "infra", Name: "vol1", Compression: "none", Source: src}
	mountBinding := auth.VolumeBinding{Layout: layout, Bucket: "infra", Name: "vol1", Compression: "none", NoDirectIdentity: true}

	nodePolicy, err := auth.New(auth.Config{
		Self:    nodeSelf,
		CertPEM: nodeCertPEM,
		KeyPEM:  nodeKeyPEM,
		Roots:   roots,
		Volumes: []auth.VolumeBinding{nodeBinding},
		Grants: []auth.Grant{{
			Subject:   auth.PeerIdentity{Domain: "train", Role: auth.Mount, ID: "m1"},
			Group:     "g",
			Volume:    layout.UUID,
			Operation: cg.ReadCached,
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer nodePolicy.Revoke()

	mountPolicy, err := auth.New(auth.Config{
		Self:    auth.PeerIdentity{Domain: "train", Role: auth.Mount, ID: "m1"},
		CertPEM: mountCertPEM,
		KeyPEM:  mountKeyPEM,
		Roots:   roots,
		Volumes: []auth.VolumeBinding{mountBinding},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mountPolicy.Revoke()

	n, err := node.Open(node.Config{
		Directory:         t.TempDir(),
		DiskBytes:         16 << 20,
		WorkBytes:         8 << 20,
		BackgroundBytes:   4 << 20,
		MaxJobs:           4,
		BackgroundJobs:    2,
		BackgroundWorkers: 1,
		MaxWaiters:        16,
		MaxRequests:       32,
		WorkTimeout:       5 * time.Second,
	}, nodePolicy)
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = n.Serve(ctx, ln) }()

	member := cg.RoutingMember{NodeID: "n1", Address: ln.Addr().String(), Weight: 2, Generation: 1, FaultDomain: "az-a"}
	snap := cg.TopologySnapshot{Major: cg.ProtocolMajor, GroupID: "g", RingSpec: cg.RingSpecV2, Revision: 1, Members: []cg.RoutingMember{member}}
	view, st := (cg.SnapshotView{}).Update(snap, "g", cg.RingSpecV2)
	if st != cg.OK {
		t.Fatal(st)
	}
	ring, st := cg.BuildRing(view)
	if st != cg.OK {
		t.Fatal(st)
	}
	pool, err := node.NewPool(mountPolicy, 8)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	p := &Probe{pool: pool, policy: mountPolicy, ring: ring, ringSpec: cg.RingSpecV2, layout: layout, snapshot: snap}
	targets := make([]ProbeTarget, 12)
	for i := range targets {
		targets[i] = ProbeTarget{Key: cg.BlockKey{VolumeUUID: layout.UUID, SliceID: uint64(i + 1), BlockLength: 4096}}
	}
	results := p.InspectMany(ctx, targets, 4)
	if len(results) != len(targets) {
		t.Fatalf("got %d results, want %d", len(results), len(targets))
	}
	for i, res := range results {
		if res.Key != targets[i].Key || res.NodeID != "n1" || res.Status != cg.Miss {
			t.Fatalf("result[%d]=%+v, want node=n1 status=Miss", i, res)
		}
	}

	// Empty slice returns empty without panic.
	if got := p.InspectMany(ctx, nil, 0); len(got) != 0 {
		t.Fatalf("expected empty results, got %d", len(got))
	}

	// Pre-canceled context returns Canceled statuses cleanly.
	canceled, stop := context.WithCancel(context.Background())
	stop()
	got := p.InspectMany(canceled, targets[:3], 1)
	for i, res := range got {
		if res.Status != cg.Canceled {
			t.Fatalf("canceled result[%d]=%+v, want Canceled", i, res)
		}
	}
}

type fencedRefresh struct {
	*fakeControlStore
	calls   atomic.Int32
	entered chan struct{}
	exit    chan struct{}
}

func (f *fencedRefresh) Snapshot(ctx context.Context) (cg.TopologySnapshot, error) {
	if f.calls.Add(1) == 1 {
		return cg.TopologySnapshot{Revision: 1}, nil
	}
	if f.calls.Load() == 2 {
		close(f.entered)
	}
	<-ctx.Done()
	return cg.TopologySnapshot{}, ctx.Err()
}
func (f *fencedRefresh) Run(ctx context.Context, _ time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-f.exit:
		return mds.ErrFenced
	}
}
func TestWatchLeaderFencedDuringRefresh(t *testing.T) {
	f := &fencedRefresh{entered: make(chan struct{}), exit: make(chan struct{})}
	w := newWatchLeader(f)
	done := make(chan error, 1)
	go func() { done <- w.Run(t.Context(), 50*time.Millisecond) }()
	select {
	case <-f.entered:
	case <-time.After(time.Second):
		t.Fatal("no refresh")
	}
	_, ch, _ := w.waitState()
	close(f.exit)
	select {
	case err := <-done:
		if err != mds.ErrFenced {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("Run blocked on parent")
	}
	select {
	case <-ch:
	default:
		t.Fatal("watcher blocked")
	}
	w.hub.publish(cg.TopologySnapshot{Revision: 2})
	if _, _, err := w.waitState(); err != cg.Unavailable {
		t.Fatal(err)
	}
}

func TestMDSProtocolAndTimingContract(t *testing.T) {
	for _, c := range []Config{{TiKVSharded: true, RedisURLFile: "redis"}, {RingSpec: cg.RingSpecV2, RedisURLFile: "redis"}, {PDEndpoints: []string{"pd"}, RingSpec: cg.RingSpecV2}} {
		if err := c.ServeMDS(t.Context()); err != cg.Invalid && err != cg.Unsupported {
			t.Fatal(err)
		}
	}
	a, _, _, _ := (Config{}).mdsTiming()
	c := Config{Timing: TimingConfig{LeaseSeconds: 15, TakeoverWindowSeconds: 6, RetryWindowSeconds: 30, RenewIntervalSeconds: 2, ElectionTimeoutSeconds: 11}, RingSpec: cg.RingSpecV1}
	b, _, _, err := c.mdsTiming()
	if err != nil || a != b {
		t.Fatal(a, b, err)
	}
	c.Timing.ElectionTimeoutSeconds++
	b, _, _, err = c.mdsTiming()
	if err != nil || a.TimingDigest() == b.TimingDigest() {
		t.Fatal(b, err)
	}
	c.Timing.LeaseSeconds = 12
	c.Timing.RetryWindowSeconds = 22
	if _, _, _, err = c.mdsTiming(); err != nil {
		t.Fatal(err)
	}
}

func TestFencedSingleMDSClosesListener(t *testing.T) {
	cfg := Config{Listen: freeAddress(t)}
	f := &fencedRefresh{entered: make(chan struct{}), exit: make(chan struct{})}
	result := make(chan error, 1)
	go func() { result <- cfg.serveLeader(t.Context(), credentials{}, f, 20*time.Millisecond) }()
	select {
	case <-f.entered:
	case err := <-result:
		t.Fatal(err)
	case <-time.After(time.Second):
		t.Fatal("no refresh")
	}
	close(f.exit)
	select {
	case err := <-result:
		if err != mds.ErrFenced {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("listener held by failed leader")
	}
	ln, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		t.Fatal(err)
	}
	ln.Close()
}
