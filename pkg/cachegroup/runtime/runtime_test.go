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

package runtime

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	meta "github.com/wsq2333/jcellar/pkg/adapter/juicefs"
	object "github.com/wsq2333/jcellar/pkg/adapter/juicefs"
	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
	"github.com/wsq2333/jcellar/pkg/cachegroup/auth"
	"github.com/wsq2333/jcellar/pkg/cachegroup/client"
	"github.com/wsq2333/jcellar/pkg/cachegroup/mds"
	"gopkg.in/yaml.v3"
)

func save(t *testing.T, path string, data []byte) string {
	t.Helper()
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	return path
}
func jsonFile(t *testing.T, path string, value any) string {
	t.Helper()
	v, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return save(t, path, v)
}
func freeAddress(t *testing.T) string {
	t.Helper()
	l, e := net.Listen("tcp", "127.0.0.1:0")
	if e != nil {
		t.Fatal(e)
	}
	defer l.Close()
	return l.Addr().String()
}

func TestSingleNodeRead(t *testing.T) {
	if _, e := exec.LookPath("redis-server"); e != nil {
		t.Skip("redis-server required")
	}
	if dir := os.Getenv("JUICEFS_T10_TEST_CHILD"); dir != "" {
		runSingleNode(t, dir)
		return
	}
	dir := t.TempDir()
	var direct, loads atomic.Int32
	// Separate source identities let the test suspend only the background GET.
	source := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" || !strings.HasPrefix(r.URL.Path, "/infra/clips/chunks/") {
			http.NotFound(w, r)
			return
		}
		switch {
		case strings.Contains(r.Header.Get("Authorization"), "Credential=mount-key/"):
			if r.Header.Get("Range") != "bytes=1-2" {
				t.Errorf("unexpected range %q", r.Header.Get("Range"))
				w.WriteHeader(400)
				return
			}
			direct.Add(1)
			if strings.HasSuffix(r.URL.Path, "/14_0_4") {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			if strings.HasSuffix(r.URL.Path, "/13_0_4") {
				// A connected but silent mount source must leave time for node GET.
				select {
				case <-r.Context().Done():
				case <-time.After(3 * time.Second):
					t.Error("mount source was not canceled")
				}
				return
			}
			w.Header().Set("Content-Range", "bytes 1-2/4")
			w.Header().Set("Content-Length", "2")
			w.WriteHeader(206)
			_, _ = w.Write([]byte("bc"))
		case strings.Contains(r.Header.Get("Authorization"), "Credential=node-key/"):
			loads.Add(1)
			for {
				if _, e := os.Stat(filepath.Join(dir, "unpause")); e == nil {
					break
				}
				select {
				case <-r.Context().Done():
					return
				case <-time.After(10 * time.Millisecond):
				}
			}
			w.Header().Set("Content-Length", "4")
			_, _ = w.Write([]byte("abcd"))
		default:
			w.WriteHeader(403)
		}
	}))
	defer source.Close()
	ca := save(t, filepath.Join(dir, "source.pem"), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: source.Certificate().Raw}))
	// The OSS SDK uses process-level system roots. Isolate its trust store.
	proc := exec.Command(os.Args[0], "-test.run=^TestSingleNodeRead$", "-test.v")
	proc.Env = append(os.Environ(), "JUICEFS_T10_TEST_CHILD="+dir, "JUICEFS_T10_SOURCE="+source.URL, "SSL_CERT_FILE="+ca)
	if out, e := proc.CombinedOutput(); e != nil {
		t.Fatalf("child: %v\n%s", e, out)
	}
	if direct.Load() != 3 || loads.Load() != 3 {
		t.Fatalf("mount GETs %d, node GETs %d", direct.Load(), loads.Load())
	}
}

func controlFixture(t *testing.T, ctx context.Context, dir string) (Config, func(string, string) Config) {
	t.Helper()
	redisAddr := freeAddress(t)
	_, port, _ := net.SplitHostPort(redisAddr)
	redis := exec.CommandContext(ctx, "redis-server", "--bind", "127.0.0.1", "--port", port, "--save", "", "--appendonly", "no", "--dir", dir)
	if e := redis.Start(); e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { _ = redis.Process.Kill(); _ = redis.Wait() })
	for {
		c, e := net.DialTimeout("tcp", redisAddr, 50*time.Millisecond)
		if e == nil {
			_ = c.Close()
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
	m, identity := identityFixture(t, dir, "clips")
	m.RedisURLFile = save(t, filepath.Join(dir, "redis"), []byte("redis://"+redisAddr))
	return m, identity
}

func identityFixture(t *testing.T, dir, group string) (Config, func(string, string) Config) {
	t.Helper()
	nodeAddr, mdsAddr := freeAddress(t), freeAddress(t)
	base := Config{Group: group, VolumeUUID: "10000000-0000-4000-8000-000000000001", Domain: "train", ControlURL: "https://" + mdsAddr, Mounts: []string{"a", "b"}, Nodes: map[string]string{"n": nodeAddr}}
	// One temporary CA, distinct role certificates and client-auth on node heartbeats.
	key, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	ca := &x509.Certificate{SerialNumber: big.NewInt(1), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour)}
	der, e := x509.CreateCertificate(rand.Reader, ca, ca, &key.PublicKey, key)
	if e != nil {
		t.Fatal(e)
	}
	base.CAFile = save(t, filepath.Join(dir, "group.pem"), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
	identity := func(role, id string) Config {
		k, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		u, _ := url.Parse("spiffe://train/" + role + "/" + id)
		c := &x509.Certificate{SerialNumber: big.NewInt(time.Now().UnixNano()), URIs: []*url.URL{u}, IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}, NotBefore: ca.NotBefore, NotAfter: ca.NotAfter, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth}}
		der, e := x509.CreateCertificate(rand.Reader, c, ca, &k.PublicKey, key)
		if e != nil {
			t.Fatal(e)
		}
		priv, e := x509.MarshalECPrivateKey(k)
		if e != nil {
			t.Fatal(e)
		}
		cfg := base
		cfg.ID = id
		cfg.CertFile = save(t, filepath.Join(dir, id+".pem"), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
		cfg.KeyFile = save(t, filepath.Join(dir, id+".key"), pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: priv}))
		return cfg
	}
	m := identity("mds", group)
	m.Listen = mdsAddr
	return m, identity
}

func runSingleNode(t *testing.T, dir string) {
	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
	defer cancel()
	m, identity := controlFixture(t, ctx, dir)
	f := meta.Format{Name: "clips", UUID: "10000000-0000-4000-8000-000000000001", Bucket: "infra", Storage: "oss", BlockSize: 4, Compression: "none", Tiers: object.NewTiers("")}
	ossConf := func(id, endpoint string) string {
		return jsonFile(t, filepath.Join(dir, id+".json"), auth.OSSConfig{Bucket: "infra", Volume: "clips", Endpoint: endpoint, Region: "test-region", AccessKey: id, SecretKey: "local-test-only"})
	}
	n := identity("node", "n")
	n.Listen = m.Nodes["n"]
	n.FormatFile = jsonFile(t, filepath.Join(dir, "format"), f)
	n.OSSFile = ossConf("node-key", os.Getenv("JUICEFS_T10_SOURCE"))
	n.Directory = dir
	n.DiskBytes = 1 << 20
	done := make(chan error, 2)
	go func() { done <- m.ServeMDS(ctx) }()
	go func() { done <- n.ServeNode(ctx) }()
	defer func() {
		cancel()
		for i := 0; i < 2; i++ {
			select {
			case <-done:
			case <-time.After(4 * time.Second):
				t.Error("service failed to stop")
			}
		}
	}()
	mount := func(id, endpoint string) (*client.Reader, func()) {
		c := identity("mount", id)
		c.OSSFile = ossConf("mount-key", endpoint)
		p := jsonFile(t, filepath.Join(dir, "mount-"+id), c)
		r, close, e := StartMount(ctx, p, &f)
		if e != nil {
			t.Fatal(e)
		}
		return r, close
	}
	read := func(r *client.Reader, id uint64) {
		t.Helper()
		buf := make([]byte, 2)
		n, e := r.ReadMapping(ctx, cg.SliceMapping{ID: id, Size: 4, Length: 4}, 1, buf)
		if e != nil || n != 2 || string(buf) != "bc" {
			t.Fatal("slice", id, n, e, string(buf))
		}
	}
	a, closeA := mount("a", os.Getenv("JUICEFS_T10_SOURCE"))
	defer closeA()
	keyBlock := cg.BlockKey{VolumeUUID: a.Layout.UUID, SliceID: 11, BlockLength: 4}
	for {
		if _, ok := a.Topology.Current().Owner(keyBlock); ok {
			break
		}
		select {
		case e := <-done:
			done <- e
			t.Fatal("service stopped", e)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
	read(a, 11) // Must finish before the node is allowed to fetch bytes.
	save(t, filepath.Join(dir, "unpause"), nil)
	for {
		v := a.Topology.Current()
		owner, _ := v.Owner(keyBlock)
		q := cg.Request{Major: cg.ProtocolMajor, Operation: cg.ReadCached, GroupID: "clips", Key: keyBlock, Range: cg.BlockRange{Length: 4}, SeenRevision: v.Revision(), Deadline: time.Now().Add(time.Second)}
		if reply := a.RPC.Call(ctx, owner, q); reply.Status == cg.Data {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("load never published")
		case <-time.After(20 * time.Millisecond):
		}
	}
	a.Timeout, a.Attempt = 2*time.Second, 250*time.Millisecond
	read(a, 13) // Direct range stalls, node GET returns the full block.
	if n, err := a.ReadMapping(ctx, cg.SliceMapping{ID: 14, Size: 4, Length: 4}, 1, make([]byte, 2)); n != 0 || !errors.Is(err, cg.Denied) {
		t.Fatal("explicit mount source denial", n, err)
	}
	closeA()
	b, closeB := mount("b", "https://"+freeAddress(t))
	defer closeB()
	read(b, 11) // New identity and pool, cached block; mount source is unreachable.
	read(b, 12) // Cold block with only the node source reachable.
	wrong := identity("mount", "outsider")
	k, e := wrong.credentials()
	if e != nil {
		t.Fatal(e)
	}
	ctl, e := wrong.control(k)
	if e != nil {
		t.Fatal(e)
	}
	defer ctl.http.CloseIdleConnections()
	if _, e := ctl.Fetch(ctx, "clips", 0); !errors.Is(e, cg.Denied) {
		t.Fatal("unauthorized topology", e)
	}
	if e := ctl.send(ctx, heartbeat{Group: "clips", Generation: 1, Operation: "renew", Seq: 1}); !errors.Is(e, cg.Denied) {
		t.Fatal("unauthorized membership", e)
	}
}

func TestGenerationSurvivesRestart(t *testing.T) {
	d := t.TempDir()
	a, e := nextGeneration(d)
	if e != nil {
		t.Fatal(e)
	}
	ahead := a + uint64(time.Hour)
	save(t, filepath.Join(d, "juicefs-cachegroup-generation"), []byte(strconv.FormatUint(ahead, 10)))
	b, e := nextGeneration(d)
	if e != nil || b <= ahead {
		t.Fatal(a, b, e)
	}
}

func TestTopologyAddress(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(cg.TopologySnapshot{Major: 1, GroupID: "g", Revision: 2, RingSpec: cg.RingSpecV1, Members: []cg.RoutingMember{{NodeID: "n", Address: "cache-a", Generation: 1, Weight: 1}}})
	}))
	defer srv.Close()
	ctl := controlClient{url: srv.URL, group: "g", http: srv.Client()}
	for _, watch := range []bool{false, true} {
		if _, err := ctl.snapshot(context.Background(), "g", 1, watch); err != cg.Invalid {
			t.Errorf("watch=%v err=%v", watch, err)
		}
	}
}

// The replacement cannot listen until the previous writer stops renewing.
func TestSingleMDSRollout(t *testing.T) {
	raw, err := os.ReadFile("../../../deploy/csi/cache-group/backend.yaml.tmpl")
	if err != nil {
		t.Fatal(err)
	}
	rendered := os.Expand(string(raw), func(string) string { return "fixture" })
	decoder := yaml.NewDecoder(strings.NewReader(rendered))
	for {
		var obj struct {
			Kind     string
			Metadata struct{ Name string }
			Spec     struct {
				Replicas int
				Strategy struct {
					Type          string
					RollingUpdate struct {
						MaxSurge       *int `yaml:"maxSurge"`
						MaxUnavailable *int `yaml:"maxUnavailable"`
					} `yaml:"rollingUpdate"`
				}
				Template struct {
					Spec struct {
						Containers []struct {
							ReadinessProbe struct {
								TCPSocket struct{ Port int } `yaml:"tcpSocket"`
							} `yaml:"readinessProbe"`
						}
					}
				}
			}
		}
		if err := decoder.Decode(&obj); err != nil {
			t.Fatal("missing t10-mds deployment", err)
		}
		if obj.Kind != "Deployment" || obj.Metadata.Name != "t10-mds" {
			continue
		}
		spec := obj.Spec
		rolling := spec.Strategy.RollingUpdate
		if spec.Replicas != 1 || spec.Strategy.Type != "RollingUpdate" || rolling.MaxSurge == nil || *rolling.MaxSurge != 0 || rolling.MaxUnavailable == nil || *rolling.MaxUnavailable != 1 {
			t.Fatal("single writer must be allowed to exit before the replacement is ready")
		}
		if len(spec.Template.Spec.Containers) != 1 || spec.Template.Spec.Containers[0].ReadinessProbe.TCPSocket.Port != 9443 {
			t.Fatal("expected post-takeover port probe")
		}
		return
	}
}

func TestSingleMDSTakeover(t *testing.T) {
	if _, err := exec.LookPath("redis-server"); err != nil {
		t.Skip("redis-server required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	m, identity := controlFixture(t, ctx, t.TempDir())
	clientFor := func(role, id string) *controlClient {
		c := identity(role, id)
		k, err := c.credentials()
		if err != nil {
			t.Fatal(err)
		}
		ctl, err := c.control(k)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(ctl.http.CloseIdleConnections)
		return ctl
	}
	mount, node := clientFor("mount", "a"), clientFor("node", "n")
	start := func() func() {
		child, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- m.ServeMDS(child) }()
		return func() {
			stop()
			select {
			case err := <-done:
				if !errors.Is(err, context.Canceled) && !errors.Is(err, http.ErrServerClosed) {
					t.Errorf("MDS exit: %v", err)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("MDS stop timed out")
			}
		}
	}
	waitReady := func() cg.TopologySnapshot {
		for {
			snap, err := mount.Fetch(ctx, m.Group, 0)
			if err == nil {
				return snap
			}
			select {
			case <-ctx.Done():
				t.Fatal("control endpoint did not recover", err)
			case <-time.After(25 * time.Millisecond):
			}
		}
	}
	stopOld := start()
	waitReady()
	for _, op := range []mds.Operation{mds.Register, mds.MarkReady} {
		h := heartbeat{Operation: op, Group: m.Group, Generation: 1, RequestID: string(op), Deadline: time.Now().Add(10 * time.Second)}
		if err := node.send(ctx, h); err != nil {
			t.Fatal(err)
		}
	}
	before := waitReady()
	if len(before.Members) != 1 {
		t.Fatal(before)
	}
	stopOld()
	// Match the single-replica update order. No old leader is available to
	// block recovery, and the successor must not expose a premature probe.
	stopNew := start()
	defer stopNew()
	time.Sleep(200 * time.Millisecond)
	if c, err := net.DialTimeout("tcp", m.Listen, time.Second); err == nil {
		_ = c.Close()
		t.Fatal("control port ready before takeover")
	}
	after := waitReady()
	if !reflect.DeepEqual(before, after) {
		t.Fatal("snapshot changed", before, after)
	}
	if err := node.send(ctx, heartbeat{Group: m.Group, Operation: "renew", Generation: 1, Seq: 1}); err != nil {
		t.Fatal(err)
	}
}

func TestLifecycleMarkerAndForwardedIdentity(t *testing.T) {
	c := Config{Group: "g", Domain: "train", ID: "n1", Directory: t.TempDir(), Nodes: map[string]string{"n1": "n1.example:9444"}}
	h := heartbeat{Group: "g", Generation: 4, Operation: mds.Drain, RequestID: "same", Deadline: time.Now().UTC().Add(time.Second)}
	if err := c.persistDrain(h); err != nil {
		t.Fatal(err)
	}
	var marker drainMarker
	if err := readConfig(markerPath(c.Directory), &marker); err != nil || marker.Request != h || marker.ID != c.ID {
		t.Fatal(marker, err)
	}
	for _, caller := range []string{"spiffe://train/mount/n1", "spiffe://other/node/n1", "spiffe://train/node/n2"} {
		if _, err := c.memberMutation(caller, h); err != cg.Denied {
			t.Fatal(caller, err)
		}
	}
	m, err := c.memberMutation("spiffe://train/node/n1", h)
	if err != nil || m.Generation != 4 || m.RequestID != h.RequestID || m.Operation != mds.Drain || m.Address != c.Nodes["n1"] {
		t.Fatal(m, err)
	}
}
func TestSourceMetricsPaths(t *testing.T) {
	reg, r := newMetrics()
	o := observe(context.Background(), r, nil, nil, nil)
	o.Reselect()
	data, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, metric := range data {
		if metric.GetName() == "cachegroup_reselect_total" && metric.Metric[0].GetCounter().GetValue() == 1 {
			return
		}
	}
	t.Fatal("reselection not visible")
}

func TestRedisMountProbe(t *testing.T) {
	if _, err := exec.LookPath("redis-server"); err != nil {
		t.Skip("requires redis-server")
	}
	testMountProbe(t, nil, false, cg.RingSpecV1)
}

func testMountProbe(t *testing.T, pd []string, sharded bool, spec string) {
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	dir := t.TempDir()
	var m Config
	var identity func(string, string) Config
	if len(pd) == 0 {
		m, identity = controlFixture(t, ctx, dir)
	} else {
		m, identity = identityFixture(t, dir, "group-"+strconv.FormatInt(time.Now().UnixNano(), 10))
		m.PDEndpoints = pd
	}
	m.RingSpec = spec
	m.TiKVSharded = sharded
	done := make(chan error, 1)
	go func() { done <- m.ServeMDS(ctx) }()
	defer func() {
		cancel()
		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) && !errors.Is(err, http.ErrServerClosed) {
				t.Error("MDS stopped", err)
			}
		case <-time.After(4 * time.Second):
			t.Error("MDS failed to stop")
		}
	}()
	f := meta.Format{Name: "clips", UUID: m.VolumeUUID, Bucket: "infra", Storage: "oss", BlockSize: 4, Compression: "none", Tiers: object.NewTiers("")}
	mount := identity("mount", "a")
	mount.RingSpec = spec
	reader, closeMount, err := StartMount(ctx, jsonFile(t, filepath.Join(dir, "mount.json"), mount), &f)
	if err != nil {
		t.Fatal(err)
	}
	defer closeMount()
	node := identity("node", "n")
	k, err := node.credentials()
	if err != nil {
		t.Fatal(err)
	}
	ctl, err := node.control(k)
	if err != nil {
		t.Fatal(err)
	}
	defer ctl.http.CloseIdleConnections()
	for _, op := range []mds.Operation{mds.Register, mds.MarkReady} {
		if err = ctl.send(ctx, heartbeat{Group: m.Group, Generation: 1, Operation: op, RequestID: string(op), Deadline: time.Now().Add(nodeOperationWindow)}); err != nil {
			t.Fatal(err)
		}
	}
	for reader.Topology.Current().Revision() != 2 {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
	if err = reader.Topology.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	probe, err := mount.NewProbe(ctx, &f)
	if err != nil {
		t.Fatal(err)
	}
	defer probe.Close()
	if probe.Revision() != 2 || probe.snapshot.RingSpec != spec {
		t.Fatal(probe.snapshot)
	}
	if err = probe.Confirm(ctx); err != nil {
		t.Fatal(err)
	}
}

// Opt-in because the check spans ten real leases. Use a child process to
// give the OSS client a private trust store, as in TestSingleNodeRead.
func TestNodeLeaseSoak(t *testing.T) {
	if os.Getenv("JCELLAR_LEASE_SOAK") != "1" {
		t.Skip("set JCELLAR_LEASE_SOAK=1")
	}
	if _, err := exec.LookPath("redis-server"); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	endpoint := os.Getenv("JCELLAR_LEASE_TEST_SOURCE")
	if endpoint == "" {
		source := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Length", "4")
			_, _ = w.Write([]byte("abcd"))
		}))
		defer source.Close()
		ca := save(t, filepath.Join(dir, "source.pem"), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: source.Certificate().Raw}))
		child := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestNodeLeaseSoak$", "-test.v", "-test.timeout=4m")
		child.Env = append(os.Environ(), "JCELLAR_LEASE_TEST_SOURCE="+source.URL, "SSL_CERT_FILE="+ca)
		if out, err := child.CombinedOutput(); err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		return
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	m, identity := controlFixture(t, ctx, dir)
	m.Timing = TimingConfig{LeaseSeconds: 12, RetryWindowSeconds: 22}
	m.Nodes["life"] = freeAddress(t)
	f := meta.Format{Name: "clips", UUID: m.VolumeUUID, Bucket: "infra", Storage: "oss", BlockSize: 4, Compression: "none", Tiers: object.NewTiers("")}
	format := jsonFile(t, filepath.Join(dir, "format"), f)
	oss := jsonFile(t, filepath.Join(dir, "oss"), auth.OSSConfig{Bucket: "infra", Volume: "clips", Endpoint: endpoint, Region: "test-region", AccessKey: "node-key", SecretKey: "local-test-only"})
	makeNode := func(id string) Config {
		n := identity("node", id)
		n.FormatFile = format
		n.OSSFile = oss
		n.Directory = t.TempDir()
		n.DiskBytes = 1 << 20
		n.Listen = m.Nodes[id]
		return n
	}
	normal, life := makeNode("n"), makeNode("life")
	life.Lifecycle = &LifecycleConfig{Probe: cg.BlockKey{VolumeUUID: [16]byte{0x10, 6: 0x40, 8: 0x80, 15: 1}, SliceID: 1, BlockLength: 4}}
	mount := identity("mount", "a")
	k, err := mount.credentials()
	if err != nil {
		t.Fatal(err)
	}
	ctl, err := mount.control(k)
	if err != nil {
		t.Fatal(err)
	}
	defer ctl.http.CloseIdleConnections()
	done := make(chan error, 3)
	go func() { done <- m.ServeMDS(ctx) }()
	go func() { done <- normal.ServeNode(ctx) }()
	go func() { done <- life.ServeNode(ctx) }()
	defer func() {
		cancel()
		for range 3 {
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Error("service did not stop")
				return
			}
		}
	}()
	var ready time.Time
	var revision uint64
	for {
		select {
		case err := <-done:
			done <- err
			t.Fatal("service stopped", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Second):
		}
		if ready.IsZero() {
			if status, e := life.NodeCommand(ctx, "status", 0); e == nil && status.Phase == "joining" {
				if _, e = life.NodeCommand(ctx, "ready", status.Generation); e != nil {
					t.Fatal(e)
				}
			}
		}
		snap, err := ctl.Fetch(ctx, m.Group, 0)
		if ready.IsZero() {
			if err != nil || len(snap.Members) != 2 {
				continue
			}
			ready = time.Now()
			revision = snap.Revision
		}
		if err != nil || snap.Revision != revision || len(snap.Members) != 2 {
			t.Fatal("lost Ready projection", snap, err)
		}
		if time.Since(ready) >= 10*minNodeLease {
			return
		}
	}
}
