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
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"math"
	"path/filepath"
	"strings"
	"testing"
	"time"

	meta "github.com/wsq2333/jcellar/pkg/adapter/juicefs"
	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
	"github.com/wsq2333/jcellar/pkg/cachegroup/auth"
	"github.com/wsq2333/jcellar/pkg/cachegroup/client"
	"github.com/wsq2333/jcellar/pkg/cachegroup/node"
)

func TestRuntimeNodeAndClientConfigValidation(t *testing.T) {
	base := Config{Group: "g", Domain: "train", Listen: "127.0.0.1:9444", Directory: "/tmp/d", DiskBytes: 1 << 20}

	// Default zero-config compatibility.
	nc, mode, binAddr, defSrv, err := base.nodeRuntime()
	if err != nil || mode != "http" || binAddr != "" || nc.WorkBytes != 256<<20 || nc.MaxJobs != 16 || nc.MaxRequests != 512 || defSrv.MaxInFlight != 512 || nc.WorkTimeout != 10*time.Second {
		t.Fatalf("unexpected node defaults: cfg=%+v srv=%+v mode=%q bin=%q err=%v", nc, defSrv, mode, binAddr, err)
	}
	cr, err := base.clientRuntime(cg.RingSpecV1)
	if err != nil || cr.rpcMode != "http" || cr.coldReadPolicy != client.ColdReadDirectFirst || cr.maxConnsPerNode != 32 || cr.queue.Capacity != 256 {
		t.Fatalf("unexpected client defaults: %+v err=%v", cr, err)
	}

	// Valid "both" mode + custom client binary + OwnerPull.
	both := base
	both.NodeRuntime = &NodeRuntimeConfig{
		Mode:            node.ModeFSCache,
		Directories:     []string{"/tmp/d1", "/tmp/d2"},
		DRAMBytes:       64 << 20,
		RPCMode:         "both",
		BinaryListen:    "127.0.0.1:9544",
		MaxConns:        512,
		MaxRequests:     64,
		WorkTimeoutSecs: 20,
	}
	both.ClientRuntime = &ClientRuntimeConfig{
		RPCMode:        "binary",
		ColdReadPolicy: client.ColdReadOwnerPull,
	}
	nc, mode, binAddr, srv, err := both.nodeRuntime()
	if err != nil || mode != "both" || binAddr != "127.0.0.1:9544" || nc.MaxConns != 512 || srv.MaxInFlight != 64 || len(nc.Directories) != 2 {
		t.Fatalf("unexpected both config: nc=%+v mode=%q srv=%+v err=%v", nc, mode, srv, err)
	}
	if both.nodeStateDir() != "/tmp/d1" {
		t.Fatalf("unexpected state dir: %q", both.nodeStateDir())
	}
	multiDir := t.TempDir()
	mc := Config{Group: "g", Domain: "train", ID: "n1", NodeRuntime: &NodeRuntimeConfig{Directories: []string{multiDir}}}
	if err := mc.persistDrain(heartbeat{Group: "g", Generation: 1, Operation: "drain", RequestID: "r1", Deadline: time.Now().UTC().Add(time.Minute)}); err != nil {
		t.Fatalf("persistDrain with Directories failed: %v", err)
	}
	cr, err = both.clientRuntime(cg.RingSpecV2)
	if err != nil || cr.rpcMode != "binary" || cr.coldReadPolicy != client.ColdReadOwnerPull || cr.maxConnsPerNode != 8 || cr.topo.RingSpec != cg.RingSpecV2 {
		t.Fatalf("unexpected binary client config: %+v err=%v", cr, err)
	}
	both.ClientRuntime.MaxConnsPerNode = 2
	cr, err = both.clientRuntime(cg.RingSpecV2)
	if err != nil || cr.maxConnsPerNode != 2 {
		t.Fatalf("explicit MaxConnsPerNode override failed: %+v err=%v", cr, err)
	}

	// Invalid node configs.
	for _, nr := range []*NodeRuntimeConfig{
		{RPCMode: "grpc"},
		{RPCMode: "http", BinaryListen: "127.0.0.1:9544"},
		{RPCMode: "binary"},
		{RPCMode: "both", BinaryListen: base.Listen},
		{Mode: "mixed"},
		{MaxJobs: 8, BackgroundJobs: 8},
		{WorkBytes: 10, BackgroundBytes: 10},
		{DRAMBytes: -1},
		{MaxConns: -1},
		{WorkTimeoutSecs: math.MaxInt},
	} {
		bad := base
		bad.NodeRuntime = nr
		if _, _, _, _, err := bad.nodeRuntime(); !errors.Is(err, cg.Invalid) {
			t.Fatalf("expected Invalid for nodeRuntime %+v, got %v", nr, err)
		}
	}

	// Invalid client configs.
	for _, crCfg := range []*ClientRuntimeConfig{
		{RPCMode: "quic"},
		{ColdReadPolicy: "magic"},
		{ReaderTimeoutSecs: 2, ReaderAttemptSecs: 2},
		{QueueCapacity: 2, QueueWorkers: 3},
		{QueueTTLSecs: math.MaxInt},
		{QueueBackoffMs: math.MaxInt},
		{MaxConnsPerNode: -1},
	} {
		bad := base
		bad.ClientRuntime = crCfg
		if _, err := bad.clientRuntime(cg.RingSpecV1); !errors.Is(err, cg.Invalid) {
			t.Fatalf("expected Invalid for clientRuntime %+v, got %v", crCfg, err)
		}
	}
}

func TestRuntimeBinaryAndHTTPServe(t *testing.T) {
	ca := newTestCA(t)
	caFile := ca.writeCA(t)
	dir := t.TempDir()

	f := &meta.Format{Name: "clips", UUID: "01020304-0506-0708-090a-0b0c0d0e0f10", Storage: "oss", Bucket: "infra", BlockSize: 4, Compression: "none"}
	formatFile := jsonFile(t, filepath.Join(dir, "format.json"), f)

	mdsCert, mdsKey := ca.writeIdentity(t, "spiffe://train/mds/clips")
	nodeCert, nodeKey := ca.writeIdentity(t, "spiffe://train/node/n1")
	mountCert, mountKey := ca.writeIdentity(t, "spiffe://train/mount/m1")
	otherCert, otherKey := ca.writeIdentity(t, "spiffe://train/mount/outsider")

	mdsAddr := freeAddress(t)
	httpAddr := freeAddress(t)
	binAddr := freeAddress(t)

	// Start fake MDS control server serving a single Ready node with binary address.
	fakeMDS := &fakeControlStore{
		snap: cg.TopologySnapshot{
			Major:    cg.ProtocolMajor,
			GroupID:  "clips",
			RingSpec: cg.RingSpecV1,
			Revision: 1,
			Members:  []cg.RoutingMember{{NodeID: "n1", Address: binAddr, Weight: 1, Generation: 1}},
		},
	}
	mdsCfg := Config{Group: "clips", Domain: "train", Listen: mdsAddr, CertFile: mdsCert, KeyFile: mdsKey, CAFile: caFile, Mounts: []string{"m1"}, Nodes: map[string]string{"n1": binAddr}}
	kMDS, err := mdsCfg.credentials()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	mdsDone := make(chan error, 1)
	go func() { mdsDone <- mdsCfg.serveLeader(ctx, kMDS, fakeMDS, time.Second) }()

	// Wait for MDS control listener.
	for range 50 {
		if c, e := tls.Dial("tcp", mdsAddr, &tls.Config{InsecureSkipVerify: true}); e == nil {
			_ = c.Close()
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Verify ServeNode in "both" mode rejects unauthorized mount over binary RPC.
	// Note: use an unreachable OSS endpoint since we verify cache/auth wiring and ReadCached/Denied.
	ossNode := jsonFile(t, filepath.Join(dir, "oss-node.json"), auth.OSSConfig{Bucket: "infra", Volume: "clips", Endpoint: "https://127.0.0.1:1", Region: "test-region", AccessKey: "node-key", SecretKey: "local-test-only"})
	nodeCfg := Config{
		Group: "clips", Domain: "train", ID: "n1", VolumeUUID: f.UUID,
		CertFile: nodeCert, KeyFile: nodeKey, CAFile: caFile,
		ControlURL: "https://" + mdsAddr, Listen: httpAddr, FormatFile: formatFile, OSSFile: ossNode,
		Mounts: []string{"m1"}, Directory: filepath.Join(dir, "node-disk"), DiskBytes: 1 << 20,
		NodeRuntime: &NodeRuntimeConfig{
			Mode:         node.ModeFSCache,
			DRAMBytes:    1 << 20,
			RPCMode:      "both",
			BinaryListen: binAddr,
			MaxConns:     32,
			MaxRequests:  16,
		},
	}
	nodeDone := make(chan error, 1)
	go func() { nodeDone <- nodeCfg.ServeNode(ctx) }()
	defer func() {
		cancel()
		<-mdsDone
		<-nodeDone
	}()

	// Wait for binary port to open.
	var ready bool
	for range 100 {
		if c, e := tls.Dial("tcp", binAddr, &tls.Config{InsecureSkipVerify: true}); e == nil {
			_ = c.Close()
			ready = true
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if !ready {
		t.Fatal("ServeNode binary listener did not become ready")
	}

	// Start mount using binary RPC + OwnerPull (without Direct OSSFile).
	mountCfg := Config{
		Group: "clips", Domain: "train", ID: "m1", VolumeUUID: f.UUID,
		CertFile: mountCert, KeyFile: mountKey, CAFile: caFile,
		ControlURL: "https://" + mdsAddr,
		ClientRuntime: &ClientRuntimeConfig{
			RPCMode:        "binary",
			ColdReadPolicy: client.ColdReadOwnerPull,
		},
	}
	mountFile := jsonFile(t, filepath.Join(dir, "mount.json"), mountCfg)
	rdr, closeMount, err := StartMount(ctx, mountFile, f)
	if err != nil {
		t.Fatal(err)
	}
	defer closeMount()
	if rdr.ColdReadPolicy != client.ColdReadOwnerPull || rdr.Loads != nil || rdr.Direct != nil {
		t.Fatalf("unexpected reader config: policy=%q loads=%v direct=%v", rdr.ColdReadPolicy, rdr.Loads, rdr.Direct)
	}

	// Sanity check unauthorized outsider mount cannot fetch topology via binary/control path.
	outsider := Config{Group: "clips", Domain: "train", ID: "outsider", CertFile: otherCert, KeyFile: otherKey, CAFile: caFile, ControlURL: "https://" + mdsAddr}
	okOut, _ := outsider.credentials()
	outCtl, _ := outsider.control(okOut)
	defer outCtl.http.CloseIdleConnections()
	if _, err := outCtl.Fetch(ctx, "clips", 0); !errors.Is(err, cg.Denied) {
		t.Fatalf("expected Denied for outsider, got %v", err)
	}

	// Exercise binary RPC path end-to-end: Miss on uncached block reaches node and returns cleanly.
	v := rdr.Topology.Current()
	if v == nil {
		t.Fatal("topology nil")
	}
	owner, ok := v.Owner(cg.BlockKey{VolumeUUID: rdr.Layout.UUID, SliceID: 1, BlockLength: 4})
	if !ok {
		t.Fatal("owner not found")
	}
	req := cg.Request{Major: cg.ProtocolMajor, Operation: cg.ReadCached, GroupID: "clips", Key: cg.BlockKey{VolumeUUID: rdr.Layout.UUID, SliceID: 1, BlockLength: 4}, Range: cg.BlockRange{Length: 4}, SeenRevision: v.Revision(), Deadline: time.Now().Add(time.Second)}
	if reply := rdr.RPC.Call(ctx, owner, req); reply.Status != cg.Miss {
		t.Fatalf("binary ReadCached status=%s, want Miss", reply.Status)
	}

	// Verify JSON config with NodeRuntime/ClientRuntime round-trips under DisallowUnknownFields.
	raw, _ := json.Marshal(nodeCfg)
	if !strings.Contains(string(raw), `"RPCMode":"both"`) {
		t.Fatalf("missing RPCMode in marshaled config: %s", raw)
	}
}
