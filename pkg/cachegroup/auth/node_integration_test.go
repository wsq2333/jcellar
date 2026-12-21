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

package auth_test

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
	"github.com/wsq2333/jcellar/pkg/cachegroup/auth"
	"github.com/wsq2333/jcellar/pkg/cachegroup/node"
	"github.com/wsq2333/jcellar/pkg/cachegroup/rpc"
)

type countListener struct {
	net.Listener
	calls atomic.Int32
}

func (l *countListener) Accept() (net.Conn, error) {
	c, e := l.Listener.Accept()
	if e == nil {
		l.calls.Add(1)
	}
	return c, e
}

func TestNodeRPCOverTLS(t *testing.T) {
	server, a, b := auth.NodeRPCPolicies(t)
	n, err := node.Open(node.Config{Directory: t.TempDir(), DiskBytes: 4096, WorkBytes: 64, BackgroundBytes: 32, MaxJobs: 4, BackgroundJobs: 2, BackgroundWorkers: 1, MaxWaiters: 4, MaxRequests: 8, WorkTimeout: 3 * time.Second}, server)
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan error, 1)
	counted := &countListener{Listener: l}
	go func() { done <- n.Serve(ctx, counted) }()
	defer func() {
		stop()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	r := cg.Request{Major: 1, GroupID: "g", Key: cg.BlockKey{VolumeUUID: [16]byte{1}, SliceID: 11, BlockLength: 2}, Deadline: time.Now().Add(5 * time.Second)}
	call := func(client *auth.Policy, op cg.Operation, want cg.Status, content string) {
		t.Helper()
		r.Operation = op
		r.Range = cg.BlockRange{Offset: 1, Length: 1}
		if op == cg.SubmitLoad {
			r.Range = cg.BlockRange{}
		}
		got := node.Call(ctx, client, l.Addr().String(), "cache.test", "node-A", r)
		if got.Status != want || string(got.Bytes) != content {
			t.Fatalf("%s: %+v want %s %q", op, got, want, content)
		}
	}
	call(b, cg.ReadCached, cg.Miss, "")
	call(b, cg.SubmitLoad, cg.Denied, "")
	call(a, cg.ReadThrough, cg.Denied, "")
	r.Key.VolumeUUID[0] = 2
	call(b, cg.ReadThrough, cg.Denied, "")
	r.Key.VolumeUUID[0] = 1
	if got := node.Call(ctx, b, l.Addr().String(), "cache.test", "other", r); got.Status != cg.Denied {
		t.Fatal(got)
	}
	if n.Stats().Load.Gets+n.Stats().Through.Gets != 0 {
		t.Fatal(n.Stats())
	}
	call(a, cg.SubmitLoad, cg.Accepted, "")
	for n.Stats().Published != 1 {
		if time.Now().After(r.Deadline) {
			t.Fatal("block not published")
		}
		time.Sleep(time.Millisecond)
	}
	call(b, cg.ReadCached, cg.Data, "b")
	call(a, cg.SubmitLoad, cg.Resident, "")
	r.Key.SliceID++
	call(b, cg.ReadThrough, cg.Data, "b")
	st := n.Stats()
	if st.Load.Gets != 1 || st.Load.Bytes != 2 || st.Through.Gets != 1 || st.Through.Bytes != 2 {
		t.Fatal(st)
	}
	pool, err := node.NewPool(b, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	member := cg.RoutingMember{NodeID: "node-A", Address: l.Addr().String(), Generation: 1}
	r.Operation = cg.ReadCached
	for n.Stats().Published < 2 {
		if time.Now().After(r.Deadline) {
			t.Fatal("publication timed out")
		}
		time.Sleep(time.Millisecond)
	}
	before := counted.calls.Load()
	for i := 0; i < 3; i++ {
		if got := pool.Call(ctx, member, r); got.Status != cg.Data {
			t.Fatal(got)
		}
	}
	if opens := counted.calls.Load() - before; opens != 1 {
		t.Fatalf("opened %d TCP connections", opens)
	}
	b.Revoke()
	if got := pool.Call(ctx, member, r); got.Status != cg.Denied || len(got.Bytes) != 0 {
		t.Fatal(got)
	}
	server.Revoke()
	call(a, cg.ReadCached, cg.Denied, "")
}

func TestNodeServeBinaryOverTLS(t *testing.T) {
	server, a, b := auth.NodeRPCPolicies(t)
	n, err := node.Open(node.Config{
		Directory: t.TempDir(), DiskBytes: 4096, WorkBytes: 64, BackgroundBytes: 32,
		MaxJobs: 4, BackgroundJobs: 2, BackgroundWorkers: 1, MaxWaiters: 4, MaxRequests: 8,
		WorkTimeout: 3 * time.Second,
	}, server)
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()

	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- n.ServeBinary(ctx, l, rpc.ServerConfig{MaxConns: 32, MaxInFlight: 16}) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()

	poolB, err := rpc.NewMuxPool(b, rpc.MuxPoolConfig{ConnsPerNode: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer poolB.Close()
	poolA, err := rpc.NewMuxPool(a, rpc.MuxPoolConfig{ConnsPerNode: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer poolA.Close()

	m := cg.RoutingMember{NodeID: "node-A", Address: l.Addr().String(), Generation: 1}
	r := cg.Request{
		Major: cg.ProtocolMajor, Operation: cg.ReadCached, GroupID: "g",
		Key:      cg.BlockKey{VolumeUUID: [16]byte{1}, SliceID: 11, BlockLength: 2},
		Range:    cg.BlockRange{Offset: 1, Length: 1},
		Deadline: time.Now().Add(5 * time.Second),
	}
	if rep := poolB.Call(ctx, m, r); rep.Status != cg.Miss {
		t.Fatalf("expected Miss, got %s", rep.Status)
	}
	r.Operation = cg.ReadThrough
	if rep := poolA.Call(ctx, m, r); rep.Status != cg.Denied {
		t.Fatalf("expected Denied for unauthorized peer, got %s", rep.Status)
	}
}
