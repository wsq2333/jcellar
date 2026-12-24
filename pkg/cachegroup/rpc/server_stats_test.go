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
	"context"
	"net"
	"testing"
	"time"

	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
	"github.com/wsq2333/jcellar/pkg/cachegroup/auth"
	"github.com/wsq2333/jcellar/pkg/cachegroup/rpc"
)

type blockingHandler struct {
	started chan struct{}
	release chan struct{}
}

func (h *blockingHandler) HandlePOSIX(ctx context.Context, _ auth.Peer, _ cg.Request) cg.Reply {
	select {
	case h.started <- struct{}{}:
	default:
	}
	select {
	case <-h.release:
		return cg.Reply{Status: cg.Miss}
	case <-ctx.Done():
		return cg.Reply{Status: cg.Canceled}
	}
}

func (h *blockingHandler) HandleKV(context.Context, auth.Peer, rpc.Op, []byte) (cg.Status, []byte) {
	return cg.Unsupported, nil
}

func TestServerInFlightBusyCounter(t *testing.T) {
	serverPol, clientPol := newTestPolicies(t)
	h := &blockingHandler{started: make(chan struct{}, 1), release: make(chan struct{})}
	srv, err := rpc.NewServer(serverPol, h, rpc.ServerConfig{MaxInFlight: 1, MaxStreamsPerConn: 16})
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
	defer func() {
		close(h.release)
		cancel()
		if err := <-done; err != nil {
			t.Errorf("server exit: %v", err)
		}
	}()

	pool, err := rpc.NewMuxPool(clientPol, rpc.MuxPoolConfig{ConnsPerNode: 1, MaxStreamsPerConn: 16})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	member := cg.RoutingMember{NodeID: "node-A", Generation: 1, Address: l.Addr().String()}
	req := makeReq(1, 4, 0, 4)
	first := make(chan cg.Reply, 1)
	go func() { first <- pool.Call(context.Background(), member, req) }()
	select {
	case <-h.started:
	case <-time.After(3 * time.Second):
		t.Fatal("first request never reached handler")
	}

	second := pool.Call(context.Background(), member, req)
	if second.Status != cg.Busy {
		t.Fatalf("second status=%s, want Busy", second.Status)
	}
	if st := srv.Stats(); st.BusyInFlight != 1 {
		t.Fatalf("BusyInFlight=%d, want 1 (stats=%+v)", st.BusyInFlight, st)
	}
}
