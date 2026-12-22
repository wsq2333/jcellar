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
	"slices"
	"testing"
	"time"

	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
	"github.com/wsq2333/jcellar/pkg/cachegroup/rpc"
)

// Delay bulk TLS records while small reads share the same TCP connection.
type slowListener struct {
	net.Listener
	bulk chan struct{}
}

func (l slowListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return slowConn{c, l.bulk}, nil
}

type slowConn struct {
	net.Conn
	bulk chan struct{}
}

func (c slowConn) Write(b []byte) (int, error) {
	if len(b) > 8192 {
		select {
		case c.bulk <- struct{}{}:
		default:
		}
		time.Sleep(time.Millisecond)
	}
	return c.Conn.Write(b)
}

func BenchmarkMuxSlowWrite(b *testing.B) {
	const size = 1 << 20
	sp, cp := newTestPolicies(b)
	srv, err := rpc.NewServer(sp, &stubHandler{data: make([]byte, size)}, rpc.ServerConfig{})
	if err != nil {
		b.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	l := slowListener{ln, make(chan struct{}, 1)}
	ctx, cancel := context.WithCancel(b.Context())
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ctx, l) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			b.Error(err)
		}
	}()
	pool, err := rpc.NewMuxPool(cp, rpc.MuxPoolConfig{ConnsPerNode: 1})
	if err != nil {
		b.Fatal(err)
	}
	defer pool.Close()
	member := cg.RoutingMember{NodeID: "node-A", Address: l.Addr().String(), Generation: 1}
	background, stop := context.WithCancel(ctx)
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		dst := make([]byte, size)
		for background.Err() == nil {
			rep := pool.CallInto(background, member, makeReq(1, size, 0, size), dst)
			if rep.Status != cg.Data && background.Err() == nil {
				b.Error(rep.Status)
				return
			}
		}
	}()
	defer func() { stop(); <-finished }()
	select {
	case <-l.bulk:
	case <-time.After(3 * time.Second):
		b.Fatal("no bulk traffic")
	}
	samples := make([]time.Duration, b.N)
	dst := make([]byte, 4096)
	b.SetBytes(int64(len(dst)))
	b.ResetTimer()
	for i := range samples {
		start := time.Now()
		rep := pool.CallInto(ctx, member, makeReq(2, size, 0, 4096), dst)
		samples[i] = time.Since(start)
		if rep.Status != cg.Data {
			b.Fatal(rep.Status)
		}
	}
	b.StopTimer()
	slices.Sort(samples)
	b.ReportMetric(float64(samples[(99*len(samples)-1)/100].Nanoseconds()), "p99-ns")
}
