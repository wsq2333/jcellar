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
	"fmt"
	"net"
	"testing"
	"time"

	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
	"github.com/wsq2333/jcellar/pkg/cachegroup/rpc"
)

func BenchmarkBinaryMuxRPC(b *testing.B) {
	const blockSize = 4 << 20
	payload := make([]byte, blockSize)
	for i := range payload {
		payload[i] = byte(i * 13)
	}
	serverPol, clientPol := newTestPolicies(b)
	srv, err := rpc.NewServer(serverPol, &stubHandler{data: payload}, rpc.ServerConfig{MaxConns: 64, MaxInFlight: 256})
	if err != nil {
		b.Fatal(err)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ctx, l) }()
	defer func() {
		cancel()
		<-done
	}()

	pool, err := rpc.NewMuxPool(clientPol, rpc.MuxPoolConfig{ConnsPerNode: 4, MaxStreamsPerConn: 256})
	if err != nil {
		b.Fatal(err)
	}
	defer pool.Close()

	m := cg.RoutingMember{NodeID: "node-A", Address: l.Addr().String(), Generation: 1}
	for _, reqSize := range []uint32{4 << 10, 64 << 10, 1 << 20, 4 << 20} {
		b.Run(fmt.Sprintf("serial/req=%d", reqSize), func(b *testing.B) {
			dst := make([]byte, reqSize)
			req := cg.Request{
				Major: cg.ProtocolMajor, Operation: cg.ReadCached, GroupID: "g",
				Key:      cg.BlockKey{VolumeUUID: [16]byte{1}, SliceID: 1, BlockLength: blockSize},
				Range:    cg.BlockRange{Offset: 0, Length: reqSize},
				Deadline: time.Now().Add(time.Hour),
			}
			b.SetBytes(int64(reqSize))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				rep := pool.CallInto(ctx, m, req, dst)
				if rep.Status != cg.Data || len(rep.Bytes) != int(reqSize) {
					b.Fatalf("unexpected reply: %s %d", rep.Status, len(rep.Bytes))
				}
			}
			if !bytes.Equal(dst, payload[:reqSize]) {
				b.Fatal("data mismatch")
			}
		})
	}
	for _, reqSize := range []uint32{64 << 10, 1 << 20} {
		b.Run(fmt.Sprintf("parallel/req=%d", reqSize), func(b *testing.B) {
			req := cg.Request{
				Major: cg.ProtocolMajor, Operation: cg.ReadCached, GroupID: "g",
				Key:      cg.BlockKey{VolumeUUID: [16]byte{1}, SliceID: 1, BlockLength: blockSize},
				Range:    cg.BlockRange{Offset: 0, Length: reqSize},
				Deadline: time.Now().Add(time.Hour),
			}
			b.SetBytes(int64(reqSize))
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				dst := make([]byte, reqSize)
				for pb.Next() {
					rep := pool.CallInto(ctx, m, req, dst)
					if rep.Status != cg.Data {
						b.Fatalf("unexpected status: %s", rep.Status)
					}
				}
			})
		})
	}
}
