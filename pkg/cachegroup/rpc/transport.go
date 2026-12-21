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

package rpc

import (
	"context"
	"sync"
	"sync/atomic"

	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
	"github.com/wsq2333/jcellar/pkg/cachegroup/auth"
)

// Transport abstracts the client RPC layer so callers can swap HTTP/1.1,
// binary multiplexed mTLS TCP, or future QUIC/RDMA implementations.
type Transport interface {
	Call(ctx context.Context, member cg.RoutingMember, req cg.Request) cg.Reply
	CallInto(ctx context.Context, member cg.RoutingMember, req cg.Request, dst []byte) cg.Reply
	Close()
}

// Handler serves decoded requests from an authenticated multiplexed connection.
type Handler interface {
	HandlePOSIX(ctx context.Context, peer auth.Peer, req cg.Request) cg.Reply
	HandleKV(ctx context.Context, peer auth.Peer, op Op, body []byte) (cg.Status, []byte)
}

var (
	poolClasses = [...]int{64 << 10, 256 << 10, 1 << 20, 4 << 20}
	bufPools    [len(poolClasses)]sync.Pool
)

func init() {
	for i, size := range poolClasses {
		sz := size
		bufPools[i].New = func() any {
			b := make([]byte, sz)
			return &b
		}
	}
}

func poolClassFor(n int) int {
	for i, size := range poolClasses {
		if n <= size {
			return i
		}
	}
	return -1
}

// BufRef owns a pooled byte slice. Callers must call Release exactly once
// (extra calls are safe no-ops) and must not read or write Bytes afterwards.
type BufRef struct {
	Bytes    []byte
	poolIdx  int
	backing  *[]byte
	released atomic.Bool
}

// AcquireBuf returns a BufRef with len(Bytes) == n backed by a tiered sync.Pool
// when n <= 4 MiB, or a plain heap allocation otherwise.
func AcquireBuf(n int) *BufRef {
	if idx := poolClassFor(n); idx >= 0 {
		bp := bufPools[idx].Get().(*[]byte)
		return &BufRef{Bytes: (*bp)[:n], poolIdx: idx, backing: bp}
	}
	return &BufRef{Bytes: make([]byte, n), poolIdx: -1}
}

// Release returns the underlying buffer to its pool (idempotent).
func (b *BufRef) Release() {
	if b == nil || !b.released.CompareAndSwap(false, true) {
		return
	}
	if b.poolIdx >= 0 && b.backing != nil {
		bufPools[b.poolIdx].Put(b.backing)
	}
	b.Bytes = nil
	b.backing = nil
}
