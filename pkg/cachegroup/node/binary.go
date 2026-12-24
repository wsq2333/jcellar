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

package node

import (
	"context"
	"net"

	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
	"github.com/wsq2333/jcellar/pkg/cachegroup/auth"
	"github.com/wsq2333/jcellar/pkg/cachegroup/rpc"
)

type binaryAdapter struct {
	n *Node
}

func (a binaryAdapter) BeginResponse() func() {
	a.n.mu.Lock()
	defer a.n.mu.Unlock()
	if a.n.closed || a.n.draining {
		return nil
	}
	a.n.wg.Add(1)
	return a.n.wg.Done
}

func (a binaryAdapter) HandlePOSIX(ctx context.Context, peer auth.Peer, r cg.Request) cg.Reply {
	return a.n.Handle(ctx, peer, r)
}

func (a binaryAdapter) HandleKV(context.Context, auth.Peer, rpc.Op, []byte) (cg.Status, []byte) {
	// fs_cache rejects KV ops immediately; kv_cache handlers are wired in P1-T08.
	return cg.Unsupported, nil
}

// ServeBinary serves the 32B binary multiplexed mTLS RPC protocol on l until
// ctx is canceled. It can run alongside Serve (HTTP/1.1) on a separate port
// for zero-risk rollout and instant rollback.
func (n *Node) ServeBinary(ctx context.Context, l net.Listener, cfg rpc.ServerConfig) error {
	if cfg.WriteTimeout <= 0 {
		cfg.WriteTimeout = n.cfg.WorkTimeout
	}
	if cfg.IdleTimeout <= 0 {
		cfg.IdleTimeout = n.cfg.WorkTimeout
	}
	srv, err := rpc.NewServer(n.transportPolicy, binaryAdapter{n: n}, cfg)
	if err != nil {
		return err
	}
	n.binarySrv.Store(srv)
	return srv.Serve(ctx, l)
}
