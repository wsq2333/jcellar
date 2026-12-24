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
	"errors"
	"log"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/google/uuid"
	meta "github.com/wsq2333/jcellar/pkg/adapter/juicefs"
	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
	"github.com/wsq2333/jcellar/pkg/cachegroup/auth"
	"github.com/wsq2333/jcellar/pkg/cachegroup/mds"
	"github.com/wsq2333/jcellar/pkg/cachegroup/node"
	"golang.org/x/sync/errgroup"
)

// nextGeneration is called with the node disk exclusively locked.
func nextGeneration(root string) (uint64, error) {
	path := filepath.Join(root, "juicefs-cachegroup-generation")
	data, err := os.ReadFile(path)
	var old uint64
	if err == nil {
		old, err = strconv.ParseUint(string(data), 10, 64)
	}
	if err != nil && !os.IsNotExist(err) {
		return 0, err
	}
	generation := max(uint64(time.Now().UnixNano()), old+1)
	if generation <= old {
		return 0, cg.Invalid
	}
	tmp, err := os.CreateTemp(root, ".generation-")
	if err != nil {
		return 0, err
	}
	defer os.Remove(tmp.Name())
	_, err = tmp.WriteString(strconv.FormatUint(generation, 10))
	if err == nil {
		err = tmp.Sync()
	}
	e := tmp.Close()
	if err != nil {
		return 0, err
	}
	if e != nil {
		return 0, e
	}
	if err = os.Rename(tmp.Name(), path); err != nil {
		return 0, err
	}
	dir, err := os.Open(root)
	if err != nil {
		return 0, err
	}
	defer dir.Close()
	return generation, dir.Sync()
}

func (c Config) ServeNode(ctx context.Context) error {
	nodeCfg, rpcMode, binaryListen, binaryCfg, err := c.nodeRuntime()
	if err != nil {
		return err
	}
	stateDir := c.nodeStateDir()
	k, err := c.credentials()
	if err != nil {
		return err
	}
	var f meta.Format
	if err = readConfig(c.FormatFile, &f); err != nil {
		return err
	}
	registry, reg := newMetrics()
	p, _, _, err := c.policy(k, auth.Node, &f, reg)
	if err != nil {
		return err
	}
	ctl, err := c.control(k)
	if err != nil {
		return err
	}
	defer ctl.http.CloseIdleConnections()
	n, err := node.Open(nodeCfg, p)
	if err != nil {
		return err
	}
	defer n.Close()
	nodeMetrics(registry, n)
	closeMetrics, err := c.serveMetrics(registry, nil)
	if err != nil {
		return err
	}
	defer closeMetrics()
	var marker drainMarker
	var resume *heartbeat
	var generation uint64
	err = readConfig(markerPath(stateDir), &marker)
	if err == nil {
		resume = &marker.Request
		if c.Lifecycle == nil || marker.Group != c.Group || marker.ID != c.ID || resume.Group != c.Group || resume.Generation == 0 || (resume.Operation != mds.Drain && resume.Operation != mds.Remove) {
			return cg.Invalid
		}
		generation = resume.Generation
		// Fence new reads before opening the listener on a draining disk.
		n.Drain()
	} else if os.IsNotExist(err) {
		generation, err = nextGeneration(stateDir)
		if err != nil {
			return err
		}
	} else {
		return err
	}
	var httpLn, binLn net.Listener
	if rpcMode == "http" || rpcMode == "both" {
		httpLn, err = net.Listen("tcp", c.Listen)
		if err != nil {
			return err
		}
		defer httpLn.Close()
	}
	if rpcMode == "binary" || rpcMode == "both" {
		binLn, err = net.Listen("tcp", binaryListen)
		if err != nil {
			return err
		}
		defer binLn.Close()
	}
	g, ctx := errgroup.WithContext(ctx)
	if httpLn != nil {
		g.Go(func() error { return n.Serve(ctx, httpLn) })
	}
	if binLn != nil {
		g.Go(func() error { return n.ServeBinary(ctx, binLn, binaryCfg) })
	}
	if c.Lifecycle != nil {
		commands := make(chan adminCall)
		g.Go(func() error { return localAdmin(ctx, stateDir, commands) })
		g.Go(func() error { return c.runLifecycle(ctx, ctl, p, n, generation, resume, commands) })
		return g.Wait()
	}
	g.Go(func() error {
		for _, op := range []mds.Operation{mds.Register, mds.MarkReady} {
			h := heartbeat{Group: c.Group, Generation: generation, Operation: op, RequestID: uuid.NewString(), Deadline: time.Now().Add(nodeOperationWindow)}
			for {
				attempt, stop := context.WithTimeout(ctx, nodeRequestTimeout)
				err := ctl.send(attempt, h)
				stop()
				if err == nil {
					break
				}
				if errors.Is(err, mds.ErrConflict) || errors.Is(err, cg.Denied) || time.Now().After(h.Deadline) {
					return err
				}
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(500 * time.Millisecond):
				}
			}
		}
		var previous node.Stats
		ticker := time.NewTicker(nodeHeartbeatInterval)
		defer ticker.Stop()
		for seq := uint64(1); ; seq++ {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-ticker.C:
			}
			attempt, stop := context.WithTimeout(ctx, nodeRequestTimeout)
			current := n.Stats()
			if current != previous {
				log.Printf("cache group %q node %q generation %d hits=%d hit_bytes=%d load_gets=%d through_gets=%d published=%d", c.Group, c.ID, generation, current.CachedHits, current.CachedBytes, current.Load.Gets, current.Through.Gets, current.Published)
				previous = current
			}
			err := ctl.send(attempt, heartbeat{Group: c.Group, Generation: generation, Seq: seq, Operation: "renew"})
			stop()
			if errors.Is(err, mds.ErrConflict) || errors.Is(err, cg.Denied) {
				return err
			}
		}
	})
	return g.Wait()
}
