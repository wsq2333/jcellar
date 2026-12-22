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
	"sync"
	"time"

	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
	"github.com/wsq2333/jcellar/pkg/cachegroup/mds"
)

// watchNotifier is implemented by stores that wake topology watchers in memory
// without per-client database polling.
type watchNotifier interface {
	waitState() (cg.TopologySnapshot, <-chan struct{}, error)
}

// watchHub broadcasts topology revision updates to all concurrent Watch callers
// via channel closure, keeping persistent-store reads at zero while waiting.
type watchHub struct {
	mu      sync.Mutex
	snap    cg.TopologySnapshot
	hasSnap bool
	stopped bool
	err     error
	ch      chan struct{}
}

func newWatchHub() *watchHub {
	return &watchHub{ch: make(chan struct{})}
}

func (h *watchHub) ensureLocked() {
	if h.ch == nil {
		h.ch = make(chan struct{})
	}
}

func (h *watchHub) waitState() (cg.TopologySnapshot, <-chan struct{}, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.ensureLocked()
	return h.snap, h.ch, h.err
}

func (h *watchHub) publish(snap cg.TopologySnapshot) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.ensureLocked()
	if h.stopped {
		return
	}
	hadErr := h.err != nil
	h.err = nil
	if !h.hasSnap || snap.Revision > h.snap.Revision || (snap.Revision == h.snap.Revision && snap.RingSpec != h.snap.RingSpec) || hadErr {
		if !h.hasSnap || snap.Revision >= h.snap.Revision {
			h.snap = snap
			h.hasSnap = true
		}
		close(h.ch)
		h.ch = make(chan struct{})
	}
}

func (h *watchHub) setError(err error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.ensureLocked()
	if h.stopped || h.err == err {
		return
	}
	h.err = err
	close(h.ch)
	h.ch = make(chan struct{})
}

func (h *watchHub) shutdown() {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.stopped {
		return
	}
	h.stopped = true
	h.err = cg.Unavailable
	h.ensureLocked()
	close(h.ch)
}

func (h *watchHub) latest() (cg.TopologySnapshot, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.snap, h.hasSnap
}

// watchLeader wraps an activeLeader with a watchHub so single-MDS deployments
// also serve concurrent /v1/topology?watch=true requests with zero per-watcher
// polling.
type watchLeader struct {
	activeLeader
	hub *watchHub
}

func newWatchLeader(l activeLeader) *watchLeader {
	return &watchLeader{activeLeader: l, hub: newWatchHub()}
}

func (w *watchLeader) waitState() (cg.TopologySnapshot, <-chan struct{}, error) {
	return w.hub.waitState()
}

func (w *watchLeader) Apply(ctx context.Context, caller string, m mds.Mutation) (mds.MutationReceipt, error) {
	receipt, err := w.activeLeader.Apply(ctx, caller, m)
	if err != nil {
		return receipt, err
	}
	cur, ok := w.hub.latest()
	if !ok || receipt.Revision > cur.Revision {
		refreshCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		snap, snapErr := w.activeLeader.Snapshot(refreshCtx)
		cancel()
		if snapErr == nil {
			w.hub.publish(snap)
		}
	}
	return receipt, nil
}

func (w *watchLeader) Run(ctx context.Context, interval time.Duration) error {
	// Warm the hub once before waiting for updates.
	warmCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	if snap, err := w.activeLeader.Snapshot(warmCtx); err == nil {
		w.hub.publish(snap)
	}
	cancel()

	refreshCtx, cancelRefresh := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		// Single periodic refresh catches background member expirations without
		// multiplying reads by the number of concurrent Watch clients.
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-refreshCtx.Done():
				return
			case <-ticker.C:
				checkCtx, stop := context.WithTimeout(refreshCtx, interval)
				snap, err := w.activeLeader.Snapshot(checkCtx)
				stop()
				if err == nil {
					w.hub.publish(snap)
				}
			}
		}
	}()
	err := w.activeLeader.Run(ctx, interval)
	cancelRefresh()
	w.hub.shutdown()
	<-done
	return err
}
