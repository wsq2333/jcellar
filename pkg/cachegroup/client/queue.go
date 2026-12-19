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

package client

import (
	"context"
	"math/rand/v2"
	"sync"
	"time"

	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
)

type QueueConfig struct {
	Capacity, Workers, Attempts int
	TTL, Attempt, Backoff       time.Duration
}
type QueueStats struct{ Admitted, Merged, Full, Calls, Retries, Done, Failed, Expired, Abandoned uint64 }
type intent struct {
	k     cg.BlockKey
	until time.Time
}
type Queue struct {
	cfg     QueueConfig
	group   string
	topo    Topology
	rpc     RPC
	ctx     context.Context
	cancel  context.CancelFunc
	mu      sync.Mutex
	pending map[cg.BlockKey]bool
	jobs    chan intent
	wg      sync.WaitGroup
	stats   QueueStats
}

func NewQueue(parent context.Context, group string, t Topology, r RPC, c QueueConfig) (*Queue, error) {
	if group == "" || t == nil || r == nil || c.Capacity < 1 || c.Workers < 1 || c.Workers > c.Capacity || c.Attempts < 1 || c.TTL <= 0 || c.Attempt <= 0 || c.Backoff <= 0 {
		return nil, cg.Invalid
	}
	ctx, cancel := context.WithCancel(parent)
	q := &Queue{cfg: c, group: group, topo: t, rpc: r, ctx: ctx, cancel: cancel, pending: make(map[cg.BlockKey]bool), jobs: make(chan intent, c.Capacity)}
	for i := 0; i < c.Workers; i++ {
		q.wg.Add(1)
		go q.worker()
	}
	return q, nil
}
func (q *Queue) TrySubmit(k cg.BlockKey) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.ctx.Err() != nil {
		return false
	}
	if q.pending[k] {
		q.stats.Merged++
		return true
	}
	if len(q.pending) >= q.cfg.Capacity {
		q.stats.Full++
		return false
	}
	q.pending[k] = true
	q.stats.Admitted++
	q.jobs <- intent{k, time.Now().Add(q.cfg.TTL)}
	return true
}
func (q *Queue) Pending() int      { q.mu.Lock(); defer q.mu.Unlock(); return len(q.pending) }
func (q *Queue) Stats() QueueStats { q.mu.Lock(); defer q.mu.Unlock(); return q.stats }
func (q *Queue) Close() {
	q.cancel()
	q.wg.Wait()
	q.mu.Lock()
	defer q.mu.Unlock()
	q.stats.Abandoned += uint64(len(q.pending))
	clear(q.pending)
	for len(q.jobs) > 0 {
		<-q.jobs
	}
}
func (q *Queue) worker() {
	defer q.wg.Done()
	for q.ctx.Err() == nil {
		select {
		case <-q.ctx.Done():
			return
		case j := <-q.jobs:
			st := q.run(j)
			q.mu.Lock()
			delete(q.pending, j.k)
			switch st {
			case cg.Accepted, cg.Resident:
				q.stats.Done++
			case cg.Deadline:
				q.stats.Expired++
			case cg.Canceled:
				q.stats.Abandoned++
			default:
				q.stats.Failed++
			}
			q.mu.Unlock()
		}
	}
}
func (q *Queue) run(j intent) cg.Status {
	ctx, stop := context.WithDeadline(q.ctx, j.until)
	defer stop()
	delay := min(q.cfg.Backoff, q.cfg.TTL)
	for attempt := 0; attempt < q.cfg.Attempts; attempt++ {
		if q.ctx.Err() != nil {
			return cg.Canceled
		}
		if ctx.Err() != nil {
			return cg.Deadline
		}
		st := cg.StaleRoute
		if v := q.topo.Current(); v != nil && v.GroupID() == q.group {
			if m, ok := v.Owner(j.k); ok {
				c, cancel := context.WithTimeout(ctx, q.cfg.Attempt)
				deadline, _ := c.Deadline()
				req := cg.Request{Operation: cg.SubmitLoad, GroupID: q.group, Major: cg.ProtocolMajor, Key: j.k, SeenRevision: v.Revision(), Deadline: deadline}
				q.mu.Lock()
				q.stats.Calls++
				if attempt > 0 {
					q.stats.Retries++
				}
				q.mu.Unlock()
				_, st = req.Result(q.rpc.Call(c, m, req))
				cancel()
			}
		}
		if q.ctx.Err() != nil {
			return cg.Canceled
		}
		if ctx.Err() != nil {
			return cg.Deadline
		}
		switch st {
		case cg.Busy, cg.Unavailable, cg.StaleRoute, cg.Deadline:
		default:
			return st
		}
		if attempt+1 == q.cfg.Attempts {
			return cg.Unavailable
		}
		timer := time.NewTimer(delay - time.Duration(rand.Int64N(int64(delay/2)+1)))
		select {
		case <-ctx.Done():
			timer.Stop()
		case <-timer.C:
		}
		delay += min(delay, q.cfg.TTL-delay)
	}
	return cg.Unavailable
}
