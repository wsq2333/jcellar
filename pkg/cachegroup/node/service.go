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

package node

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
	"github.com/wsq2333/jcellar/pkg/cachegroup/auth"
	"github.com/wsq2333/jcellar/pkg/cachegroup/rpc"
)

type Config struct {
	Mode                                                                Mode   // fs_cache (default) or kv_cache
	Eviction                                                            string // "" uses mode default (sieve for fs_cache, lru for kv_cache)
	Directory                                                           string
	Directories                                                         []string // optional multi-NVMe root list; overrides Directory when set
	DRAMBytes, MaxDRAMEntryBytes                                        int64    // optional L1 DRAM cache limits (0 disables L1)
	DiskBytes, WorkBytes, BackgroundBytes                               int64
	MaxJobs, BackgroundJobs, BackgroundWorkers, MaxWaiters, MaxRequests int
	WorkTimeout                                                         time.Duration
	MaxConns                                                            int // optional HTTP listener conn limit (0 defaults to MaxRequests)
}
type Stats struct {
	CachedHits, CachedMisses, CachedBytes                 uint64
	L1Hits, L1Misses, L1Evictions, L2Hits                 uint64
	DRAMUsedBytes                                         int64
	OldestAgeSeconds                                      float64
	Load, Through                                         auth.SourceRead
	Merged, Corrupt, Published, PublishFailed, LoadFailed uint64
	BusyMaxRequests, BusyDiskReads, BusyMaxWaiters        uint64
	BusyFlightCanceled                                    uint64
	BusyMaxJobs, BusyWorkBytes                            uint64
	BusyBgJobs, BusyBgBytes, BusyBgDisk                   uint64
	BusyServerStreams, BusyServerInFlight                 uint64
	BusyAssemblyBytes, BusyServerWriteQueue               uint64
	PublishFailedENOSPC, PublishFailedCanceled            uint64
	PublishFailedDeadline, PublishFailedOther             uint64
}
type policy interface {
	Authorize(auth.Peer, cg.Request) error
	ReadBlockForPeer(context.Context, auth.Peer, cg.Request, *auth.SourceRead) ([]byte, error)
}
type store interface {
	read(block) ([]byte, cg.Status)
	publishContext(context.Context, block, []byte) error
}
type rangeStore interface {
	readRange(block, cg.BlockRange) ([]byte, cg.Status)
}
type flight struct {
	ctx        context.Context
	cancel     context.CancelFunc
	ready      chan struct{}
	data       []byte
	status     cg.Status
	background bool // an admitted SubmitLoad owns the work independently of readers
	waiters    int
	finished   bool
}
type Node struct {
	cfg                Config
	mode               Mode
	transportPolicy    *auth.Policy
	policy             policy
	l1                 *DRAMCache
	disk               store
	owned              *multiDisk
	ctx                context.Context
	cancel             context.CancelFunc
	mu                 sync.Mutex
	jobs               map[block]*flight
	count              int
	used               int64
	draining, closed   bool
	workers            chan struct{}
	requests           chan struct{}
	diskReads          chan struct{}
	wg                 sync.WaitGroup
	stats              Stats
	busyMaxRequests    atomic.Uint64
	busyDiskReads      atomic.Uint64
	busyMaxWaiters     atomic.Uint64
	busyFlightCanceled atomic.Uint64
	busyMaxJobs        atomic.Uint64
	busyWorkBytes      atomic.Uint64
	busyBgJobs         atomic.Uint64
	busyBgBytes        atomic.Uint64
	busyBgDisk         atomic.Uint64
	pubFailENOSPC      atomic.Uint64
	pubFailCanceled    atomic.Uint64
	pubFailDeadline    atomic.Uint64
	pubFailOther       atomic.Uint64
	binarySrv          atomic.Pointer[rpc.Server]
}

func Open(c Config, p *auth.Policy) (*Node, error) {
	if p == nil || c.MaxJobs <= c.BackgroundJobs || c.BackgroundJobs < 1 || c.BackgroundWorkers < 1 || c.BackgroundWorkers > c.BackgroundJobs || c.WorkBytes <= c.BackgroundBytes || c.BackgroundBytes < 1 || c.MaxRequests < 1 || c.MaxWaiters < 1 || c.MaxConns < 0 || c.WorkTimeout <= 0 {
		return nil, cg.Invalid
	}
	mode, err := normalizeMode(c.Mode)
	if err != nil {
		return nil, err
	}
	evPolicy := c.Eviction
	if evPolicy == "" {
		evPolicy = mode.DefaultEviction()
	}
	l1, err := NewDRAMCache(c.DRAMBytes, c.MaxDRAMEntryBytes, evPolicy)
	if err != nil {
		return nil, err
	}
	roots := c.Directories
	if len(roots) == 0 && c.Directory != "" {
		roots = []string{c.Directory}
	}
	d, err := openDisksWithMode(roots, c.DiskBytes, mode)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Node{cfg: c, mode: mode, transportPolicy: p, policy: p, l1: l1, disk: d, owned: d, ctx: ctx, cancel: cancel, jobs: make(map[block]*flight), workers: make(chan struct{}, c.BackgroundWorkers), requests: make(chan struct{}, c.MaxRequests), diskReads: make(chan struct{}, c.MaxRequests)}, nil
}
func (n *Node) Mode() Mode  { return n.mode }
func (n *Node) Active() int { n.mu.Lock(); defer n.mu.Unlock(); return len(n.jobs) }
func (n *Node) Stats() Stats {
	n.mu.Lock()
	st := n.stats
	n.mu.Unlock()
	if n.l1 != nil {
		ls := n.l1.Stats()
		st.L1Hits = ls.Hits
		st.L1Misses = ls.Misses
		st.L1Evictions = ls.Evictions
		st.DRAMUsedBytes = ls.UsedBytes
		st.OldestAgeSeconds = ls.OldestAgeSeconds
	}
	st.BusyMaxRequests = n.busyMaxRequests.Load()
	st.BusyDiskReads = n.busyDiskReads.Load()
	st.BusyMaxWaiters = n.busyMaxWaiters.Load()
	st.BusyFlightCanceled = n.busyFlightCanceled.Load()
	st.BusyMaxJobs = n.busyMaxJobs.Load()
	st.BusyWorkBytes = n.busyWorkBytes.Load()
	st.BusyBgJobs = n.busyBgJobs.Load()
	st.BusyBgBytes = n.busyBgBytes.Load()
	st.BusyBgDisk = n.busyBgDisk.Load()
	if srv := n.binarySrv.Load(); srv != nil {
		ss := srv.Stats()
		st.BusyServerStreams = ss.BusyStreams
		st.BusyServerInFlight = ss.BusyInFlight
		st.BusyAssemblyBytes = ss.BusyAssemblyBytes
		st.BusyServerWriteQueue = ss.BusyWriteQueue
	}
	st.PublishFailedENOSPC = n.pubFailENOSPC.Load()
	st.PublishFailedCanceled = n.pubFailCanceled.Load()
	st.PublishFailedDeadline = n.pubFailDeadline.Load()
	st.PublishFailedOther = n.pubFailOther.Load()
	return st
}
func (n *Node) Drain() { n.mu.Lock(); n.draining = true; n.mu.Unlock() }

// WaitDrained runs after Drain closes admission under mu. All child work
// and response flushes hold references until their own completion.
func (n *Node) WaitDrained() { n.Drain(); n.wg.Wait() }
func (n *Node) Close() error {
	n.mu.Lock()
	n.closed = true
	n.cancel()
	n.mu.Unlock()
	n.wg.Wait()
	return n.owned.close()
}
func failure(err error) cg.Status {
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return cg.Deadline
	case errors.Is(err, context.Canceled):
		return cg.Canceled
	}
	var s cg.Status
	if errors.As(err, &s) {
		return s
	}
	return cg.SourceError
}
func answer(s cg.Status) cg.Reply { return cg.Reply{Status: s} }

// A local filesystem read may outlive an RPC deadline. Keep the disk slot
// and shutdown reference until the syscall actually finishes.
func (n *Node) lookup(ctx context.Context, b block, rng cg.BlockRange, wantRange bool) ([]byte, cg.Status) {
	select {
	case n.diskReads <- struct{}{}:
	default:
		n.busyDiskReads.Add(1)
		return nil, cg.Busy
	}
	done := make(chan cg.Reply, 1)
	n.wg.Add(1)
	go func() {
		defer n.wg.Done()
		var data []byte
		var status cg.Status
		if rs, ok := n.disk.(rangeStore); wantRange && ok {
			data, status = rs.readRange(b, rng)
		} else {
			data, status = n.disk.read(b)
		}
		<-n.diskReads
		done <- cg.Reply{Status: status, Bytes: data}
	}()
	select {
	case <-ctx.Done():
		return nil, failure(ctx.Err())
	case <-n.ctx.Done():
		return nil, cg.Canceled
	case result := <-done:
		return result.Bytes, result.Status
	}
}

func (n *Node) Handle(ctx context.Context, peer auth.Peer, r cg.Request) cg.Reply {
	if err := n.policy.Authorize(peer, r); err != nil {
		return answer(failure(err))
	}
	// Top-layer mode gate: kv_cache nodes never serve POSIX ops (I6 / I7).
	if n.mode == ModeKVCache {
		return answer(cg.Unsupported)
	}
	n.mu.Lock()
	if n.closed || n.draining {
		n.mu.Unlock()
		return answer(cg.StaleRoute)
	}
	n.wg.Add(1)
	n.mu.Unlock()
	defer n.wg.Done()
	select {
	case n.requests <- struct{}{}:
		defer func() { <-n.requests }()
	default:
		n.busyMaxRequests.Add(1)
		return answer(cg.Busy)
	}
	deadline := time.Now().Add(n.cfg.WorkTimeout)
	if r.Deadline.Before(deadline) {
		deadline = r.Deadline
	}
	ctx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return answer(failure(err))
	}
	b := block{r.GroupID, r.Key}
	wantRange := r.Operation == cg.ReadCached || r.Operation == cg.ReadThrough
	var blockID string
	if n.l1.Enabled() {
		blockID = b.id()
		if r.Operation != cg.SubmitLoad {
			if e := n.l1.Get(blockID); e != nil {
				if err := ctx.Err(); err != nil {
					e.Release()
					return answer(failure(err))
				}
				// Re-check authorization before delivering an L1 hit (I5).
				if err := n.policy.Authorize(peer, r); err != nil {
					e.Release()
					return answer(failure(err))
				}
				sub, ok := e.Range(r.Range)
				if !ok {
					e.Release()
					return answer(cg.Invalid)
				}
				out := make([]byte, len(sub))
				copy(out, sub)
				e.Release()
				if r.Operation == cg.ReadCached {
					n.mu.Lock()
					n.stats.CachedHits++
					n.stats.CachedBytes += uint64(r.Range.Length)
					n.mu.Unlock()
				}
				return cg.Reply{Status: cg.Data, Bytes: out}
			}
		}
	}
	_, isRange := n.disk.(rangeStore)
	data, st := n.lookup(ctx, b, r.Range, wantRange)
	if err := ctx.Err(); err != nil {
		return answer(failure(err))
	}
	if st == cg.Canceled || st == cg.Deadline || st == cg.Busy {
		return answer(st)
	}
	if st == cg.Corrupt {
		if n.l1.Enabled() {
			n.l1.Invalidate(blockID)
		}
		n.mu.Lock()
		n.stats.Corrupt++
		n.mu.Unlock()
	}
	if st == cg.Data {
		if err := ctx.Err(); err != nil {
			return answer(failure(err))
		}
		if err := n.policy.Authorize(peer, r); err != nil {
			return answer(failure(err))
		}
		if r.Operation == cg.SubmitLoad {
			return answer(cg.Resident)
		}
		isFull := r.Range.Offset == 0 && r.Range.Length == b.key.BlockLength
		if n.l1.Enabled() && isFull {
			n.l1.Put(blockID, data)
		}
		n.mu.Lock()
		n.stats.L2Hits++
		if r.Operation == cg.ReadCached {
			n.stats.CachedHits++
			n.stats.CachedBytes += uint64(r.Range.Length)
		}
		n.mu.Unlock()
		if wantRange && isRange {
			// readRange already returns a freshly owned slice of exact length r.Range.Length.
			return cg.Reply{Status: cg.Data, Bytes: data}
		}
		return portion(data, r.Range)
	}
	if st == cg.Miss || st == cg.Unavailable {
		if n.l1.Enabled() {
			n.l1.Invalidate(blockID)
		}
	}
	if r.Operation == cg.ReadCached {
		if st == cg.Miss {
			n.mu.Lock()
			n.stats.CachedMisses++
			n.mu.Unlock()
		}
		return answer(st)
	}
	// A non-readable cache disk must not suppress an authorized source read.
	if st == cg.Unavailable && r.Operation == cg.SubmitLoad {
		n.busyBgDisk.Add(1)
		return answer(cg.Busy)
	}
	n.mu.Lock()
	if err := ctx.Err(); err != nil {
		n.mu.Unlock()
		return answer(failure(err))
	}
	if n.closed || n.draining {
		n.mu.Unlock()
		return answer(cg.StaleRoute)
	}
	j := n.jobs[b]
	if j != nil {
		flightCanceled := j.ctx.Err() != nil
		waitersFull := r.Operation == cg.ReadThrough && j.waiters >= n.cfg.MaxWaiters
		if flightCanceled || waitersFull {
			n.mu.Unlock()
			if flightCanceled {
				n.busyFlightCanceled.Add(1)
			} else {
				n.busyMaxWaiters.Add(1)
			}
			return answer(cg.Busy)
		}
		n.stats.Merged++
	} else {
		limit, count := n.cfg.WorkBytes, n.cfg.MaxJobs
		if r.Operation == cg.SubmitLoad {
			diskLimit := n.cfg.DiskBytes
			if n.owned != nil {
				diskLimit = n.owned.perDiskLimit()
			}
			if blockDiskSize(b.key.BlockLength) > diskLimit || (n.owned != nil && !n.owned.pick(b).canPublish()) {
				n.mu.Unlock()
				n.busyBgDisk.Add(1)
				return answer(cg.Busy)
			}
			limit, count = n.cfg.BackgroundBytes, n.cfg.BackgroundJobs
		}
		size := int64(b.key.BlockLength)
		jobsFull := n.count >= count
		bytesFull := size > limit-n.used
		if jobsFull || bytesFull {
			n.mu.Unlock()
			if r.Operation == cg.SubmitLoad {
				if jobsFull {
					n.busyBgJobs.Add(1)
				} else {
					n.busyBgBytes.Add(1)
				}
			} else {
				if jobsFull {
					n.busyMaxJobs.Add(1)
				} else {
					n.busyWorkBytes.Add(1)
				}
			}
			return answer(cg.Busy)
		}
		deadline := time.Now().Add(n.cfg.WorkTimeout)
		if r.Operation == cg.ReadThrough && r.Deadline.Before(deadline) {
			deadline = r.Deadline
		}
		work, stop := context.WithDeadline(n.ctx, deadline)
		sourceReq := r
		sourceReq.Deadline = deadline
		j = &flight{ctx: work, cancel: stop, ready: make(chan struct{})}
		n.jobs[b] = j
		n.used += size
		n.count++
		n.wg.Add(1)
		go n.fill(b, j, peer, sourceReq)
	}
	if r.Operation == cg.SubmitLoad {
		j.background = true
		n.mu.Unlock()
		return answer(cg.Accepted)
	}
	j.waiters++
	n.mu.Unlock()
	defer func() {
		n.mu.Lock()
		defer n.mu.Unlock()
		j.waiters--
		if j.waiters == 0 {
			if !j.background && j.status == "" {
				j.cancel()
			}
			if j.finished {
				n.release(b)
			}
		}
	}()
	select {
	case <-ctx.Done():
		return answer(failure(ctx.Err()))
	case <-n.ctx.Done():
		return answer(cg.Canceled)
	case <-j.ready:
	}
	if err := ctx.Err(); err != nil {
		return answer(failure(err))
	}
	if err := n.policy.Authorize(peer, r); err != nil {
		return answer(failure(err))
	}
	if j.status != cg.Data {
		return answer(j.status)
	}
	return portion(j.data, r.Range)
}
func portion(data []byte, r cg.BlockRange) cg.Reply {
	// Detach the reply so a slow network writer cannot pin the whole flight.
	return cg.Reply{Status: cg.Data, Bytes: bytes.Clone(data[r.Offset : r.Offset+r.Length])}
}
func (n *Node) release(b block) { n.count--; n.used -= int64(b.key.BlockLength) }

func (n *Node) fill(b block, j *flight, peer auth.Peer, r cg.Request) {
	defer n.wg.Done()
	bg := r.Operation == cg.SubmitLoad
	if bg {
		select {
		case n.workers <- struct{}{}:
			defer func() { <-n.workers }()
		case <-j.ctx.Done():
		}
	}
	var data []byte
	var st cg.Status
	var meter auth.SourceRead
	write := false
	if err := j.ctx.Err(); err != nil {
		st = failure(err)
	} else if err := n.policy.Authorize(peer, r); err != nil {
		st = failure(err)
	} else if bg && n.owned != nil && !n.owned.pick(b).canPublish() {
		// A previous worker may have filled this disk while we waited.
		n.busyBgDisk.Add(1)
		st = cg.Busy
	} else {
		data, st = n.disk.read(b)
		if st != cg.Data {
			var err error
			data, err = n.policy.ReadBlockForPeer(j.ctx, peer, r, &meter)
			switch {
			case err != nil:
				st = failure(err)
			case uint64(len(data)) != uint64(b.key.BlockLength):
				st = cg.Corrupt
			default:
				st = cg.Data
				write = true
			}
		}
	}
	if j.ctx.Err() != nil {
		st = failure(j.ctx.Err())
	}
	if st != cg.Data {
		data = nil
	}
	n.mu.Lock()
	m := &n.stats.Through
	if bg {
		m = &n.stats.Load
	}
	m.Gets += meter.Gets
	m.Bytes += meter.Bytes
	j.data = data
	j.status = st
	close(j.ready)
	n.mu.Unlock()
	var writeErr error
	if write && st == cg.Data {
		writeErr = n.disk.publishContext(j.ctx, b, data)
	}
	n.mu.Lock()
	if st != cg.Data {
		n.stats.LoadFailed++
	}
	if write && st == cg.Data {
		if writeErr != nil {
			n.stats.PublishFailed++
			switch {
			case errors.Is(writeErr, syscall.ENOSPC):
				n.pubFailENOSPC.Add(1)
			case errors.Is(writeErr, context.Canceled):
				n.pubFailCanceled.Add(1)
			case errors.Is(writeErr, context.DeadlineExceeded):
				n.pubFailDeadline.Add(1)
			default:
				n.pubFailOther.Add(1)
			}
		} else {
			n.stats.Published++
			if n.l1.Enabled() {
				// Promote to L1 only after atomic L2 publish succeeded (I4).
				n.l1.Put(b.id(), data)
			}
		}
	}
	delete(n.jobs, b)
	j.finished = true
	j.cancel()
	if j.waiters == 0 {
		n.release(b)
	}
	n.mu.Unlock()
}
