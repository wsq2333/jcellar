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
	"sync"
	"sync/atomic"
	"time"

	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
)

const (
	dramShards          = 64
	defaultMaxDRAMEntry = 4 << 20 // 4 MiB
	maxSeenPerShard     = 4096
)

// DRAMEntry holds an immutable, already-verified block in L1 DRAM.
// Callers must call Release exactly once when finished reading Bytes().
type DRAMEntry struct {
	id     string
	data   []byte
	size   int64
	refs   atomic.Int32
	parent *DRAMCache
}

// Bytes returns the read-only cached payload slice. Callers must not mutate it.
func (e *DRAMEntry) Bytes() []byte { return e.data }

// Range returns a read-only sub-slice for r. Caller must retain e until copied/sent.
func (e *DRAMEntry) Range(r cg.BlockRange) ([]byte, bool) {
	if r.Length == 0 || uint64(r.Offset)+uint64(r.Length) > uint64(len(e.data)) {
		return nil, false
	}
	return e.data[r.Offset : r.Offset+r.Length], true
}

// Release drops one reference; the underlying slice becomes GC-eligible when refs reaches 0.
func (e *DRAMEntry) Release() {
	if e == nil {
		return
	}
	if e.parent != nil {
		e.parent.inFlight.Add(-1)
	}
	if e.refs.Add(-1) == 0 {
		e.data = nil
	}
}

func (e *DRAMEntry) dropCacheRef() {
	if e.refs.Add(-1) == 0 {
		e.data = nil
	}
}

// DRAMStats captures L1 DRAM metrics aligned with I14.
type DRAMStats struct {
	UsedBytes        int64
	Hits             uint64
	Misses           uint64
	Evictions        uint64
	OldestAgeSeconds float64
	InFlightRefs     int64
}

type dramShard struct {
	mu        sync.Mutex
	entries   map[string]*DRAMEntry
	ev        evictor
	seen      map[string]struct{}
	hits      uint64
	misses    uint64
	evictions uint64
}

// DRAMCache is a 64-shard, mode-agnostic L1 in-memory block cache with
// reference-counted immutable entries and pluggable SIEVE / LRU eviction.
type DRAMCache struct {
	limit    int64
	maxEntry int64
	used     atomic.Int64
	inFlight atomic.Int64
	shards   [dramShards]dramShard
}

func NewDRAMCache(limit, maxEntry int64, eviction string) (*DRAMCache, error) {
	if limit < 0 {
		return nil, cg.Invalid
	}
	if maxEntry <= 0 {
		maxEntry = defaultMaxDRAMEntry
	}
	c := &DRAMCache{limit: limit, maxEntry: maxEntry}
	for i := range c.shards {
		ev, err := newEvictor(eviction)
		if err != nil {
			return nil, err
		}
		c.shards[i] = dramShard{
			entries: make(map[string]*DRAMEntry),
			ev:      ev,
			seen:    make(map[string]struct{}),
		}
	}
	return c, nil
}

func (c *DRAMCache) Enabled() bool {
	return c != nil && c.limit > 0
}

// Get returns a ref-counted handle if id is resident in L1.
// Caller must invoke entry.Release() when done.
func (c *DRAMCache) Get(id string) *DRAMEntry {
	if !c.Enabled() {
		return nil
	}
	s := &c.shards[shardIndex(id)]
	s.mu.Lock()
	e := s.entries[id]
	if e != nil {
		e.refs.Add(1)
		c.inFlight.Add(1)
		s.ev.touch(id)
		s.hits++
		s.mu.Unlock()
		return e
	}
	s.misses++
	s.mu.Unlock()
	return nil
}

// ShouldPromote implements 2-hit admission for partial range reads so
// sequential one-hit cold scans do not thrash L1 DRAM.
func (c *DRAMCache) ShouldPromote(id string, isFullBlock bool) bool {
	if !c.Enabled() {
		return false
	}
	if isFullBlock {
		return true
	}
	s := &c.shards[shardIndex(id)]
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.seen[id]; ok {
		delete(s.seen, id)
		return true
	}
	if len(s.seen) >= maxSeenPerShard {
		clear(s.seen)
	}
	s.seen[id] = struct{}{}
	return false
}

// Put copies data into an immutable ref-counted L1 entry (evicting as needed).
// Returns false if skipped due to size limit or disabled cache.
func (c *DRAMCache) Put(id string, data []byte) bool {
	if !c.Enabled() {
		return false
	}
	size := int64(len(data))
	if size == 0 || size > c.maxEntry || size > c.limit {
		return false
	}
	// Make an owned immutable copy so callers may reuse/mutate their slice safely.
	copied := make([]byte, len(data))
	copy(copied, data)
	return c.putOwned(id, copied)
}

func (c *DRAMCache) tryReserve(n int64) bool {
	for {
		cur := c.used.Load()
		if cur+n > c.limit {
			return false
		}
		if c.used.CompareAndSwap(cur, cur+n) {
			return true
		}
	}
}

func (c *DRAMCache) putOwned(id string, data []byte) bool {
	size := int64(len(data))
	idx := shardIndex(id)
	s := &c.shards[idx]
	now := time.Now().UnixNano()

	// Fast path: replacing an existing entry with same/smaller size never needs eviction.
	s.mu.Lock()
	if old := s.entries[id]; old != nil {
		if size <= old.size {
			s.ev.remove(id)
			e := &DRAMEntry{id: id, data: data, size: size, parent: c}
			e.refs.Store(1)
			s.entries[id] = e
			s.ev.insert(id, size, now)
			c.used.Add(size - old.size)
			old.dropCacheRef()
			s.mu.Unlock()
			return true
		}
		s.ev.remove(id)
		delete(s.entries, id)
		c.used.Add(-old.size)
		old.dropCacheRef()
	}
	s.mu.Unlock()

	// Atomically reserve quota via CAS before publishing so concurrent cross-shard
	// Puts can never push c.used above c.limit (strict I11).
	reserved := false
	for attempt := range dramShards {
		if c.tryReserve(size) {
			reserved = true
			break
		}
		target := &c.shards[(idx+attempt)%dramShards]
		c.evictFromShard(target, size)
		if c.tryReserve(size) {
			reserved = true
			break
		}
	}
	if !reserved {
		return false
	}

	s.mu.Lock()
	if old := s.entries[id]; old != nil {
		s.ev.remove(id)
		delete(s.entries, id)
		c.used.Add(-old.size)
		old.dropCacheRef()
	}
	e := &DRAMEntry{id: id, data: data, size: size, parent: c}
	e.refs.Store(1)
	s.entries[id] = e
	s.ev.insert(id, size, now)
	s.mu.Unlock()
	return true
}

func (c *DRAMCache) evictFromShard(s *dramShard, need int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for c.used.Load()+need > c.limit {
		evID, evSize, ok := s.ev.evict()
		if !ok {
			return
		}
		if e := s.entries[evID]; e != nil {
			delete(s.entries, evID)
			c.used.Add(-evSize)
			s.evictions++
			e.dropCacheRef()
		}
	}
}

// Invalidate removes id from L1 (called when L2 detects corruption or evicts on I/O error).
func (c *DRAMCache) Invalidate(id string) {
	if !c.Enabled() {
		return
	}
	s := &c.shards[shardIndex(id)]
	s.mu.Lock()
	if e := s.entries[id]; e != nil {
		delete(s.entries, id)
		s.ev.remove(id)
		c.used.Add(-e.size)
		e.dropCacheRef()
	}
	s.mu.Unlock()
}

func (c *DRAMCache) Stats() DRAMStats {
	if c == nil {
		return DRAMStats{}
	}
	now := time.Now().UnixNano()
	st := DRAMStats{
		UsedBytes:    c.used.Load(),
		InFlightRefs: c.inFlight.Load(),
	}
	var maxAge time.Duration
	for i := range c.shards {
		s := &c.shards[i]
		s.mu.Lock()
		st.Hits += s.hits
		st.Misses += s.misses
		st.Evictions += s.evictions
		if age := s.ev.oldestAge(now); age > maxAge {
			maxAge = age
		}
		s.mu.Unlock()
	}
	st.OldestAgeSeconds = maxAge.Seconds()
	return st
}
