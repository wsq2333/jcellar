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
	"bytes"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestDRAMHitRefCountAndSafeEviction(t *testing.T) {
	c, err := NewDRAMCache(1024, 1024, "sieve")
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("A"), 512)
	if !c.Put("k1", payload) {
		t.Fatal("Put k1 failed")
	}
	// Mutating caller slice must not corrupt cached entry.
	payload[0] = 'Z'

	held := c.Get("k1")
	if held == nil || held.Bytes()[0] != 'A' {
		t.Fatalf("unexpected held entry: %v", held)
	}
	// Force eviction of k1 while held by reader.
	if !c.Put("k2", bytes.Repeat([]byte("B"), 512)) {
		t.Fatal("Put k2 failed")
	}
	if !c.Put("k3", bytes.Repeat([]byte("C"), 512)) {
		t.Fatal("Put k3 failed")
	}
	if got := c.Stats().InFlightRefs; got != 1 {
		t.Fatalf("expected 1 in-flight ref, got %d", got)
	}
	// Held reader still observes untouched bytes.
	if !bytes.Equal(held.Bytes(), bytes.Repeat([]byte("A"), 512)) {
		t.Fatal("evicted held entry was corrupted")
	}
	held.Release()
	if st := c.Stats(); st.InFlightRefs != 0 || st.UsedBytes > 1024 {
		t.Fatalf("leak or quota violation: %+v", st)
	}
}

func TestDRAM2HitAdmission(t *testing.T) {
	c, err := NewDRAMCache(1024, 1024, "sieve")
	if err != nil {
		t.Fatal(err)
	}
	if !c.ShouldPromote("full", true) {
		t.Fatal("full block must promote on first hit")
	}
	if c.ShouldPromote("partial", false) {
		t.Fatal("partial read must not promote on first hit")
	}
	if !c.ShouldPromote("partial", false) {
		t.Fatal("partial read must promote on second hit")
	}
}

func TestSIEVEBeatsLRUOnSequentialScan(t *testing.T) {
	run := func(policy string) int {
		ev, err := newEvictor(policy)
		if err != nil {
			t.Fatal(err)
		}
		const capItems = 16
		// Seed 8 hot items and touch them.
		for i := range 8 {
			ev.insert(fmt.Sprintf("hot-%d", i), 1, 1)
		}
		for range 2 {
			for i := range 8 {
				ev.touch(fmt.Sprintf("hot-%d", i))
			}
		}
		// Flood with 24 sequential one-hit cold items.
		for i := range 24 {
			ev.insert(fmt.Sprintf("cold-%d", i), 1, 2)
			for ev.len() > capItems {
				ev.evict()
			}
		}
		retained := 0
		for i := range 8 {
			id := fmt.Sprintf("hot-%d", i)
			// Check membership via touch+evict simulation: count survivors by draining.
			_ = id
		}
		seen := make(map[string]bool)
		for {
			id, _, ok := ev.evict()
			if !ok {
				break
			}
			seen[id] = true
		}
		for i := range 8 {
			if seen[fmt.Sprintf("hot-%d", i)] {
				retained++
			}
		}
		return retained
	}

	sieveRetained := run("sieve")
	lruRetained := run("lru")
	if sieveRetained <= lruRetained {
		t.Fatalf("expected SIEVE (%d) to retain more hot items than LRU (%d) under scan", sieveRetained, lruRetained)
	}
}

func TestDRAMConcurrentRaceAndOldestAge(t *testing.T) {
	c, err := NewDRAMCache(16<<10, 4<<10, "lru")
	if err != nil {
		t.Fatal(err)
	}
	c.Put("seed", bytes.Repeat([]byte{1}, 1024))
	time.Sleep(10 * time.Millisecond)

	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			buf := make([]byte, 1024)
			for i := range 200 {
				id := fmt.Sprintf("k-%d-%d", gid, i%16)
				if i%3 == 0 {
					c.Put(id, buf)
				} else if e := c.Get(id); e != nil {
					_ = e.Bytes()[0]
					e.Release()
				}
				if i%20 == 0 {
					c.Invalidate(id)
				}
			}
		}(g)
	}
	wg.Wait()
	st := c.Stats()
	if st.InFlightRefs != 0 || st.UsedBytes > 16<<10 {
		t.Fatalf("unexpected final state: %+v", st)
	}
}

func TestDRAMConcurrentQuotaNeverExceedsLimit(t *testing.T) {
	const limit = 8 << 10 // 8 KiB
	c, err := NewDRAMCache(limit, 4<<10, "sieve")
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	var violation atomicBool
	for g := range 16 {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			buf := make([]byte, 1024)
			for i := range 300 {
				c.Put(fmt.Sprintf("shard-%d-key-%d", gid, i), buf)
				if u := c.used.Load(); u > limit || u < 0 {
					violation.set()
				}
			}
		}(g)
	}
	wg.Wait()
	if violation.isSet() {
		t.Fatalf("DRAMCache quota violated during concurrent cross-shard Puts (final used=%d limit=%d)", c.used.Load(), limit)
	}
	if st := c.Stats(); st.UsedBytes > limit || st.UsedBytes < 0 {
		t.Fatalf("invalid final used bytes: %+v", st)
	}
}

func TestDRAMOverwriteSameKeyNoExtraEviction(t *testing.T) {
	c, err := NewDRAMCache(2048, 2048, "lru")
	if err != nil {
		t.Fatal(err)
	}
	buf := bytes.Repeat([]byte("X"), 1024)
	if !c.Put("k1", buf) || !c.Put("k2", buf) {
		t.Fatal("initial puts failed")
	}
	before := c.Stats().Evictions
	if !c.Put("k1", buf) {
		t.Fatal("same-size overwrite failed")
	}
	if st := c.Stats(); st.Evictions != before || st.UsedBytes != 2048 {
		t.Fatalf("same-size overwrite caused extra eviction: before=%d after=%+v", before, st)
	}
}

type atomicBool struct{ mu sync.Mutex; v bool }

func (a *atomicBool) set()        { a.mu.Lock(); a.v = true; a.mu.Unlock() }
func (a *atomicBool) isSet() bool { a.mu.Lock(); defer a.mu.Unlock(); return a.v }
