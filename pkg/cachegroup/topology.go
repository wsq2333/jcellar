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

package cachegroup

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"
)

// SnapshotSource serves one group per call. Fetch reads a committed snapshot
// at or above minRevision. Watch is a cursor-based long poll: return the
// latest full snapshot if newer than afterRevision, otherwise wait for one.
// Both calls must stop promptly on context cancellation.
type SnapshotSource interface {
	Fetch(ctx context.Context, group string, minRevision uint64) (TopologySnapshot, error)
	Watch(ctx context.Context, group string, afterRevision uint64) (TopologySnapshot, error)
}

type TopologyConfig struct {
	RingSpec                                      string // Empty selects V1.
	GroupID                                       string
	StartupTimeout, FetchTimeout, RecheckInterval time.Duration
	MinBackoff, MaxBackoff                        time.Duration
}

type TopologyStats struct {
	Revision   uint64
	LastSync   time.Time
	Reconnects uint64
	Rejected   map[Status]uint64
}

type topologyRefresh struct {
	done chan struct{}
	err  error
}

// A TopologySubscriber belongs to one mount. Its update loop is the sole
// writer. Readers hold the returned immutable ring for an entire lookup.
type TopologySubscriber struct {
	source  SnapshotSource
	cfg     TopologyConfig
	current atomic.Pointer[RingView]
	stop    context.CancelFunc
	done    chan struct{}
	wake    chan struct{}

	mu          sync.Mutex
	cancelWatch context.CancelFunc
	pending     *topologyRefresh
	cooldownErr error // last failed Fetch, held until the retry timer fires
	stats       TopologyStats
}

// StartTopology waits for the first usable ring; mount controls its lifetime
// after startup. An empty, committed group is a usable ring with no owners.
func StartTopology(mount context.Context, source SnapshotSource, cfg TopologyConfig) (*TopologySubscriber, error) {
	if source == nil || cfg.GroupID == "" || cfg.StartupTimeout <= 0 || cfg.FetchTimeout <= 0 || cfg.RecheckInterval <= 0 || cfg.MinBackoff <= 0 || cfg.MaxBackoff < cfg.MinBackoff {
		return nil, Invalid
	}
	if cfg.RingSpec == "" {
		cfg.RingSpec = RingSpecV1
	}
	if cfg.RingSpec != RingSpecV1 && cfg.RingSpec != RingSpecV2 {
		return nil, Unsupported
	}
	ctx, stop := context.WithCancel(mount)
	s := &TopologySubscriber{source: source, cfg: cfg, stop: stop, done: make(chan struct{}), wake: make(chan struct{}, 1), stats: TopologyStats{Rejected: make(map[Status]uint64)}}
	start, cancel := context.WithTimeout(ctx, cfg.StartupTimeout)
	defer cancel()
	delay := cfg.MinBackoff
	for {
		err := s.fetch(start)
		if err == nil && start.Err() == nil {
			break
		}
		select {
		case <-start.Done():
			stop()
			return nil, fmt.Errorf("initial topology for %q: %w", cfg.GroupID, errors.Join(start.Err(), err))
		case <-time.After(jitter(delay)):
			delay = grow(delay, cfg.MaxBackoff)
		}
	}
	go s.run(ctx)
	return s, nil
}

func (s *TopologySubscriber) Current() *RingView { return s.current.Load() }
func (s *TopologySubscriber) Close()             { s.stop(); <-s.done }

func (s *TopologySubscriber) Stats() TopologyStats {
	s.mu.Lock()
	defer s.mu.Unlock()
	stats := s.stats
	stats.Rejected = maps.Clone(stats.Rejected)
	return stats
}

// Refresh joins a mount-owned fetch. A reader's deadline only bounds its
// own wait. During a failed fetch's cooldown, readers get its error immediately.
func (s *TopologySubscriber) Refresh(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	select {
	case <-s.done:
		s.mu.Unlock()
		return context.Canceled
	default:
	}
	if err := s.cooldownErr; err != nil {
		s.mu.Unlock()
		return err
	}
	call := s.pending
	if call == nil {
		call = &topologyRefresh{done: make(chan struct{})}
		s.pending = call
		select {
		case s.wake <- struct{}{}:
		default:
		}
		if s.cancelWatch != nil {
			s.cancelWatch()
		}
	}
	s.mu.Unlock()
	select {
	case <-call.done:
		return call.err
	case <-ctx.Done():
		return ctx.Err()
	case <-s.done:
		return context.Canceled
	}
}

// accept publishes validation state and endpoints as one immutable object.
func (s *TopologySubscriber) accept(next TopologySnapshot, authoritative bool) error {
	var old SnapshotView
	var revision uint64
	if ring := s.Current(); ring != nil {
		old = ring.view
		revision = ring.Revision()
	}
	view, status := old.Update(next, s.cfg.GroupID, s.cfg.RingSpec)
	var ring *RingView
	if status == OK && next.Revision < revision && authoritative {
		status = StaleRoute
	}
	if status == OK && next.Revision > revision {
		ring, status = BuildRing(view)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if status != OK {
		s.stats.Rejected[status]++
		return status
	}
	if ring != nil {
		s.current.Store(ring)
		s.stats.Revision = ring.Revision()
	}
	if next.Revision >= revision {
		s.stats.LastSync = time.Now()
	}
	return nil
}

func (s *TopologySubscriber) fetch(parent context.Context) error {
	var revision uint64
	if ring := s.Current(); ring != nil {
		revision = ring.Revision()
	}
	ctx, cancel := context.WithTimeout(parent, s.cfg.FetchTimeout)
	defer cancel()
	next, err := s.source.Fetch(ctx, s.cfg.GroupID, revision)
	if err != nil {
		return err
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	return s.accept(next, true)
}

func (s *TopologySubscriber) run(ctx context.Context) {
	defer close(s.done)
	watchDelay := s.cfg.MinBackoff
	for ctx.Err() == nil {
		// Serialize the pending check and installation of the cancellation
		// function so a refresh cannot miss a just-starting long poll.
		watch, cancel := context.WithTimeout(ctx, s.cfg.RecheckInterval)
		s.mu.Lock()
		startWatch := s.pending == nil
		s.cancelWatch = cancel
		s.mu.Unlock()
		if startWatch {
			rev := s.Current().Revision()
			next, err := s.source.Watch(watch, s.cfg.GroupID, rev)
			silentTimeout := errors.Is(watch.Err(), context.DeadlineExceeded)
			if err == nil {
				err = watch.Err()
			}
			if err == nil {
				err = s.accept(next, false)
			}
			cancel()
			s.mu.Lock()
			s.cancelWatch = nil
			requested := s.pending != nil
			s.mu.Unlock()
			if ctx.Err() != nil {
				return
			}
			if silentTimeout || (err == nil && next.Revision > rev) {
				watchDelay = s.cfg.MinBackoff
				if !silentTimeout && !requested {
					continue
				}
			}
			if !requested && !silentTimeout {
				s.mu.Lock()
				s.stats.Reconnects++
				s.mu.Unlock()
				// Pace a broken or lagging endpoint even if Fetch succeeds
				// but the next Watch immediately terminates again.
				if !s.backoff(ctx, watchDelay) {
					return
				}
				watchDelay = grow(watchDelay, s.cfg.MaxBackoff)
			}
		} else {
			cancel()
		}

		fetchDelay := s.cfg.MinBackoff
		for ctx.Err() == nil {
			err := s.fetch(ctx)
			s.mu.Lock()
			s.cooldownErr = err
			if call := s.pending; call != nil {
				call.err = err
				close(call.done)
				s.pending = nil
				select {
				case <-s.wake:
				default:
				}
			}
			s.mu.Unlock()
			if err == nil {
				break
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(jitter(fetchDelay)):
			}
			s.mu.Lock()
			s.cooldownErr = nil
			s.mu.Unlock()
			fetchDelay = grow(fetchDelay, s.cfg.MaxBackoff)
		}
	}
}

func (s *TopologySubscriber) backoff(ctx context.Context, delay time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-s.wake:
		return true
	case <-time.After(jitter(delay)):
		return true
	}
}

func grow(d, limit time.Duration) time.Duration {
	if d >= limit-d {
		return limit
	}
	return d * 2
}

func jitter(d time.Duration) time.Duration {
	return d - time.Duration(rand.Int64N(int64(d/2)+1))
}
