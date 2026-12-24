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
	"errors"
	"sync"
	"syscall"
	"testing"

	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
	"github.com/wsq2333/jcellar/pkg/cachegroup/auth"
)

type stubErrStore struct{ err error }

func (s stubErrStore) read(block) ([]byte, cg.Status)                      { return nil, cg.Miss }
func (s stubErrStore) publishContext(context.Context, block, []byte) error { return s.err }

type fixedSource struct {
	data []byte
}

func (f fixedSource) Authorize(auth.Peer, cg.Request) error { return nil }
func (f fixedSource) ReadBlockForPeer(_ context.Context, _ auth.Peer, _ cg.Request, m *auth.SourceRead) ([]byte, error) {
	m.Gets = 1
	m.Bytes = uint64(len(f.data))
	return f.data, nil
}

func TestNodeBusyAndPublishFailureReasons(t *testing.T) {
	c := config(t)
	c.MaxRequests = 1
	c.MaxJobs = 2
	c.BackgroundJobs = 1
	c.WorkBytes = 4
	c.BackgroundBytes = 2
	c.MaxWaiters = 1
	n, err := Open(c, new(auth.Policy))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Close() })
	n.policy = fixedSource{data: []byte("abcd")}

	// 1. BusyMaxRequests when request semaphore is saturated.
	req := request(cg.ReadCached, 1)
	n.requests <- struct{}{}
	if rep := handle(n, req); rep.Status != cg.Busy {
		t.Fatalf("got %s, want Busy", rep.Status)
	}
	<-n.requests
	if st := n.Stats(); st.BusyMaxRequests != 1 {
		t.Fatalf("BusyMaxRequests=%d, want 1", st.BusyMaxRequests)
	}

	// 2. BusyDiskReads when lookup semaphore is saturated.
	n.diskReads <- struct{}{}
	if rep := handle(n, req); rep.Status != cg.Busy {
		t.Fatalf("got %s, want Busy", rep.Status)
	}
	<-n.diskReads
	if st := n.Stats(); st.BusyDiskReads != 1 {
		t.Fatalf("BusyDiskReads=%d, want 1", st.BusyDiskReads)
	}

	// 3. BusyMaxJobs vs BusyWorkBytes.
	rtReq := request(cg.ReadThrough, 2)
	n.mu.Lock()
	n.count = c.MaxJobs
	n.mu.Unlock()
	if rep := handle(n, rtReq); rep.Status != cg.Busy {
		t.Fatalf("got %s, want Busy", rep.Status)
	}
	n.mu.Lock()
	n.count = 0
	n.used = c.WorkBytes
	n.mu.Unlock()
	if rep := handle(n, rtReq); rep.Status != cg.Busy {
		t.Fatalf("got %s, want Busy", rep.Status)
	}
	n.mu.Lock()
	n.used = 0
	n.mu.Unlock()
	if st := n.Stats(); st.BusyMaxJobs != 1 || st.BusyWorkBytes != 1 {
		t.Fatalf("got maxJobs=%d workBytes=%d, want 1,1", st.BusyMaxJobs, st.BusyWorkBytes)
	}

	// 4. FlightCanceled vs MaxWaiters.
	bCancel := block{rtReq.GroupID, rtReq.Key}
	canceledCtx, cancelFn := context.WithCancel(context.Background())
	cancelFn()
	n.mu.Lock()
	n.jobs[bCancel] = &flight{ctx: canceledCtx, cancel: cancelFn, ready: make(chan struct{}), waiters: 0}
	n.mu.Unlock()
	if rep := handle(n, rtReq); rep.Status != cg.Busy {
		t.Fatalf("got %s, want Busy", rep.Status)
	}
	liveCtx, liveCancel := context.WithCancel(context.Background())
	defer liveCancel()
	n.mu.Lock()
	n.jobs[bCancel] = &flight{ctx: liveCtx, cancel: liveCancel, ready: make(chan struct{}), waiters: c.MaxWaiters}
	n.mu.Unlock()
	if rep := handle(n, rtReq); rep.Status != cg.Busy {
		t.Fatalf("got %s, want Busy", rep.Status)
	}
	n.mu.Lock()
	delete(n.jobs, bCancel)
	n.mu.Unlock()
	if st := n.Stats(); st.BusyFlightCanceled != 1 || st.BusyMaxWaiters != 1 {
		t.Fatalf("got flightCanceled=%d maxWaiters=%d, want 1,1", st.BusyFlightCanceled, st.BusyMaxWaiters)
	}

	// 5. Publish failure classification.
	for _, tc := range []struct {
		err  error
		pick func(Stats) uint64
		name string
	}{
		{syscall.ENOSPC, func(s Stats) uint64 { return s.PublishFailedENOSPC }, "enospc"},
		{context.Canceled, func(s Stats) uint64 { return s.PublishFailedCanceled }, "canceled"},
		{context.DeadlineExceeded, func(s Stats) uint64 { return s.PublishFailedDeadline }, "deadline"},
		{errors.New("boom"), func(s Stats) uint64 { return s.PublishFailedOther }, "other"},
	} {
		n.disk = stubErrStore{err: tc.err}
		b := block{rtReq.GroupID, rtReq.Key}
		ctx, cancel := context.WithCancel(context.Background())
		j := &flight{ctx: ctx, cancel: cancel, ready: make(chan struct{}), waiters: 1}
		n.mu.Lock()
		n.jobs[b] = j
		n.count = 1
		n.used = int64(rtReq.Key.BlockLength)
		n.mu.Unlock()
		n.wg.Add(1)
		go n.fill(b, j, auth.Peer{}, rtReq)
		<-j.ready
		n.mu.Lock()
		j.waiters--
		if j.finished {
			n.release(b)
		}
		n.mu.Unlock()
		n.wg.Wait()
		if got := tc.pick(n.Stats()); got != 1 {
			t.Fatalf("publish reason %s = %d, want 1", tc.name, got)
		}
	}
	if n.Stats().PublishFailed != 4 {
		t.Fatalf("PublishFailed=%d, want 4", n.Stats().PublishFailed)
	}
}

func TestNodeBusyConcurrentRace(t *testing.T) {
	c := config(t)
	c.MaxRequests = 32
	c.MaxJobs = 2
	c.BackgroundJobs = 1
	c.WorkBytes = 8
	c.BackgroundBytes = 4
	n, err := Open(c, new(auth.Policy))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Close() })
	n.policy = fixedSource{data: []byte("abcd")}

	var wg sync.WaitGroup
	for g := range 16 {
		wg.Go(func() {
			for i := range 25 {
				id := uint64(g*100 + i + 1)
				_ = handle(n, request(cg.ReadThrough, id))
				_ = n.Stats()
			}
		})
	}
	wg.Wait()
	st := n.Stats()
	if st.BusyMaxJobs == 0 && st.BusyWorkBytes == 0 && st.Published == 0 {
		t.Fatalf("expected concurrent activity, got %+v", st)
	}
}
