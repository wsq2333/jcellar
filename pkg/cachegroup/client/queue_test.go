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
	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
	"sync/atomic"
	"testing"
	"time"
)

type liveTopo struct{ v atomic.Pointer[cg.RingView] }

func (t *liveTopo) Current() *cg.RingView         { return t.v.Load() }
func (t *liveTopo) Refresh(context.Context) error { return nil }

type observed struct {
	m     cg.RoutingMember
	q     cg.Request
	reply chan cg.Status
}
type paused chan observed

func (p paused) Call(ctx context.Context, m cg.RoutingMember, q cg.Request) cg.Reply {
	c := observed{m, q, make(chan cg.Status, 1)}
	select {
	case p <- c:
	case <-ctx.Done():
		return cg.Reply{Status: cg.Canceled}
	}
	select {
	case st := <-c.reply:
		return cg.Reply{Status: st}
	case <-ctx.Done():
		return cg.Reply{Status: cg.Canceled}
	}
}
func TestQueueRetryAndClose(t *testing.T) {
	topo := new(liveTopo)
	topo.v.Store(ring(t, "a", 1))
	p := make(paused, 4)
	q, err := NewQueue(context.Background(), "g", topo, p, QueueConfig{1, 1, 3, time.Second, time.Second, time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	k := cg.BlockKey{VolumeUUID: [16]byte{1}, SliceID: 7, BlockLength: 4}
	if !q.TrySubmit(k) {
		t.Fatal("first admission")
	}
	receive := func() observed {
		t.Helper()
		select {
		case c := <-p:
			return c
		case <-time.After(time.Second):
			t.Fatal("missing submit")
			return observed{}
		}
	}
	a := receive()
	other := k
	other.SliceID++
	if !q.TrySubmit(k) || q.TrySubmit(other) {
		t.Fatal("capacity or dedup")
	}
	topo.v.Store(ring(t, "b", 2))
	a.reply <- cg.Unavailable
	b := receive()
	if a.m.NodeID != "a" || b.m.NodeID != "b" || b.q.SeenRevision != 2 || b.q.Key != k || b.q.Range != (cg.BlockRange{}) {
		t.Fatal(a, b)
	}
	b.reply <- cg.Accepted
	until := time.Now().Add(time.Second)
	for q.Stats().Done == 0 && time.Now().Before(until) {
		time.Sleep(time.Millisecond)
	}
	if !q.TrySubmit(other) {
		t.Fatal(q.Stats())
	}
	receive().reply <- cg.Denied
	until = time.Now().Add(time.Second)
	for q.Stats().Failed == 0 && time.Now().Before(until) {
		time.Sleep(time.Millisecond)
	}
	if !q.TrySubmit(k) {
		t.Fatal(q.Stats())
	}
	receive()
	q.Close()
	s := q.Stats()
	if s.Merged != 1 || s.Full != 1 || s.Calls != 4 || s.Done != 1 || s.Failed != 1 || s.Abandoned != 1 || q.TrySubmit(k) {
		t.Fatal(s)
	}
}
