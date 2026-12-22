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
	"errors"
	"io"
	"testing"
	"time"

	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
)

type fake struct {
	ring, next           *cg.RingView
	replies              []cg.Status
	direct               cg.Status
	calls                []cg.Operation
	gets, refresh, loads int
}

func (f *fake) Current() *cg.RingView         { return f.ring }
func (f *fake) Refresh(context.Context) error { f.refresh++; f.ring = f.next; return nil }
func (f *fake) TrySubmit(cg.BlockKey) bool    { f.loads++; return false }
func (f *fake) ReadDirect(_ context.Context, r cg.Request) ([]byte, error) {
	f.gets++
	if f.direct != cg.Data {
		return nil, f.direct
	}
	return make([]byte, r.Range.Length), nil
}
func (f *fake) Call(_ context.Context, m cg.RoutingMember, r cg.Request) cg.Reply {
	f.calls = append(f.calls, r.Operation)
	s := f.replies[0]
	f.replies = f.replies[1:]
	if s == cg.Data {
		return cg.Reply{Status: s, Bytes: make([]byte, r.Range.Length)}
	}
	return cg.Reply{Status: s}
}
func ring(t *testing.T, id string, rev uint64) *cg.RingView {
	t.Helper()
	s := cg.TopologySnapshot{Major: 1, GroupID: "g", Revision: rev, RingSpec: cg.RingSpecV1}
	if id != "" {
		s.Members = []cg.RoutingMember{{NodeID: id, Address: id + ":80", Generation: 1, Weight: 1}}
	}
	v, st := (cg.SnapshotView{}).Update(s, "g", cg.RingSpecV1)
	if st != cg.OK {
		t.Fatal(st)
	}
	r, _ := cg.BuildRing(v)
	return r
}
func TestReadLadder(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		replies              []cg.Status
		source, want         cg.Status
		gets, refresh, loads int
		offline              bool
	}{
		{"hot", []cg.Status{cg.Data}, cg.Data, cg.Data, 0, 0, 0, false}, {"miss", []cg.Status{cg.Miss}, cg.Data, cg.Data, 1, 0, 1, false}, {"cache denied", []cg.Status{cg.Denied}, cg.Data, cg.Denied, 0, 0, 0, false}, {"source denied", []cg.Status{cg.Miss}, cg.Denied, cg.Denied, 1, 0, 0, false}, {"backup", []cg.Status{cg.Miss, cg.Data}, cg.Unavailable, cg.Data, 1, 0, 0, false}, {"both fail", []cg.Status{cg.Miss, cg.SourceError}, cg.Unavailable, cg.SourceError, 1, 0, 0, false}, {"new owner", []cg.Status{cg.StaleRoute, cg.Data}, cg.Data, cg.Data, 0, 1, 0, false}, {"offline", nil, cg.Data, cg.Data, 1, 0, 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &fake{ring: ring(t, "a", 1), next: ring(t, "b", 2), replies: tc.replies, direct: tc.source}
			if tc.offline {
				f.ring = ring(t, "", 1)
			}
			r := Reader{Group: "g", Layout: cg.VolumeLayout{UUID: [16]byte{1}, BlockSize: 4, MaxSliceSize: 64}, Topology: f, RPC: f, Direct: f, Loads: f, Timeout: time.Second, Attempt: time.Millisecond * 100}
			n, err := r.ReadMapping(context.Background(), cg.SliceMapping{ID: 1, Size: 3, Length: 2, Offset: 1}, 0, make([]byte, 2))
			if (tc.want == cg.Data && (err != nil || n != 2)) || (tc.want != cg.Data && !errors.Is(err, tc.want)) || f.gets != tc.gets || f.refresh != tc.refresh || f.loads != tc.loads || len(f.replies) != 0 {
				t.Fatal(n, err, f)
			}
			out := []byte{1, 1, 1}
			n, err = r.ReadMapping(context.Background(), cg.SliceMapping{Length: 2}, 0, out)
			if n != 2 || err != io.EOF || out[0] != 0 || out[1] != 0 {
				t.Fatal(n, err, out)
			}
		})
	}
}

type failover struct {
	*fake
	refreshErr error
	targets    []cg.RoutingMember
	requests   []cg.Request
}

func (f *failover) Refresh(ctx context.Context) error {
	f.refresh++
	if f.refreshErr == nil {
		f.ring = f.next
	}
	return f.refreshErr
}
func (f *failover) Call(ctx context.Context, m cg.RoutingMember, q cg.Request) cg.Reply {
	f.targets = append(f.targets, m)
	f.requests = append(f.requests, q)
	return f.fake.Call(ctx, m, q)
}

func TestSameRingFailover(t *testing.T) {
	layout := cg.VolumeLayout{UUID: [16]byte{1}, BlockSize: 4, MaxSliceSize: 64}
	key := cg.BlockKey{VolumeUUID: layout.UUID, SliceID: 1, BlockLength: 4}
	span := cg.BlockRange{Offset: 1, Length: 2}
	s := cg.TopologySnapshot{Major: 1, GroupID: "g", Revision: 7, RingSpec: cg.RingSpecV1, Members: []cg.RoutingMember{
		{NodeID: "a", Address: "a:80", Generation: 1, Weight: 1},
		{NodeID: "b", Address: "b:80", Generation: 1, Weight: 2},
	}}
	v, st := (cg.SnapshotView{}).Update(s, "g", cg.RingSpecV1)
	if st != cg.OK {
		t.Fatal(st)
	}
	rv, st := cg.BuildRing(v)
	if st != cg.OK {
		t.Fatal(st)
	}
	first, _ := rv.Owner(key)
	for _, refreshErr := range []error{nil, context.DeadlineExceeded, cg.Denied} {
		f := &failover{fake: &fake{ring: rv, next: rv, replies: []cg.Status{cg.Unavailable, cg.Miss, cg.Data}}, refreshErr: refreshErr}
		r := Reader{Group: "g", Layout: layout, Topology: f, RPC: f, Timeout: time.Second, Attempt: 100 * time.Millisecond}
		buf := []byte{1, 1}
		n, err := r.ReadMapping(context.Background(), cg.SliceMapping{ID: 1, Size: 4, Length: 4}, 1, buf)
		if refreshErr == cg.Denied {
			if err != cg.Denied || len(f.targets) != 1 {
				t.Fatal("refresh denial", err, f.targets)
			}
			continue
		}
		if err != nil || n != 2 || buf[0] != 0 || buf[1] != 0 || f.refresh != 1 || len(f.targets) != 3 ||
			f.targets[0] != first || f.targets[1].NodeID == first.NodeID || f.targets[1] != f.targets[2] {
			t.Fatalf("refresh=%v, n=%d err=%v targets=%v", refreshErr, n, err, f.targets)
		}
		for i, q := range f.requests {
			if q.Key != key || q.Range != span || q.SeenRevision != 7 || (i == 2) != (q.Operation == cg.ReadThrough) {
				t.Fatal(q)
			}
		}
		if after, _ := rv.Owner(key); after != first {
			t.Fatal("owner changed")
		}
	}
	for _, next := range []*cg.RingView{ring(t, "a", 1), ring(t, "", 2)} {
		f := &fake{ring: ring(t, "a", 1), next: next, replies: []cg.Status{cg.Unavailable, cg.Data}}
		r := Reader{Group: "g", Layout: layout, Topology: f, RPC: f, Timeout: time.Second, Attempt: 100 * time.Millisecond}
		if _, err := r.ReadMapping(context.Background(), cg.SliceMapping{ID: 1, Size: 4, Length: 4}, 1, make([]byte, 2)); err != cg.Unavailable || len(f.calls) != 1 {
			t.Fatal(err, f.calls)
		}
	}
}

type directFunc func(context.Context, cg.Request) ([]byte, error)

func (d directFunc) ReadDirect(ctx context.Context, q cg.Request) ([]byte, error) { return d(ctx, q) }

func TestDirectReadBudget(t *testing.T) {
	for _, tc := range []string{"silent", "cancel", "no-backup", "denied", "absent"} {
		t.Run(tc, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			f := &failover{fake: &fake{ring: ring(t, "a", 1), replies: []cg.Status{cg.Miss, cg.Data}}}
			if tc == "no-backup" {
				f.ring = ring(t, "", 1)
			}
			var directDeadline time.Time
			direct := directFunc(func(c context.Context, q cg.Request) ([]byte, error) {
				directDeadline, _ = c.Deadline()
				if !directDeadline.Equal(q.Deadline) {
					t.Fatal("request deadline differs")
				}
				switch tc {
				case "cancel":
					cancel()
				case "no-backup":
					if time.Until(directDeadline) < 100*time.Millisecond {
						t.Fatal("no backup but deadline cut short")
					}
					return []byte{2, 3}, nil
				case "denied":
					return nil, cg.Denied
				case "absent":
					return nil, cg.SourceError
				}
				<-c.Done()
				return nil, c.Err()
			})
			r := Reader{Group: "g", Layout: cg.VolumeLayout{UUID: [16]byte{1}, BlockSize: 4, MaxSliceSize: 64}, Topology: f, RPC: f, Direct: direct, Loads: f, Timeout: 400 * time.Millisecond, Attempt: 20 * time.Millisecond}
			n, err := r.ReadMapping(ctx, cg.SliceMapping{ID: 1, Size: 4, Length: 4}, 1, make([]byte, 2))
			switch tc {
			case "silent":
				if err != nil || n != 2 || len(f.calls) != 2 || f.calls[1] != cg.ReadThrough || f.loads != 0 || !f.requests[1].Deadline.After(directDeadline) {
					t.Fatal(n, err, f.calls)
				}
			case "no-backup":
				if n != 2 || err != nil || len(f.calls) != 0 || f.loads != 1 {
					t.Fatal(n, err, f.calls)
				}
			default:
				want := map[string]error{"cancel": context.Canceled, "denied": cg.Denied, "absent": cg.SourceError}[tc]
				if !errors.Is(err, want) || n != 0 || len(f.calls) != 1 || f.loads != 0 {
					t.Fatal(n, err, f.calls)
				}
			}
		})
	}
}
