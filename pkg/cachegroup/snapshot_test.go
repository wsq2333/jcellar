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
	"slices"
	"testing"
	"time"
)

func TestSnapshotVectors(t *testing.T) {
	a := RoutingMember{NodeID: "A", Address: "a:80", Weight: 1, Generation: 1}
	b := RoutingMember{NodeID: "B", Address: "b:80", Weight: 2, Generation: 3}
	s := TopologySnapshot{1, "g", 7, "test-v1", []RoutingMember{b, a}}
	v, status := (SnapshotView{}).Update(s, "g", "test-v1")
	if status != OK || !slices.Equal(v.Snapshot().Members, []RoutingMember{a, b}) {
		t.Fatal(status)
	}
	s.Members[0] = a
	v.Snapshot().Members[0] = b
	if !slices.Equal(v.Snapshot().Members, []RoutingMember{a, b}) {
		t.Fatal("view aliased")
	}
	for _, tc := range []struct {
		name    string
		rev     uint64
		members []RoutingMember
		want    Status
		result  uint64
	}{
		{"reordered", 7, []RoutingMember{a, b}, OK, 7},
		{"old", 6, []RoutingMember{a}, OK, 7},
		{"changed weight", 7, []RoutingMember{a, {NodeID: "B", Address: "b:80", Weight: 1, Generation: 3}}, SnapshotConflict, 7},
		{"changed fault domain", 7, []RoutingMember{a, {NodeID: "B", Address: "b:80", Weight: 2, Generation: 3, FaultDomain: "az-b"}}, SnapshotConflict, 7},
		{"new full view", 9, []RoutingMember{a}, OK, 9},
		{"empty group", 8, nil, OK, 8},
		{"duplicate", 8, []RoutingMember{a, a}, Invalid, 7},
		{"uninitialized", 0, nil, Invalid, 7},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n := s
			n.Revision = tc.rev
			n.Members = tc.members
			got, status := v.Update(n, "g", "test-v1")
			if status != tc.want || got.Snapshot().Revision != tc.result {
				t.Fatal(status, got)
			}
			if tc.result > 7 && !slices.Equal(got.Snapshot().Members, tc.members) {
				t.Fatal(got)
			}
		})
	}
	for _, edit := range []func(*TopologySnapshot){func(s *TopologySnapshot) { s.RingSpec = "new" }, func(s *TopologySnapshot) { s.Major++ }} {
		n := s
		edit(&n)
		got, status := v.Update(n, "g", "test-v1")
		if status != Unsupported || got.Snapshot().Revision != 7 {
			t.Fatal(status)
		}
	}
}

func TestRoutingProjection(t *testing.T) {
	r := MemberRecord{RoutingMember: RoutingMember{NodeID: "A", Address: "a:80", Weight: 1, Generation: 1}, State: Ready}
	for _, state := range []MemberState{Ready, Ready, Draining, Removed, Joining} {
		r.State = state
		r.RenewSeq++
		r.LastRenewal = time.Unix(int64(r.RenewSeq), 0)
		got, s := ReadyMembers([]MemberRecord{r})
		if s != OK {
			t.Fatal(s)
		}
		var want []RoutingMember
		if state == Ready {
			want = []RoutingMember{r.RoutingMember}
		}
		if !slices.Equal(got, want) {
			t.Fatal(state, got)
		}
	}
}
