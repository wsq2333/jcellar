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

package mds

import (
	"errors"
	"math"
	"testing"

	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
)

func TestMemberTransitions(t *testing.T) {
	s := cg.TopologySnapshot{Major: 1, GroupID: "g", Revision: 1, RingSpec: cg.RingSpecV1}
	var member cg.MemberRecord
	const gen = uint64(1)<<53 + 1
	for i, tc := range []struct {
		op         Operation
		generation uint64
		state      cg.MemberState
		revision   uint64
		conflict   bool
	}{
		{Register, gen, cg.Joining, 1, false}, {MarkReady, gen, cg.Ready, 2, false},
		{Register, gen, cg.Ready, 2, false}, {Register, gen + 1, cg.Joining, 3, false},
		{MarkReady, gen, cg.Joining, 3, true}, {MarkReady, gen + 1, cg.Ready, 4, false},
		{Drain, gen + 1, cg.Draining, 5, false}, {Remove, gen + 1, cg.Removed, 5, false},
		{Register, gen + 1, cg.Removed, 5, true}, {Register, gen + 2, cg.Joining, 5, false},
	} {
		m := Mutation{Operation: tc.op, NodeID: "A", Generation: tc.generation, Address: "a:80", Weight: 1}
		next, err := transition(member, m, 0)
		if tc.conflict {
			if !errors.Is(err, ErrConflict) {
				t.Fatalf("%d: %v", i, err)
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		s, err = project(s, member, next)
		if err != nil || s.Revision != tc.revision || next.State != tc.state {
			t.Fatalf("%d: %+v %+v %v", i, s, next, err)
		}
		member = next
	}
	s.Revision = math.MaxUint64
	ready := member
	ready.State = cg.Ready
	if _, err := project(s, member, ready); err == nil {
		t.Fatal("revision wrapped")
	}
}

func TestMemberAddress(t *testing.T) {
	for _, addr := range []string{"cache-a", ":80", "a:0", "a:65536", "a:-1", "a:http", "https://a:80", "a/path:80", "user@a:80", "a b:80", "[foo]:90", "-invalid:80", "a.:", "a..b:80"} {
		m := Mutation{NodeID: "n", Address: addr, Generation: 1, Weight: 1, Operation: Register}
		if _, err := transition(cg.MemberRecord{}, m, 0); err != cg.Invalid {
			t.Errorf("registered %q: %v", addr, err)
		}
		old := cg.MemberRecord{RoutingMember: cg.RoutingMember{NodeID: "n", Address: addr, Generation: 1, Weight: 1}, State: cg.Joining}
		m.Operation = MarkReady
		m.Address = "valid:443"
		if _, err := transition(old, m, 0); err != cg.Invalid {
			t.Errorf("published %q: %v", addr, err)
		}
		old.State = cg.Ready
		m.Operation = Drain
		if _, err := transition(old, m, 0); err != nil {
			t.Fatal(err)
		}
	}
	for _, addr := range []string{"cache-a.default.svc:443", "localhost:1", "127.0.0.1:65535", "[::1]:80"} {
		if _, err := transition(cg.MemberRecord{}, Mutation{NodeID: "n", Address: addr, Generation: 1, Weight: 1, Operation: Register}, 0); err != nil {
			t.Fatal(addr, err)
		}
	}
}

func TestMemberFaultDomainCompat(t *testing.T) {
	rec, err := transition(cg.MemberRecord{}, Mutation{
		NodeID:      "node-a",
		Address:     "10.0.0.1:8080",
		FaultDomain: "az-a",
		Weight:      4,
		Generation:  1,
		Operation:   Register,
	}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if rec.FaultDomain != "az-a" || rec.Weight != 4 {
		t.Fatalf("unexpected record: %+v", rec)
	}
	raw := "1\n1700000000000\n" + memberPayload(rec)
	got, err := decodeMember(raw, "node-a")
	if err != nil || got.FaultDomain != "az-a" || got.Weight != 4 {
		t.Fatalf("round-trip failed: err=%v got=%+v", err, got)
	}
	// Legacy v1 JSON without fault_domain continues to decode cleanly.
	legacy := "1\n1700000000000\n" + `{"NodeID":"node-a","Address":"10.0.0.1:8080","Weight":1,"Generation":1,"State":"Ready","RenewSeq":1}`
	old, err := decodeMember(legacy, "node-a")
	if err != nil || old.FaultDomain != "" || old.State != cg.Ready {
		t.Fatalf("legacy decode failed: err=%v got=%+v", err, old)
	}
}
