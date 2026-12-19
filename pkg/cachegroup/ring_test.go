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
	"bytes"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
)

func ringMember(id string, weight uint32) RoutingMember {
	return RoutingMember{NodeID: id, Address: id + ":8000", Weight: weight, Generation: 1}
}

func ringSnapshot(t testing.TB, revision uint64, spec string, members ...RoutingMember) SnapshotView {
	t.Helper()
	s := TopologySnapshot{ProtocolMajor, "training", revision, spec, members}
	view, status := (SnapshotView{}).Update(s, "training", spec)
	if status != OK {
		t.Fatalf("validate snapshot: %s", status)
	}
	return view
}

func testRing(t testing.TB, revision uint64, members ...RoutingMember) *RingView {
	t.Helper()
	ring, status := BuildRing(ringSnapshot(t, revision, RingSpecV1, members...))
	if status != OK {
		t.Fatalf("build ring: %s", status)
	}
	return ring
}

func TestRingVectors(t *testing.T) {
	a, b, c := ringMember("A", 1), ringMember("B", 1), ringMember("C", 1)
	rings := []*RingView{testRing(t, 1, a), testRing(t, 2, a, b), testRing(t, 3, a, b, c), testRing(t, 4, a, c)}
	for _, tc := range []struct {
		key        BlockKey
		coordinate uint64
		owners     [4]string
	}{
		{BlockKey{layout.UUID, 42, 0, 4}, 0x4a88954430494913, [4]string{"A", "A", "C", "C"}},
		{BlockKey{layout.UUID, 42, 1, 2}, 0xe0142f37f20dc029, [4]string{"A", "A", "A", "A"}},
		{BlockKey{layout.UUID, 43, 0, 4}, 0x5ccd386699356e09, [4]string{"A", "B", "B", "C"}},
	} {
		if got := blockCoordinate(tc.key); got != tc.coordinate {
			t.Fatalf("key %+v: coordinate %016x, want %016x", tc.key, got, tc.coordinate)
		}
		for i, r := range rings {
			if got, ok := r.Owner(tc.key); !ok || got.NodeID != tc.owners[i] {
				t.Fatalf("key %+v ring %d: got %+v, want %s", tc.key, i, got, tc.owners[i])
			}
		}
	}
}

func TestRingBoundaries(t *testing.T) {
	empty := testRing(t, 1)
	if _, ok := empty.Owner(BlockKey{}); ok {
		t.Fatal("empty group returned an owner")
	}
	for _, tc := range []struct {
		name string
		view SnapshotView
		want Status
	}{
		{"uninitialized", SnapshotView{}, Invalid},
		{"unsupported", ringSnapshot(t, 1, "next"), Unsupported},
		{"over total", ringSnapshot(t, 1, RingSpecV1, ringMember("A", 512), ringMember("B", 1)), Invalid},
		{"wide product", ringSnapshot(t, 1, RingSpecV1, ringMember("A", math.MaxUint32)), Invalid},
	} {
		if r, s := BuildRing(tc.view); r != nil || s != tc.want {
			t.Fatalf("%s: got %v, want %s", tc.name, s, tc.want)
		}
	}
	full := testRing(t, 1, ringMember("A", 512))
	if len(full.points) != 65536 {
		t.Fatalf("at capacity: %d points", len(full.points))
	}

	points := []ringPoint{{10, 1, 0}, {20, 2, 0}, {10, 0, 2}, {10, 0, 1}}
	slices.SortFunc(points, ringPoint.compare)
	r := RingView{points: points}
	for _, tc := range []struct {
		position uint64
		want     ringPoint
	}{
		{0, ringPoint{10, 0, 1}}, {10, ringPoint{10, 0, 1}},
		{11, ringPoint{20, 2, 0}}, {20, ringPoint{20, 2, 0}},
		{math.MaxUint64, ringPoint{10, 0, 1}},
	} {
		if got := points[r.pointAt(tc.position)]; got != tc.want {
			t.Fatalf("position %d: got %+v, want %+v", tc.position, got, tc.want)
		}
	}
}

const ringSampleSize = 8192

func sampleKey(i int) BlockKey {
	return BlockKey{layout.UUID, uint64(i + 1), 0, 4}
}

func TestRingTopologyChanges(t *testing.T) {
	a, b, c := ringMember("A", 1), ringMember("B", 1), ringMember("C", 1)
	moved := a
	moved.Address, moved.Generation = "new:9000", 2
	base := testRing(t, 1, a, b)
	heavy := testRing(t, 2, a, ringMember("B", 3))
	for _, tc := range []struct {
		name         string
		before, next *RingView
		from, to     string // every change must match the specified endpoint
		memberCount  int
	}{
		{"reorder", base, testRing(t, 1, b, a), "", "", 2},
		{"revision", base, testRing(t, 2, a, b), "", "", 2},
		{"address and generation", base, testRing(t, 2, moved, b), "", "", 2},
		{"join", base, testRing(t, 2, c, b, a), "", "C", 3},
		{"remove", base, testRing(t, 2, a), "B", "", 1},
		{"increase weight", base, heavy, "", "B", 2},
		{"decrease weight", heavy, testRing(t, 3, a, b), "B", "", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			changes := 0
			counts := make(map[string]int)
			for i := range ringSampleSize {
				key := sampleKey(i)
				old, okOld := tc.before.Owner(key)
				next, okNext := tc.next.Owner(key)
				if !okOld || !okNext {
					t.Fatalf("key %d: missing owner", i)
				}
				counts[next.NodeID]++
				if old.NodeID != next.NodeID {
					changes++
					if (tc.from == "" && tc.to == "") || (tc.from != "" && old.NodeID != tc.from) || (tc.to != "" && next.NodeID != tc.to) {
						t.Fatalf("key %d: unexpected %s -> %s", i, old.NodeID, next.NodeID)
					}
				}
				if tc.name == "address and generation" && old.NodeID == a.NodeID && (old != a || next != moved) {
					t.Fatalf("key %d: endpoint mismatch %+v -> %+v", i, old, next)
				}
			}
			if len(counts) != tc.memberCount || ((tc.to != "" || tc.from != "") && changes == 0) {
				t.Fatalf("insufficient coverage: %d changes, counts %v", changes, counts)
			}
			t.Logf("%d/%d changed, owners %v", changes, ringSampleSize, counts)
		})
	}
}

// Each child builds a new view from a different publication order and writes
// its complete, ordered owner list. Compare the lists byte for byte.
func TestRingIndependentProcesses(t *testing.T) {
	const outputEnv = "JUICEFS_TEST_RING_MANIFEST"
	if path := os.Getenv(outputEnv); path != "" {
		members := []RoutingMember{ringMember("A", 1), ringMember("B", 2), ringMember("C", 1)}
		if filepath.Base(path) == "reverse" {
			slices.Reverse(members)
		}
		r := testRing(t, 7, members...)
		var owners bytes.Buffer
		for i := range ringSampleSize {
			member, ok := r.Owner(sampleKey(i))
			if !ok {
				t.Fatalf("no owner for sample %d", i)
			}
			fmt.Fprintln(&owners, member.NodeID)
		}
		if err := os.WriteFile(path, owners.Bytes(), 0600); err != nil {
			t.Fatal(err)
		}
		return
	}

	dir := t.TempDir()
	var first []byte
	for _, order := range []string{"forward", "reverse"} {
		path := filepath.Join(dir, order)
		cmd := exec.Command(os.Args[0], "-test.run=^TestRingIndependentProcesses$")
		cmd.Env = append(os.Environ(), outputEnv+"="+path)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%s: %v: %s", order, err, out)
		}
		got, err := os.ReadFile(path)
		if err != nil || bytes.Count(got, []byte("\n")) != ringSampleSize {
			t.Fatalf("%s: incomplete owner list (%d bytes): %v", order, len(got), err)
		}
		if first == nil {
			first = got
		} else if !bytes.Equal(first, got) {
			t.Fatal("owner lists differ between processes")
		}
	}
}

func TestRingConcurrentReads(t *testing.T) {
	r := testRing(t, 3, ringMember("A", 1), ringMember("B", 1))
	if r.GroupID() != "training" || r.Revision() != 3 {
		t.Fatal("ring identity differs from snapshot")
	}
	for worker := range 4 {
		t.Run(fmt.Sprint(worker), func(t *testing.T) {
			t.Parallel()
			for i := range ringSampleSize {
				if _, ok := r.Owner(sampleKey(i)); !ok {
					t.Fatalf("no owner for sample %d", i)
				}
			}
		})
	}
}

func BenchmarkRing(b *testing.B) {
	var members []RoutingMember
	for i := range 12 {
		members = append(members, ringMember(fmt.Sprintf("node-%02d", i), 1))
	}
	v := ringSnapshot(b, 1, RingSpecV1, members...)
	b.Run("Build12", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, status := BuildRing(v); status != OK {
				b.Fatal(status)
			}
		}
	})
	r := testRing(b, 1, members...)
	b.Run("Owner12", func(b *testing.B) {
		b.ReportAllocs()
		i := 0
		for b.Loop() {
			if _, ok := r.Owner(sampleKey(i)); !ok {
				b.Fatal("missing owner")
			}
			i++
		}
	})
}

func TestReselectInstance(t *testing.T) {
	old := ringMember("n", 2)
	key := BlockKey{SliceID: 23, BlockLength: 4}
	for _, field := range []string{"generation", "address", "weight"} {
		next := old
		switch field {
		case "generation":
			next.Generation++
		case "address":
			next.Address = "new:8000"
		case "weight":
			next.Weight++
		}
		got, ok := testRing(t, 2, next).Reselect(key, old)
		if field == "weight" {
			if ok {
				t.Fatal("retried failed instance after reweight")
			}
		} else if !ok || got != next {
			t.Fatalf("%s: %v %v", field, got, ok)
		}
	}
}
