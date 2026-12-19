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
	"cmp"
	"crypto/sha256"
	"encoding/binary"
	"math"
	"slices"
	"sort"
)

// RingSpecV1 identifies the coordinate encoding, point count and lookup rules.
const RingSpecV1 = "jfs-cache-ring-v1"

const (
	pointsPerWeight = 128
	maxRingPoints   = 65536
)

type ringPoint struct {
	coordinate  uint64
	memberIndex uint32 // SnapshotView orders members by NodeID.
	ordinal     uint32
}

func (p ringPoint) compare(other ringPoint) int {
	return cmp.Or(cmp.Compare(p.coordinate, other.coordinate),
		cmp.Compare(p.memberIndex, other.memberIndex), cmp.Compare(p.ordinal, other.ordinal))
}

// RingView is an immutable routing table for a single topology snapshot.
type RingView struct {
	view   SnapshotView
	points []ringPoint
}

func (r *RingView) GroupID() string  { return r.view.snapshot.GroupID }
func (r *RingView) Revision() uint64 { return r.view.snapshot.Revision }

func coordinate(input []byte) uint64 {
	sum := sha256.Sum256(input)
	return binary.BigEndian.Uint64(sum[:8])
}

func blockCoordinate(key BlockKey) uint64 {
	keyBytes := key.Bytes()
	var input [1 + len(keyBytes)]byte // Domain 0 is a block.
	copy(input[1:], keyBytes[:])
	return coordinate(input[:])
}

// BuildRing builds only from a validated SnapshotView. A committed empty
// snapshot produces a usable empty ring. The zero SnapshotView is invalid.
func BuildRing(view SnapshotView) (*RingView, Status) {
	snapshot := view.snapshot
	if snapshot.Revision == 0 {
		return nil, Invalid
	}
	if snapshot.RingSpec != RingSpecV1 {
		return nil, Unsupported
	}
	var total uint64
	for _, member := range snapshot.Members {
		total += uint64(member.Weight) * pointsPerWeight
		if total > maxRingPoints || uint64(len(member.NodeID)) > math.MaxUint32 {
			return nil, Invalid
		}
	}

	points := make([]ringPoint, 0, total)
	for index, member := range snapshot.Members {
		// Domain 1, byte length, raw node ID, then the point ordinal.
		input := []byte{1}
		input = binary.BigEndian.AppendUint32(input, uint32(len(member.NodeID)))
		input = append(input, member.NodeID...)
		ordinalOffset := len(input)
		input = binary.BigEndian.AppendUint32(input, 0)
		for ordinal := range member.Weight * pointsPerWeight {
			binary.BigEndian.PutUint32(input[ordinalOffset:], ordinal)
			points = append(points, ringPoint{coordinate(input), uint32(index), ordinal})
		}
	}
	slices.SortFunc(points, ringPoint.compare)
	return &RingView{view: view, points: points}, OK
}

// Owner returns the member at the first clockwise point, including an exact
// match. An empty group has no owner.
func (r *RingView) Owner(key BlockKey) (RoutingMember, bool) {
	if len(r.points) == 0 {
		return RoutingMember{}, false
	}
	index := r.pointAt(blockCoordinate(key))
	return r.view.snapshot.Members[r.points[index].memberIndex], true
}

// Reselect prefers the latest owner, skipping every point of the failed
// instance. A new generation or endpoint is eligible even with the same ID.
func (r *RingView) Reselect(key BlockKey, failed RoutingMember) (RoutingMember, bool) {
	if len(r.points) == 0 {
		return RoutingMember{}, false
	}
	i := r.pointAt(blockCoordinate(key))
	for range r.points {
		m := r.view.snapshot.Members[r.points[i].memberIndex]
		if m.NodeID != failed.NodeID || m.Generation != failed.Generation || m.Address != failed.Address {
			return m, true
		}
		if len(r.view.snapshot.Members) == 1 {
			break
		}
		i = (i + 1) % len(r.points)
	}
	return RoutingMember{}, false
}

func (r *RingView) pointAt(position uint64) int {
	index := sort.Search(len(r.points), func(i int) bool { return r.points[i].coordinate >= position })
	if index == len(r.points) {
		return 0
	}
	return index
}
