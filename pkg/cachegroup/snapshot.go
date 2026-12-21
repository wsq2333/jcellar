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
	"net"
	"net/netip"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

type RoutingMember struct {
	NodeID, Address string
	Weight          uint32
	Generation      uint64
	FaultDomain     string `json:"fault_domain,omitempty"`
}

var hostLabel = regexp.MustCompile(`^[a-zA-Z0-9]([a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?$`)

// ValidNodeAddress checks RPC endpoints without resolving DNS. Keep this
// separate from snapshot decoding so old malformed members can be removed.
func ValidNodeAddress(address string) bool {
	host, port, err := net.SplitHostPort(address)
	if err != nil || host == "" {
		return false
	}
	n, err := strconv.ParseUint(port, 10, 16)
	if err != nil || n == 0 {
		return false
	}
	if ip, err := netip.ParseAddr(host); err == nil {
		return ip.Zone() == "" && ip.Is6() == strings.HasPrefix(address, "[")
	}
	host = strings.TrimSuffix(host, ".")
	if strings.HasPrefix(address, "[") || len(host) > 253 {
		return false
	}
	for _, label := range strings.Split(host, ".") {
		if !hostLabel.MatchString(label) {
			return false
		}
	}
	return true
}

type TopologySnapshot struct {
	Major    uint32
	GroupID  string
	Revision uint64
	RingSpec string
	Members  []RoutingMember
}

// SnapshotView owns a validated, sorted copy. Its zero value is uninitialized.
type SnapshotView struct{ snapshot TopologySnapshot }

func (v SnapshotView) Snapshot() TopologySnapshot {
	s := v.snapshot
	s.Members = slices.Clone(s.Members)
	return s
}

const SnapshotConflict Status = "SnapshotConflict"

// Update returns the view to retain on every path. An older revision is a
// no-op; a conflicting replay requires the caller to fetch a fresh snapshot.
func (v SnapshotView) Update(next TopologySnapshot, group, supportedRing string) (SnapshotView, Status) {
	if group == "" || next.GroupID != group || (v.snapshot.Revision != 0 && v.snapshot.GroupID != group) {
		return v, Invalid
	}
	if next.Major != ProtocolMajor || supportedRing == "" || next.RingSpec != supportedRing {
		return v, Unsupported
	}
	if next.Revision == 0 {
		return v, Invalid
	}
	if next.Revision < v.snapshot.Revision {
		return v, OK
	}
	next.Members = slices.Clone(next.Members)
	slices.SortFunc(next.Members, func(a, b RoutingMember) int { return cmp.Compare(a.NodeID, b.NodeID) })
	for i, member := range next.Members {
		if member.NodeID == "" || member.Address == "" || member.Weight == 0 || (i > 0 && member.NodeID == next.Members[i-1].NodeID) {
			return v, Invalid
		}
	}
	if next.Revision == v.snapshot.Revision {
		if next.RingSpec != v.snapshot.RingSpec || !slices.Equal(next.Members, v.snapshot.Members) {
			return v, SnapshotConflict
		}
		return v, OK
	}
	return SnapshotView{next}, OK
}

type MemberState string

const (
	Joining  MemberState = "Joining"
	Ready    MemberState = "Ready"
	Draining MemberState = "Draining"
	Removed  MemberState = "Removed"
)

// MemberRecord carries the control-plane fields excluded from routing.
type MemberRecord struct {
	RoutingMember
	State       MemberState
	RenewSeq    uint64
	LastRenewal time.Time
}

// ReadyMembers projects the control records into the candidate snapshot.
// Update validates and canonicalizes that snapshot before use.
func ReadyMembers(records []MemberRecord) ([]RoutingMember, Status) {
	var members []RoutingMember
	for _, record := range records {
		switch record.State {
		case Ready:
			members = append(members, record.RoutingMember)
		case Joining, Draining, Removed:
		default:
			return nil, Invalid
		}
	}
	return members, OK
}
