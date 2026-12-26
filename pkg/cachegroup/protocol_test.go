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

var now = time.Unix(100, 0)

func request(op Operation) Request {
	r := Request{Operation: op, Major: 1, GroupID: "g", Key: BlockKey{layout.UUID, 42, 1, 2}, Deadline: now.Add(time.Second)}
	if op != SubmitLoad {
		r.Range = BlockRange{0, 2}
	}
	return r
}

func TestRequestValidation(t *testing.T) {
	for _, op := range []Operation{ReadCached, ReadThrough, SubmitLoad} {
		if s := request(op).Validate("g", layout, now); s != OK {
			t.Fatal(op, s)
		}
	}
	for _, tc := range []struct {
		name string
		edit func(*Request)
		want Status
	}{
		{"version", func(r *Request) { r.Major++ }, Unsupported},
		{"unknown op", func(r *Request) { r.Operation = "other" }, Unsupported},
		{"group", func(r *Request) { r.GroupID = "other" }, Denied},
		{"volume", func(r *Request) { r.Key.VolumeUUID[0]++ }, Denied},
		{"hole", func(r *Request) { r.Key.SliceID = 0 }, Invalid},
		{"oversized block", func(r *Request) { r.Key.BlockLength = 5 }, Invalid},
		{"out of slice", func(r *Request) { r.Key.BlockIndex = 16 }, Invalid},
		{"overflow range", func(r *Request) { r.Range = BlockRange{1, ^uint32(0)} }, Invalid},
		{"empty range", func(r *Request) { r.Range.Length = 0 }, Invalid},
		{"range on load", func(r *Request) { r.Operation = SubmitLoad }, Invalid},
		{"no deadline", func(r *Request) { r.Deadline = time.Time{} }, Invalid},
		{"expired", func(r *Request) { r.Deadline = now }, Deadline},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := request(ReadCached)
			tc.edit(&r)
			if got := r.Validate("g", layout, now); got != tc.want {
				t.Fatal(got)
			}
		})
	}
}

func TestReplyContracts(t *testing.T) {
	for _, tc := range []struct {
		op   Operation
		code Status
		data string
		want Status
	}{
		{ReadCached, Data, "EF", Data}, {ReadThrough, Data, "EF", Data}, {ReadCached, Data, "E", Corrupt},
		{ReadCached, Miss, "", Miss}, {ReadThrough, Miss, "", Invalid}, {SubmitLoad, Miss, "", Invalid},
		{SubmitLoad, Accepted, "", Accepted}, {SubmitLoad, Resident, "", Resident}, {ReadCached, Accepted, "", Invalid},
		{ReadCached, Denied, "EF", Denied}, {ReadCached, "future", "EF", Unsupported},
		{SubmitLoad, Data, "EF", Invalid}, {ReadThrough, SourceError, "", SourceError},
	} {
		got, s := request(tc.op).Result(Reply{tc.code, []byte(tc.data)})
		if s != tc.want || (s == Data && string(got) != tc.data) || (s != Data && got != nil) {
			t.Fatal(tc, s, got)
		}
	}
}

func TestForegroundDecisions(t *testing.T) {
	for _, tc := range []struct {
		cache, source Status
		direct        bool
		reselected    bool
		want          []ReadAction
	}{
		{Data, "", true, false, []ReadAction{ReturnData}},
		{Miss, Data, true, false, []ReadAction{ReadSource, ReturnAndQueueLoad}},
		{Miss, Data, true, true, []ReadAction{ReadSource, ReturnAndQueueLoad}},
		{Miss, "", false, false, []ReadAction{UseReadThrough}},
		{Corrupt, Unavailable, true, false, []ReadAction{ReadSource, UseReadThrough}},
		{Corrupt, Data, false, true, []ReadAction{UseReadThrough}},
		{Unavailable, Data, true, false, []ReadAction{ReselectNode}},
		{Busy, Data, true, false, []ReadAction{ReadSource, ReturnAndQueueLoad}},
		{Busy, "", false, false, []ReadAction{UseReadThrough}},
		{StaleRoute, "", false, false, []ReadAction{ReselectNode}},
		{Unavailable, Data, true, true, []ReadAction{ReadSource, ReturnAndQueueLoad}},
		{Busy, "", false, true, []ReadAction{UseReadThrough}},
		{StaleRoute, Denied, true, true, []ReadAction{ReadSource, Stop}},
		{Miss, Denied, true, false, []ReadAction{ReadSource, Stop}},
		{Denied, "", false, false, []ReadAction{Stop}},
		{Miss, SourceError, true, false, []ReadAction{ReadSource, Stop}},
		{Miss, Deadline, true, false, []ReadAction{ReadSource, Stop}},
		{Canceled, "", true, false, []ReadAction{Stop}},
		{"future", "", true, false, []ReadAction{Stop}},
	} {
		got := []ReadAction{AfterCacheRead(tc.cache, tc.direct, tc.reselected)}
		if got[0] == ReadSource {
			got = append(got, AfterSourceRead(tc.source))
		}
		if !slices.Equal(got, tc.want) {
			t.Fatal(tc, got)
		}
	}
}

// A logical read reselects one healthy node on the first Unavailable or
// StaleRoute failure; Busy stays on the owner because non-owner siblings do
// not hold the block under R=1.
func TestReselectLadder(t *testing.T) {
	if a := AfterCacheRead(Unavailable, true, false); a != ReselectNode {
		t.Fatalf("first transport failure: got %v", a)
	}
	if a := AfterCacheRead(Busy, true, false); a != ReadSource {
		t.Fatalf("busy with direct identity must not reselect: got %v", a)
	}
	if a := AfterCacheRead(Busy, false, false); a != UseReadThrough {
		t.Fatalf("busy without direct identity must not reselect: got %v", a)
	}
	if a := AfterCacheRead(Busy, true, true); a != ReadSource {
		t.Fatalf("retried cache read failed again: got %v", a)
	}
	if a := AfterSourceRead(Data); a != ReturnAndQueueLoad {
		t.Fatalf("direct read succeeded: got %v", a)
	}
	if a := AfterCacheRead(StaleRoute, false, true); a != UseReadThrough {
		t.Fatalf("no direct identity, budget spent: got %v", a)
	}
}

// A lost load acknowledgement is retried against the current owner. Its
// routing revision can change, but the group's deduplication key cannot.
func TestLoadReplayAfterForegroundSuccess(t *testing.T) {
	read := request(ReadCached)
	if action := AfterSourceRead(Data); action != ReturnAndQueueLoad {
		t.Fatalf("completed direct read: got action %v", action)
	}
	load := read
	load.Operation = SubmitLoad
	load.Range = BlockRange{}
	load.SeenRevision = 7
	load.Deadline = now.Add(time.Minute)
	retry := load
	retry.SeenRevision = 9
	if retry.GroupID != read.GroupID || retry.Key.Bytes() != read.Key.Bytes() {
		t.Fatal("retry no longer addresses the original block")
	}
	for _, job := range []Request{load, retry} {
		if status := job.Validate("g", layout, now); status != OK {
			t.Fatal(status)
		}
	}
	// A new owner may accept the job; the original owner may have filled it.
	for _, status := range []Status{Accepted, Resident, Busy, Unavailable} {
		if data, result := retry.Result(Reply{Status: status}); result != status || data != nil {
			t.Fatalf("load reply %q: got %q and %d bytes", status, result, len(data))
		}
	}
}
