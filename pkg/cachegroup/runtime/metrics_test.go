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

package runtime

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
	"github.com/wsq2333/jcellar/pkg/cachegroup/auth"
	"github.com/wsq2333/jcellar/pkg/cachegroup/client"
	"github.com/wsq2333/jcellar/pkg/cachegroup/node"
)

func TestNodeCollectorSingleSnapshotMetrics(t *testing.T) {
	n, err := node.Open(node.Config{
		Directory: t.TempDir(), DRAMBytes: 4096, DiskBytes: 4096,
		WorkBytes: 16, BackgroundBytes: 8, MaxJobs: 3, BackgroundJobs: 2,
		BackgroundWorkers: 1, MaxWaiters: 3, MaxRequests: 16, WorkTimeout: 5 * time.Second,
	}, new(auth.Policy))
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()

	reg := prometheus.NewRegistry()
	nodeMetrics(reg, n)
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	found := map[string]bool{}
	for _, mf := range mfs {
		found[mf.GetName()] = true
	}
	for _, name := range []string{
		"cachegroup_fill_active",
		"cachegroup_dram_used_bytes",
		"cachegroup_fill_total",
		"cachegroup_busy_total",
		"cachegroup_publish_failed_total",
	} {
		if !found[name] {
			t.Fatalf("missing metric family %q (got %v)", name, found)
		}
	}
}

type fakeIntoRPC struct {
	calls, intoCalls int
}

func (f *fakeIntoRPC) Call(_ context.Context, _ cg.RoutingMember, q cg.Request) cg.Reply {
	f.calls++
	return cg.Reply{Status: cg.Data, Bytes: bytes.Repeat([]byte("c"), int(q.Range.Length))}
}

func (f *fakeIntoRPC) CallInto(_ context.Context, _ cg.RoutingMember, q cg.Request, dst []byte) cg.Reply {
	f.intoCalls++
	copy(dst, bytes.Repeat([]byte("i"), int(q.Range.Length)))
	return cg.Reply{Status: cg.Data, Bytes: dst}
}

type fakeCallOnlyRPC struct {
	calls int
}

func (f *fakeCallOnlyRPC) Call(_ context.Context, _ cg.RoutingMember, q cg.Request) cg.Reply {
	f.calls++
	return cg.Reply{Status: cg.Data, Bytes: bytes.Repeat([]byte("h"), int(q.Range.Length))}
}

func TestObservedRPCCallIntoAccounting(t *testing.T) {
	req := cg.Request{
		Major: cg.ProtocolMajor, Operation: cg.ReadCached, GroupID: "g",
		Key:   cg.BlockKey{VolumeUUID: [16]byte{1}, SliceID: 1, BlockLength: 4096},
		Range: cg.BlockRange{Offset: 0, Length: 512},
	}
	m := cg.RoutingMember{NodeID: "n1", Address: "127.0.0.1:9445", Generation: 1}

	reg := prometheus.NewRegistry()
	into := &fakeIntoRPC{}
	obs := observe(t.Context(), reg, into, nil, nil)
	dst := make([]byte, 512)
	rep := obs.CallInto(t.Context(), m, req, dst)
	if rep.Status != cg.Data || len(rep.Bytes) != 512 || &rep.Bytes[0] != &dst[0] {
		t.Fatalf("unexpected CallInto reply: %s len=%d", rep.Status, len(rep.Bytes))
	}
	if into.intoCalls != 1 || into.calls != 0 {
		t.Fatalf("expected 1 CallInto and 0 Call, got into=%d call=%d", into.intoCalls, into.calls)
	}
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	var gotBytes float64
	var gotCount uint64
	for _, mf := range mfs {
		switch mf.GetName() {
		case "read_bytes_total":
			gotBytes = mf.GetMetric()[0].GetCounter().GetValue()
		case "rpc_seconds":
			gotCount = mf.GetMetric()[0].GetHistogram().GetSampleCount()
		}
	}
	if gotBytes != 512 || gotCount != 1 {
		t.Fatalf("unexpected metrics: bytes=%v count=%d", gotBytes, gotCount)
	}

	// Non-IntoRPC falls back cleanly to Call and still accounts once.
	reg2 := prometheus.NewRegistry()
	callOnly := &fakeCallOnlyRPC{}
	obs2 := observe(t.Context(), reg2, callOnly, nil, nil)
	var asInto client.IntoRPC = obs2
	rep2 := asInto.CallInto(t.Context(), m, req, make([]byte, 512))
	if rep2.Status != cg.Data || len(rep2.Bytes) != 512 || callOnly.calls != 1 {
		t.Fatalf("unexpected fallback CallInto: %s len=%d calls=%d", rep2.Status, len(rep2.Bytes), callOnly.calls)
	}
}
