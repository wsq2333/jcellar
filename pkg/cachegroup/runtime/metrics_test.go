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
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/wsq2333/jcellar/pkg/cachegroup/auth"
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
