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

// Command jcellar-bench exercises runtime.StartMountWithMetrics directly so
// NVMe, mTLS RPC, and cold-read amplification can be measured without FUSE.
package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"os/signal"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	meta "github.com/wsq2333/jcellar/pkg/adapter/juicefs"
	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
	cgruntime "github.com/wsq2333/jcellar/pkg/cachegroup/runtime"
)

type sliceEntry struct {
	ID     uint64 `json:"id"`
	Size   uint32 `json:"size"`
	Length uint32 `json:"length"`
	SHA256 string `json:"sha256,omitempty"`
}

func loadFormat(path string) (*meta.Format, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var f meta.Format
	if err := json.Unmarshal(data, &f); err != nil {
		return nil, err
	}
	return &f, nil
}

func loadManifest(path string) ([]sliceEntry, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var out []sliceEntry
	if err := json.Unmarshal(data, &out); err != nil {
		return nil, err
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("empty manifest: %s", path)
	}
	return out, nil
}

type resultSummary struct {
	TotalBytes  int64              `json:"total_bytes"`
	Ops         int                `json:"ops"`
	DurationSec float64            `json:"duration_sec"`
	ThroughputM float64            `json:"throughput_mib_s"`
	P50Ms       float64            `json:"p50_ms"`
	P95Ms       float64            `json:"p95_ms"`
	P99Ms       float64            `json:"p99_ms"`
	VerifyOK    bool               `json:"verify_ok"`
	Metrics     map[string]float64 `json:"metrics"`
}

func percentileMs(samples []time.Duration, pct float64) float64 {
	if len(samples) == 0 {
		return 0
	}
	idx := int(float64(len(samples)-1) * pct)
	if idx < 0 {
		idx = 0
	}
	if idx >= len(samples) {
		idx = len(samples) - 1
	}
	return float64(samples[idx]) / float64(time.Millisecond)
}

func collectMetrics(reg *prometheus.Registry) map[string]float64 {
	m := map[string]float64{}
	fams, err := reg.Gather()
	if err != nil {
		return m
	}
	for _, fam := range fams {
		name := fam.GetName()
		switch name {
		case "cachegroup_source_gets_total", "cachegroup_source_bytes_total", "cachegroup_read_bytes_total", "cachegroup_reselect_total":
			for _, metric := range fam.GetMetric() {
				key := name
				for _, lp := range metric.GetLabel() {
					key += "{" + lp.GetName() + "=" + lp.GetValue() + "}"
				}
				if c := metric.GetCounter(); c != nil {
					m[key] = c.GetValue()
				}
			}
		}
	}
	return m
}

func main() {
	var (
		cfgPath     = flag.String("config", "", "path to mount config JSON")
		fmtPath     = flag.String("format", "", "path to JuiceFS format JSON")
		manifest    = flag.String("manifest", "", "JSON array of {id,size,length,sha256?}")
		reqSize     = flag.Int("req-size", 1<<20, "read size in bytes")
		concurrency = flag.Int("concurrency", 4, "concurrent reader workers")
		rounds      = flag.Int("rounds", 1, "number of full passes over manifest")
		mode        = flag.String("mode", "seq", "access pattern: seq or rand")
		verify      = flag.Bool("verify", false, "verify SHA-256 when provided in manifest (seq mode only)")
	)
	flag.Parse()

	if *cfgPath == "" || *fmtPath == "" || *manifest == "" || *reqSize <= 0 || *concurrency < 1 || *rounds < 1 {
		fmt.Fprintln(os.Stderr, "usage: jcellar-bench -config <mount.json> -format <format.json> -manifest <slices.json> [options]")
		os.Exit(2)
	}
	if *mode != "seq" && *mode != "rand" {
		fmt.Fprintf(os.Stderr, "invalid -mode %q (want seq or rand)\n", *mode)
		os.Exit(2)
	}

	f, err := loadFormat(*fmtPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "load format: %v\n", err)
		os.Exit(1)
	}
	entries, err := loadManifest(*manifest)
	if err != nil {
		fmt.Fprintf(os.Stderr, "load manifest: %v\n", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	reg := prometheus.NewRegistry()
	rdr, cleanup, err := cgruntime.StartMountWithMetrics(ctx, *cfgPath, f, reg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "start mount: %v\n", err)
		os.Exit(1)
	}
	defer cleanup()

	type task struct {
		entry sliceEntry
		off   uint32
		size  int
	}
	var tasks []task
	for range *rounds {
		for _, e := range entries {
			for off := uint32(0); off < e.Length; off += uint32(*reqSize) {
				sz := *reqSize
				if rem := int(e.Length - off); rem < sz {
					sz = rem
				}
				tasks = append(tasks, task{entry: e, off: off, size: sz})
			}
		}
	}
	if *mode == "rand" {
		rand.Shuffle(len(tasks), func(i, j int) { tasks[i], tasks[j] = tasks[j], tasks[i] })
	}

	verifyOK := true
	start := time.Now()
	var totalBytes atomic.Int64
	latencies := make([]time.Duration, len(tasks))
	var firstErr atomic.Value

	if *verify && *mode == "seq" {
		for _, e := range entries {
			if e.SHA256 == "" {
				continue
			}
			h := sha256.New()
			mapping := cg.SliceMapping{ID: e.ID, Size: e.Size, Length: e.Length}
			buf := make([]byte, *reqSize)
			for off := uint32(0); off < e.Length; off += uint32(*reqSize) {
				sz := *reqSize
				if rem := int(e.Length - off); rem < sz {
					sz = rem
				}
				t0 := time.Now()
				n, rErr := rdr.ReadMapping(ctx, mapping, off, buf[:sz])
				if rErr != nil || n != sz {
					fmt.Fprintf(os.Stderr, "read slice %d off %d: n=%d err=%v\n", e.ID, off, n, rErr)
					os.Exit(1)
				}
				totalBytes.Add(int64(n))
				_, _ = h.Write(buf[:n])
				_ = time.Since(t0)
			}
			got := hex.EncodeToString(h.Sum(nil))
			if got != e.SHA256 {
				fmt.Fprintf(os.Stderr, "sha256 mismatch slice %d: got=%s want=%s\n", e.ID, got, e.SHA256)
				verifyOK = false
			}
		}
		if !verifyOK {
			os.Exit(1)
		}
	} else {
		jobs := make(chan int, min(len(tasks), *concurrency*4))
		var wg sync.WaitGroup
		for range min(*concurrency, len(tasks)) {
			wg.Add(1)
			go func() {
				defer wg.Done()
				buf := make([]byte, *reqSize)
				for idx := range jobs {
					tk := tasks[idx]
					mapping := cg.SliceMapping{ID: tk.entry.ID, Size: tk.entry.Size, Length: tk.entry.Length}
					t0 := time.Now()
					n, rErr := rdr.ReadMapping(ctx, mapping, tk.off, buf[:tk.size])
					latencies[idx] = time.Since(t0)
					if rErr != nil || n != tk.size {
						firstErr.CompareAndSwap(nil, fmt.Sprintf("slice %d off %d: n=%d err=%v", tk.entry.ID, tk.off, n, rErr))
						return
					}
					totalBytes.Add(int64(n))
				}
			}()
		}
		for i := range tasks {
			if ctx.Err() != nil || firstErr.Load() != nil {
				break
			}
			jobs <- i
		}
		close(jobs)
		wg.Wait()
		if v := firstErr.Load(); v != nil {
			fmt.Fprintf(os.Stderr, "bench error: %v\n", v)
			os.Exit(1)
		}
	}

	elapsed := time.Since(start)
	slices.Sort(latencies)
	tb := totalBytes.Load()
	out := resultSummary{
		TotalBytes:  tb,
		Ops:         len(tasks),
		DurationSec: elapsed.Seconds(),
		ThroughputM: float64(tb) / (1024 * 1024) / elapsed.Seconds(),
		P50Ms:       percentileMs(latencies, 0.50),
		P95Ms:       percentileMs(latencies, 0.95),
		P99Ms:       percentileMs(latencies, 0.99),
		VerifyOK:    verifyOK,
		Metrics:     collectMetrics(reg),
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	_ = enc.Encode(out)
}
