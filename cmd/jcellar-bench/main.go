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
// reader throughput and byte integrity can be evaluated without FUSE.
package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"os/signal"
	"slices"
	"strings"
	"sync"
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
	TotalBytes      int64              `json:"total_bytes"`
	Ops             int                `json:"ops"`
	DurationSec     float64            `json:"duration_sec"`
	VerifyOK        *bool              `json:"verify_ok"`
	VerifiedEntries int                `json:"verified_entries"`
	Metrics         map[string]float64 `json:"metrics"`
	*timings
}

type timings struct {
	ThroughputM float64 `json:"throughput_mib_s"`
	P50Ms       float64 `json:"p50_ms"`
	P95Ms       float64 `json:"p95_ms"`
	P99Ms       float64 `json:"p99_ms"`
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

type options struct {
	config, format, manifest     string
	mode                         string
	reqSize, concurrency, rounds int
	verify                       bool
}

func parseOptions(args []string) (options, error) {
	var o options
	fs := flag.NewFlagSet("jcellar-bench", flag.ContinueOnError)
	fs.StringVar(&o.config, "config", "", "mount config JSON")
	fs.StringVar(&o.format, "format", "", "JuiceFS format JSON")
	fs.StringVar(&o.manifest, "manifest", "", "JSON array of {id,size,length,sha256?}")
	fs.IntVar(&o.reqSize, "req-size", 1<<20, "read size in bytes")
	fs.IntVar(&o.concurrency, "concurrency", 4, "reader workers (1 in verification mode)")
	fs.IntVar(&o.rounds, "rounds", 1, "full passes over manifest")
	fs.StringVar(&o.mode, "mode", "seq", "access pattern: seq or rand")
	fs.BoolVar(&o.verify, "verify", false, "verify every SHA-256 in a separate single-worker sequential pass")
	if err := fs.Parse(args); err != nil {
		return o, err
	}
	if o.config == "" || o.format == "" || o.manifest == "" || fs.NArg() != 0 {
		return o, errors.New("expected -config, -format and -manifest with no positional arguments")
	}
	if o.reqSize <= 0 || o.reqSize > meta.ChunkSize || o.rounds < 1 || o.concurrency < 1 {
		return o, fmt.Errorf("require 1 <= req-size <= %d and positive rounds and concurrency", meta.ChunkSize)
	}
	if o.mode != "seq" && o.mode != "rand" {
		return o, fmt.Errorf("invalid mode %q", o.mode)
	}
	if o.verify {
		explicit := false
		fs.Visit(func(f *flag.Flag) {
			if f.Name == "concurrency" {
				explicit = true
			}
		})
		if !explicit {
			o.concurrency = 1
		}
		if o.mode != "seq" || o.rounds != 1 || o.concurrency != 1 {
			return o, errors.New("-verify requires -mode seq -rounds 1 -concurrency 1")
		}
	}
	return o, nil
}

func validateEntries(entries []sliceEntry, verify bool) error {
	if len(entries) == 0 {
		return errors.New("empty manifest")
	}
	for i, e := range entries {
		if e.ID == 0 || e.Length == 0 || e.Length > e.Size || e.Size > meta.ChunkSize {
			return fmt.Errorf("invalid slice at entry %d: id=%d length=%d size=%d", i, e.ID, e.Length, e.Size)
		}
		if verify {
			if len(e.SHA256) != sha256.Size*2 {
				return fmt.Errorf("entry %d requires a SHA-256 digest", i)
			}
			if _, err := hex.DecodeString(e.SHA256); err != nil {
				return fmt.Errorf("entry %d invalid SHA-256: %w", i, err)
			}
		}
	}
	return nil
}

type readFunc func(context.Context, cg.SliceMapping, uint32, []byte) (int, error)

func (e sliceEntry) mapping() cg.SliceMapping {
	return cg.SliceMapping{ID: e.ID, Size: e.Size, Length: e.Length}
}

func readFull(ctx context.Context, read readFunc, m cg.SliceMapping, off uint32, dst []byte) error {
	if err := context.Cause(ctx); err != nil {
		return err
	}
	n, err := read(ctx, m, off, dst)
	if err == nil && n != len(dst) {
		err = io.ErrUnexpectedEOF
	}
	if err != nil {
		return fmt.Errorf("slice %d off %d: got %d/%d: %w", m.ID, off, n, len(dst), err)
	}
	return context.Cause(ctx)
}

// Verification does not build a task list or warm the timed run.
func verifyEntries(ctx context.Context, read readFunc, entries []sliceEntry, reqSize int) (resultSummary, error) {
	var out resultSummary
	buf := make([]byte, reqSize)
	start := time.Now()
	for _, e := range entries {
		h := sha256.New()
		for off := uint32(0); off < e.Length; {
			size := min(uint32(reqSize), e.Length-off)
			if err := readFull(ctx, read, e.mapping(), off, buf[:size]); err != nil {
				return resultSummary{}, err
			}
			_, _ = h.Write(buf[:size])
			out.TotalBytes += int64(size)
			out.Ops++
			off += size
		}
		if !strings.EqualFold(hex.EncodeToString(h.Sum(nil)), e.SHA256) {
			return resultSummary{}, fmt.Errorf("SHA-256 mismatch on slice %d", e.ID)
		}
		out.VerifiedEntries++
	}
	if err := context.Cause(ctx); err != nil {
		return resultSummary{}, err
	}
	if out.Ops == 0 || out.VerifiedEntries != len(entries) {
		return resultSummary{}, errors.New("incomplete verification")
	}
	ok := true
	out.VerifyOK = &ok
	out.DurationSec = time.Since(start).Seconds()
	return out, nil
}

type task struct {
	mapping   cg.SliceMapping
	off, size uint32
}

func measure(ctx context.Context, read readFunc, entries []sliceEntry, o options) (resultSummary, error) {
	var tasks []task
	for range o.rounds {
		for _, e := range entries {
			for off := uint32(0); off < e.Length; {
				if err := ctx.Err(); err != nil {
					return resultSummary{}, context.Cause(ctx)
				}
				size := min(uint32(o.reqSize), e.Length-off)
				tasks = append(tasks, task{e.mapping(), off, size})
				off += size
			}
		}
	}
	if len(tasks) == 0 {
		return resultSummary{}, errors.New("no reads scheduled")
	}
	if o.mode == "rand" {
		rand.Shuffle(len(tasks), func(i, j int) { tasks[i], tasks[j] = tasks[j], tasks[i] })
	}

	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	workers := min(len(tasks), o.concurrency)
	jobs := make(chan int, min(len(tasks), workers*4))
	samples := make([]time.Duration, len(tasks))
	// Each worker owns its counter and every job owns one sample slot.
	counts := make([]struct {
		ops   int
		bytes int64
	}, workers)
	var wg sync.WaitGroup
	start := time.Now()
	for worker := range workers {
		wg.Go(func() {
			var ops int
			var nbytes int64
			defer func() {
				counts[worker].ops = ops
				counts[worker].bytes = nbytes
			}()
			buf := make([]byte, o.reqSize)
			for i := range jobs {
				if ctx.Err() != nil {
					return
				}
				t := tasks[i]
				before := time.Now()
				if err := readFull(ctx, read, t.mapping, t.off, buf[:t.size]); err != nil {
					cancel(err)
					return
				}
				samples[i] = time.Since(before)
				ops++
				nbytes += int64(t.size)
			}
		})
	}
send:
	for i := range tasks {
		select {
		case jobs <- i:
		case <-ctx.Done():
			break send
		}
	}
	close(jobs)
	wg.Wait()
	elapsed := time.Since(start)
	if err := context.Cause(ctx); err != nil {
		return resultSummary{}, err
	}
	var out resultSummary
	for _, c := range counts {
		out.Ops += c.ops
		out.TotalBytes += c.bytes
	}
	if out.Ops != len(tasks) || elapsed <= 0 {
		return resultSummary{}, errors.New("incomplete or unmeasurable run")
	}
	slices.Sort(samples)
	out.DurationSec = elapsed.Seconds()
	out.timings = &timings{
		ThroughputM: float64(out.TotalBytes) / (1024 * 1024) / out.DurationSec,
		P50Ms:       percentileMs(samples, .50),
		P95Ms:       percentileMs(samples, .95),
		P99Ms:       percentileMs(samples, .99),
	}
	return out, nil
}

func run(ctx context.Context, o options, w io.Writer) error {
	entries, err := loadManifest(o.manifest)
	if err != nil {
		return err
	}
	// Validate the entire manifest before opening a connection or reading data.
	if err = validateEntries(entries, o.verify); err != nil {
		return err
	}
	f, err := loadFormat(o.format)
	if err != nil {
		return err
	}
	reg := prometheus.NewRegistry()
	rdr, cleanup, err := cgruntime.StartMountWithMetrics(ctx, o.config, f, reg)
	if err != nil {
		return fmt.Errorf("start mount: %w", err)
	}
	defer cleanup()
	var result resultSummary
	if o.verify {
		result, err = verifyEntries(ctx, rdr.ReadMapping, entries, o.reqSize)
	} else {
		result, err = measure(ctx, rdr.ReadMapping, entries, o)
	}
	if err != nil {
		return err
	}
	result.Metrics = collectMetrics(reg)
	if err = context.Cause(ctx); err != nil {
		return err
	}
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(result)
}

func main() {
	o, err := parseOptions(os.Args[1:])
	if errors.Is(err, flag.ErrHelp) {
		return
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err = run(ctx, o, os.Stdout)
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, "bench:", err)
		os.Exit(1)
	}
}
