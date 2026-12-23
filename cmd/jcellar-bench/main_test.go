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

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
)

func TestVerifyOptions(t *testing.T) {
	base := []string{"-config", "c", "-format", "f", "-manifest", "m"}
	o, err := parseOptions(base)
	if err != nil || o.concurrency != 4 || o.verify {
		t.Fatalf("defaults: %+v %v", o, err)
	}
	base = append(base, "-verify")
	o, err = parseOptions(base)
	if err != nil || o.concurrency != 1 || !o.verify {
		t.Fatalf("verify defaults: %+v %v", o, err)
	}
	for _, arg := range []string{"-mode=rand", "-rounds=2", "-concurrency=2", "-req-size=4294967296"} {
		if _, err := parseOptions(append(base, arg)); err == nil {
			t.Errorf("accepted %s", arg)
		}
	}
	if _, err := parseOptions(append(base, "-concurrency=1")); err != nil {
		t.Fatal(err)
	}
}

func TestRejectBeforeMount(t *testing.T) {
	manifest := filepath.Join(t.TempDir(), "manifest.json")
	good := sliceEntry{ID: 1, Size: 1, Length: 1, SHA256: strings.Repeat("0", 64)}
	for _, bad := range []sliceEntry{
		{ID: 2, Size: 1, Length: 1},
		{ID: 2, Size: 1, Length: 1, SHA256: strings.Repeat("x", 64)},
		{ID: 2, Size: 1, Length: 0, SHA256: good.SHA256},
		{ID: 2, Size: 1, Length: 2, SHA256: good.SHA256},
		{ID: 0, Size: 1, Length: 1, SHA256: good.SHA256},
	} {
		data, err := json.Marshal([]sliceEntry{good, bad})
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(manifest, data, 0600); err != nil {
			t.Fatal(err)
		}
		var out bytes.Buffer
		err = run(t.Context(), options{manifest: manifest, verify: true}, &out)
		if err == nil || !strings.Contains(err.Error(), "entry 1") || out.Len() != 0 {
			t.Fatalf("bad entry %+v: output %q error %v", bad, out.String(), err)
		}
	}
}

func TestMeasureFullQueueStops(t *testing.T) {
	for _, tc := range []struct {
		name string
		want error
	}{
		{"denied", cg.Denied}, {"short", io.ErrUnexpectedEOF}, {"signal", context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, stop := context.WithCancel(context.Background())
				defer stop()
				entered, release := make(chan struct{}), make(chan struct{})
				read := func(ctx context.Context, _ cg.SliceMapping, _ uint32, _ []byte) (int, error) {
					close(entered)
					select {
					case <-ctx.Done():
						return 0, ctx.Err()
					case <-release:
						if tc.name == "short" {
							return 0, nil
						}
						return 0, tc.want
					}
				}
				done := make(chan error, 1)
				go func() {
					result, err := measure(ctx, read, []sliceEntry{{ID: 1, Size: 6, Length: 6}}, options{rounds: 1, reqSize: 1, concurrency: 1})
					if result.Ops != 0 || result.timings != nil {
						t.Error("published partial results")
					}
					done <- err
				}()
				<-entered
				// Worker holds job 1, the four slots are full, send 6 is blocked.
				synctest.Wait()
				if tc.name == "signal" {
					stop()
				} else {
					close(release)
				}
				select {
				case err := <-done:
					if !errors.Is(err, tc.want) {
						t.Fatalf("want %v, got %v", tc.want, err)
					}
				case <-time.After(time.Second):
					t.Fatal("producer did not exit")
				}
			})
		})
	}
}

func TestFirstErrorCancelsInFlight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		other := make(chan struct{})
		var returned atomic.Bool
		read := func(ctx context.Context, _ cg.SliceMapping, off uint32, _ []byte) (int, error) {
			if off == 0 {
				<-other
				return 0, cg.Denied
			}
			close(other)
			<-ctx.Done()
			returned.Store(true)
			return 0, ctx.Err()
		}
		_, err := measure(t.Context(), read, []sliceEntry{{ID: 1, Size: 16, Length: 16}}, options{reqSize: 1, rounds: 1, concurrency: 2})
		if !errors.Is(err, cg.Denied) || !returned.Load() {
			t.Fatalf("first error or cleanup lost: %v", err)
		}
	})
}

func TestBenchActualSamples(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const size = 4 << 20
		data := bytes.Repeat([]byte{0, 1, 2, 3}, size/4)
		sum := sha256.Sum256(data)
		entries := []sliceEntry{{ID: 1, Length: size, Size: size, SHA256: strings.ToUpper(hex.EncodeToString(sum[:]))}}
		var calls atomic.Int64
		read := func(_ context.Context, _ cg.SliceMapping, off uint32, dst []byte) (int, error) {
			calls.Add(1)
			time.Sleep(2 * time.Millisecond)
			return copy(dst, data[off:]), nil
		}
		for _, mode := range []string{"seq", "rand"} {
			calls.Store(0)
			result, err := measure(t.Context(), read, entries, options{mode: mode, reqSize: 1 << 20, rounds: 2, concurrency: 3})
			if err != nil || result.Ops != 8 || calls.Load() != 8 || result.TotalBytes != 2*size || result.VerifyOK != nil || result.timings == nil || result.P99Ms != 2 {
				t.Fatalf("performance: %+v, %v", result, err)
			}
			raw, err := json.Marshal(result)
			if err != nil || !bytes.Contains(raw, []byte(`"verify_ok":null`)) || !bytes.Contains(raw, []byte(`"p50_ms":2`)) {
				t.Fatalf("performance JSON: %s %v", raw, err)
			}
		}
		calls.Store(0)
		result, err := verifyEntries(t.Context(), read, entries, 1<<20)
		if err != nil || result.Ops != 4 || result.TotalBytes != size || calls.Load() != 4 || result.VerifiedEntries != 1 || result.VerifyOK == nil || !*result.VerifyOK {
			t.Fatalf("verification: %+v, %v", result, err)
		}
		raw, err := json.Marshal(result)
		if err != nil || bytes.Contains(raw, []byte("p50_ms")) || !bytes.Contains(raw, []byte(`"verify_ok":true`)) {
			t.Fatalf("verification JSON: %s %v", raw, err)
		}
		entries[0].SHA256 = strings.Repeat("0", 64)
		if out, err := verifyEntries(t.Context(), read, entries, 1<<20); err == nil || out.VerifyOK != nil {
			t.Fatal("accepted wrong digest")
		}
	})
}

func TestVerifyInterrupted(t *testing.T) {
	entries := []sliceEntry{{ID: 1, Size: 5, Length: 5, SHA256: strings.Repeat("0", 64)}}
	for _, want := range []error{context.Canceled, io.ErrUnexpectedEOF, cg.Denied} {
		ctx, cancel := context.WithCancel(t.Context())
		read := func(_ context.Context, _ cg.SliceMapping, off uint32, dst []byte) (int, error) {
			if off == 0 {
				return len(dst), nil
			}
			if len(dst) != 1 {
				t.Fatal("wrong final range")
			}
			switch want {
			case context.Canceled:
				cancel()
				return len(dst), nil
			case io.ErrUnexpectedEOF:
				return 0, nil
			default:
				return 0, want
			}
		}
		out, err := verifyEntries(ctx, read, entries, 4)
		cancel()
		if !errors.Is(err, want) || out.VerifyOK != nil {
			t.Fatalf("want %v, got %+v %v", want, out, err)
		}
	}
}
