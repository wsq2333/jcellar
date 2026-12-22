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

package node

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
	"github.com/wsq2333/jcellar/pkg/cachegroup/auth"
	"github.com/wsq2333/jcellar/pkg/cachegroup/rpc"
)

func TestNodeModeLockAndCrossModeRejection(t *testing.T) {
	// 1. Fresh dir initialized as fs_cache refuses kv_cache reopen (I7).
	dir := t.TempDir()
	d, err := openDiskWithMode(dir, 16<<20, ModeFSCache)
	if err != nil {
		t.Fatal(err)
	}
	if err = d.close(); err != nil {
		t.Fatal(err)
	}
	if _, err = openDiskWithMode(dir, 16<<20, ModeKVCache); err != cg.Invalid {
		t.Fatalf("expected Invalid when mounting fs_cache dir as kv_cache, got %v", err)
	}
	// Reopening as fs_cache succeeds.
	d, err = openDiskWithMode(dir, 16<<20, ModeFSCache)
	if err != nil {
		t.Fatalf("reopen as fs_cache failed: %v", err)
	}
	_ = d.close()

	// 2. Legacy non-empty dir without node.mode refuses kv_cache.
	legacyDir := t.TempDir()
	d, err = openDiskWithMode(legacyDir, 16<<20, ModeFSCache)
	if err != nil {
		t.Fatal(err)
	}
	b := block{"g", request(cg.SubmitLoad, 1).Key}
	if err = d.publish(b, []byte("abcd")); err != nil {
		t.Fatal(err)
	}
	_ = d.close()
	_ = os.Remove(filepath.Join(d.root, modeFileName))
	if _, err = openDiskWithMode(legacyDir, 16<<20, ModeKVCache); err != cg.Invalid {
		t.Fatalf("expected Invalid when mounting legacy non-empty dir as kv_cache, got %v", err)
	}

	// 3. Top-layer mode gate: kv_cache rejects POSIX Handle, fs_cache rejects HandleKV (I6 / I7).
	n, _ := fixture(t)
	n.mode = ModeKVCache
	check(t, handle(n, request(cg.ReadCached, 1)), cg.Unsupported, "")
	if st, _ := (binaryAdapter{n: n}).HandleKV(context.Background(), auth.Peer{}, rpc.OpKVExists, nil); st != cg.Unsupported {
		t.Fatalf("expected Unsupported stub for kv_cache HandleKV before P1-T08, got %s", st)
	}
	n.mode = ModeFSCache
	if st, _ := (binaryAdapter{n: n}).HandleKV(context.Background(), auth.Peer{}, rpc.OpKVExists, nil); st != cg.Unsupported {
		t.Fatalf("expected Unsupported for HandleKV in fs_cache mode, got %s", st)
	}
}

func TestL1HitAuthzAndPublishFailure(t *testing.T) {
	n, s := fixture(t)
	l1, err := NewDRAMCache(1<<20, 4<<20, "sieve")
	if err != nil {
		t.Fatal(err)
	}
	n.l1 = l1
	counted := &countedDisk{store: n.disk}
	n.disk = counted

	// Publish failure must NOT promote block to L1 (I4).
	stalled := &stalledDisk{n.disk, make(chan struct{}), make(chan struct{})}
	n.disk = stalled
	close(stalled.release)
	r := async(n, context.Background(), request(cg.ReadThrough, 1))
	receive(t, s.calls).reply <- []byte("abcd")
	receive(t, stalled.entered)
	check(t, receive(t, r), cg.Data, "bc")
	wait(t, func() bool { return empty(n) })
	if l1.Get((block{"g", request(cg.ReadCached, 1).Key}).id()) != nil {
		t.Fatal("failed publish must not populate L1")
	}

	// Restore disk, populate L1 directly, verify zero disk reads on hit and Authz-First (I5).
	n.disk = counted
	before := counted.reads.Load()
	blk := block{"g", request(cg.ReadCached, 2).Key}
	l1.Put(blk.id(), []byte("wxyz"))

	check(t, handle(n, request(cg.ReadCached, 2)), cg.Data, "xy")
	if got := counted.reads.Load() - before; got != 0 {
		t.Fatalf("L1 hit unexpectedly read L2 disk %d times", got)
	}
	if st := n.Stats(); st.L1Hits != 1 || st.CachedHits != 1 || st.CachedBytes != 2 {
		t.Fatalf("unexpected L1 stats: %+v", st)
	}

	// Denied request must fail closed even when resident in L1 (I5).
	s.denied.Store(true)
	check(t, handle(n, request(cg.ReadCached, 2)), cg.Denied, "")
	if st := n.Stats(); st.L1Hits != 1 || st.CachedHits != 1 || st.CachedBytes != 2 {
		t.Fatalf("denied request leaked L1 hit metrics: %+v", st)
	}
}
