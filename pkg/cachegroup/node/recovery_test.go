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
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
)

func TestRecoveryDuplicatePath(t *testing.T) {
	root := t.TempDir()
	d, err := openDisk(root, blockDiskSize(4))
	if err != nil {
		t.Fatal(err)
	}
	a := block{"g", request(cg.SubmitLoad, 1).Key}
	if err = d.publish(a, []byte("abcd")); err != nil {
		t.Fatal(err)
	}
	if err = d.close(); err != nil {
		t.Fatal(err)
	}
	stray := filepath.Join(d.root, a.id())
	if err = os.WriteFile(stray, []byte("duplicate"), 0600); err != nil {
		t.Fatal(err)
	}
	d, err = openDisk(root, blockDiskSize(4))
	if err != nil {
		t.Fatal(err)
	}
	defer d.close()
	if d.skipped != 1 || d.used != blockDiskSize(4) || d.lru.Len() != 1 || len(d.entries) != 1 {
		t.Fatal(d.used, d.lru.Len())
	}
	if _, err = os.Stat(stray); err != nil {
		t.Fatal(err)
	}
}

func TestStartupIsolatesDiskErrors(t *testing.T) {
	for _, fault := range []error{syscall.EIO, syscall.EROFS, syscall.ENOSPC, syscall.EACCES} {
		good, bad := t.TempDir(), t.TempDir()
		prepare := func(r string, n int64, mode Mode) (*disk, error) {
			if r == bad {
				return nil, fault
			}
			return prepareDisk(r, n, mode)
		}
		if _, err := openDisksUsing([]string{bad, bad}, 1000, ModeFSCache, prepare); err != fault {
			t.Fatal(err)
		}
		m, err := openDisksUsing([]string{good, bad, t.TempDir()}, 3*blockDiskSize(4), ModeFSCache, prepare)
		if fault == syscall.EACCES {
			if err != fault {
				t.Fatal(err)
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		defer m.close()
		if m.perDisk != blockDiskSize(4) || len(m.disks) != 3 || !m.disks[1].unhealthy.Load() {
			t.Fatal("lost disk slot")
		}
		b := block{"g", request(cg.SubmitLoad, 1).Key}
		if err := m.publish(b, []byte("data")); err != nil {
			t.Fatal(err)
		}
		if data, st := m.read(b); st != cg.Data || string(data) != "data" {
			t.Fatal(st)
		}
		if _, err = openDisks([]string{good, t.TempDir()}, 1000); err != cg.Busy {
			t.Fatal(err)
		}
	}
}

func TestModeCheckBeforeCleanup(t *testing.T) {
	a, b := t.TempDir(), t.TempDir()
	d, err := openDiskWithMode(b, 4096, ModeKVCache)
	if err != nil {
		t.Fatal(err)
	}
	if err = d.close(); err != nil {
		t.Fatal(err)
	}
	tmp := filepath.Join(a, "jcellar-v2", ".tmp")
	if err = os.MkdirAll(tmp, 0700); err != nil {
		t.Fatal(err)
	}
	marker := filepath.Join(tmp, "aborted")
	if err = os.WriteFile(marker, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := openDisks([]string{a, b}, 8192); err != cg.Invalid {
		t.Fatal(err)
	}
	if _, err := os.Stat(marker); err != nil {
		t.Fatal("premature cleanup", err)
	}
}

func TestPerDiskCooldown(t *testing.T) {
	n, s := fixture(t)
	m, err := openDisks([]string{t.TempDir(), t.TempDir()}, 4096)
	if err != nil {
		t.Fatal(err)
	}
	defer m.close()
	old := n.owned
	defer func() { n.owned = old; n.disk = old }()
	n.owned = m
	n.disk = m
	a := request(cg.SubmitLoad, 1)
	b := request(cg.SubmitLoad, 2)
	for m.pick(block{"g", a.Key}) == m.pick(block{"g", b.Key}) {
		b.Key.SliceID++
	}
	d := m.pick(block{"g", a.Key})
	d.renameFile = func(string, string) error { return syscall.ENOSPC }
	check(t, handle(n, a), cg.Accepted, "")
	receive(t, s.calls).reply <- []byte("abcd")
	wait(t, func() bool { return empty(n) })
	check(t, handle(n, a), cg.Busy, "")
	check(t, handle(n, b), cg.Accepted, "")
	receive(t, s.calls).reply <- []byte("efgh")
	wait(t, func() bool { return empty(n) })
	if _, st := m.read(block{"g", b.Key}); st != cg.Data {
		t.Fatal(st)
	}
	d.mu.Lock()
	d.retryAfter = time.Now().Add(-time.Millisecond)
	d.mu.Unlock()
	entered, release := make(chan struct{}), make(chan struct{})
	d.renameFile = func(from, to string) error { close(entered); <-release; return os.Rename(from, to) }
	result := make(chan error, 1)
	go func() { result <- d.publish(block{"g", a.Key}, []byte("abcd")) }()
	receive(t, entered)
	busy := d.publish(block{"g", b.Key}, []byte("efgh"))
	close(release)
	if err := receive(t, result); err != nil || busy != cg.Busy || !d.canPublish() {
		t.Fatal(err, busy)
	}
}
