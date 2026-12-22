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
	"errors"
	"os"
	"strings"
	"syscall"
	"testing"

	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
)

func TestPublicationReservation(t *testing.T) {
	d, err := openDisk(t.TempDir(), blockDiskSize(4))
	if err != nil {
		t.Fatal(err)
	}
	defer d.close()
	a := block{"g", request(cg.SubmitLoad, 1).Key}
	b := block{"g", request(cg.SubmitLoad, 2).Key}
	for shardIndex(a.id()) == shardIndex(b.id()) {
		b.key.SliceID++
	}
	entered, release := make(chan struct{}), make(chan struct{})
	d.renameFile = func(tmp, target string) error {
		if strings.HasSuffix(target, a.id()) {
			close(entered)
			<-release
		}
		return os.Rename(tmp, target)
	}
	done := make(chan error, 1)
	go func() { done <- d.publish(a, []byte("abcd")) }()
	<-entered
	err = d.publish(b, []byte("efgh"))
	close(release)
	if e := <-done; e != nil {
		t.Fatal(e)
	}
	if err != cg.Busy || d.used != d.limit || len(d.entries) != 1 {
		t.Fatalf("second=%v used=%d limit=%d", err, d.used, d.limit)
	}
}

func TestPublicationRetryAndRollback(t *testing.T) {
	d, err := openDisk(t.TempDir(), 3*blockDiskSize(4))
	if err != nil {
		t.Fatal(err)
	}
	defer d.close()
	a := block{"g", request(cg.SubmitLoad, 1).Key}
	b := block{"g", request(cg.SubmitLoad, 2).Key}
	for _, k := range []block{a, b} {
		if err := d.publish(k, []byte("abcd")); err != nil {
			t.Fatal(err)
		}
	}
	d.renameFile = func(string, string) error { return syscall.EACCES }
	if err := d.publish(a, []byte("abcd")); !errors.Is(err, syscall.EACCES) {
		t.Fatal(err)
	}
	if data, st := d.read(a); st != cg.Data || string(data) != "abcd" {
		t.Errorf("old publication lost: %s", st)
	}
	calls := 0
	d.renameFile = func(tmp, target string) error {
		calls++
		if calls == 1 {
			return syscall.ENOSPC
		}
		return os.Rename(tmp, target)
	}
	if err := d.publish(a, []byte("abcd")); err != nil || calls != 2 {
		t.Fatalf("retry: %v calls=%d", err, calls)
	}
	if _, st := d.read(b); st != cg.Miss {
		t.Fatal(st)
	}
	if files, err := os.ReadDir(d.tmpDir); err != nil || len(files) != 0 {
		t.Fatal(files, err)
	}
}

type failingStage struct {
	stagingFile
	closeOnly bool
}

func (f failingStage) Write(b []byte) (int, error) {
	if !f.closeOnly {
		return 0, syscall.ENOSPC
	}
	return f.stagingFile.Write(b)
}

func (f failingStage) Close() error { _ = f.stagingFile.Close(); return syscall.ENOSPC }
func TestPublicationStagingFailures(t *testing.T) {
	for _, closeOnly := range []bool{false, true} {
		d, err := openDisk(t.TempDir(), 2*blockDiskSize(4))
		if err != nil {
			t.Fatal(err)
		}
		defer d.close()
		a := block{"g", request(cg.SubmitLoad, 1).Key}
		b := block{"g", request(cg.SubmitLoad, 2).Key}
		if err := d.publish(a, []byte("abcd")); err != nil {
			t.Fatal(err)
		}
		attempts := 0
		create := d.createTemp
		d.createTemp = func(dir, pat string) (stagingFile, error) {
			attempts++
			f, err := create(dir, pat)
			return failingStage{f, closeOnly}, err
		}
		if err := d.publish(b, []byte("efgh")); !errors.Is(err, syscall.ENOSPC) {
			t.Fatal(err)
		}
		if attempts != 2 || d.reserved != 0 || len(d.publishing) != 0 || d.used != 0 {
			t.Fatalf("attempts=%d reserved=%d used=%d", attempts, d.reserved, d.used)
		}
		if files, err := os.ReadDir(d.tmpDir); err != nil || len(files) != 0 {
			t.Fatal(files, err)
		}
	}
}
