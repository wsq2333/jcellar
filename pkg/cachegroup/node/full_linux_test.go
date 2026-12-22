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
	"syscall"
	"testing"

	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
)

// Opt in only on an empty, dedicated 6 MiB tmpfs. Two 4 MiB blocks fit
// the logical quota, but only one fits the backing filesystem.
func TestPublicationRealENOSPC(t *testing.T) {
	root := os.Getenv("JCELLAR_TEST_TMPFS")
	if root == "" {
		t.Skip("set JCELLAR_TEST_TMPFS to a disposable empty 6 MiB tmpfs")
	}
	var fs syscall.Statfs_t
	if err := syscall.Statfs(root, &fs); err != nil {
		t.Fatal(err)
	}
	const tmpfsMagic = 0x01021994
	if fs.Type != tmpfsMagic || uint64(fs.Bsize)*fs.Blocks != 6<<20 || fs.Bavail != fs.Blocks {
		t.Fatal("requires a fresh private 6 MiB tmpfs")
	}
	if entries, err := os.ReadDir(root); err != nil || len(entries) != 0 {
		t.Fatal("expected empty directory", err)
	}
	dir, err := os.MkdirTemp(root, "jcellar-full-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	const size = 4 << 20
	d, err := openDisk(dir, 2*blockDiskSize(size))
	if err != nil {
		t.Fatal(err)
	}
	defer d.close()
	a := block{"g", request(cg.SubmitLoad, 1).Key}
	a.key.BlockLength = size
	b := a
	b.key.SliceID++
	data := make([]byte, size)
	if err := d.publish(a, data); err != nil {
		t.Fatal(err)
	}
	// Verify the kernel itself rejected the first stage and the retry succeeded.
	create := d.createTemp
	attempts := 0
	var full bool
	d.createTemp = func(dir, pattern string) (stagingFile, error) {
		attempts++
		f, err := create(dir, pattern)
		return &observedStage{f, &full}, err
	}
	if err := d.publish(b, data); err != nil {
		t.Fatal(err)
	}
	if !full || attempts != 2 || d.reserved != 0 || d.used != blockDiskSize(size) {
		t.Fatal(full, attempts, d.reserved, d.used)
	}
	if _, st := d.read(a); st != cg.Miss {
		t.Fatal(st)
	}
	if _, st := d.read(b); st != cg.Data {
		t.Fatal(st)
	}
}

type observedStage struct {
	stagingFile
	full *bool
}

func (f *observedStage) Write(b []byte) (int, error) {
	n, err := f.stagingFile.Write(b)
	if errors.Is(err, syscall.ENOSPC) {
		*f.full = true
	}
	return n, err
}
