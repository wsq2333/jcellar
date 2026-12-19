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

// Package node serves the read-only block cache of one cache-group member.
package node

import (
	"bytes"
	"container/list"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"github.com/gofrs/flock"
	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
)

type block struct {
	group string
	key   cg.BlockKey
}

func (b block) id() string {
	raw := b.key.Bytes()
	h := sha256.New()
	h.Write(raw[:])
	h.Write([]byte(b.group))
	return hex.EncodeToString(h.Sum(nil))
}

// The filename and the header bind the contents to the requested group and block.
const magic = "JCB1"
const headerLen = len(magic) + 64 + sha256.Size

type entry struct {
	id   string
	size int64
}
type disk struct {
	root     string
	lock     *flock.Flock
	limit    int64
	mutation sync.Mutex // serializes namespace changes, never held by ordinary reads
	mu       sync.Mutex // index and recency only
	used     int64
	entries  map[string]*list.Element
	lru      list.List
}

func openDisk(root string, limit int64) (*disk, error) {
	if root == "" || limit <= 0 {
		return nil, cg.Invalid
	}
	// Scope cleanup and locking to our own subdirectory on the supplied disk.
	root = filepath.Join(root, "juicefs-cachegroup-v1")
	if err := os.MkdirAll(root, 0700); err != nil {
		return nil, err
	}
	lock := flock.New(filepath.Join(root, "node.lock"))
	ok, err := lock.TryLock()
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, cg.Busy
	}
	d := &disk{root: root, lock: lock, limit: limit, entries: make(map[string]*list.Element)}
	if err = d.recover(); err != nil {
		lock.Unlock()
		return nil, err
	}
	return d, nil
}
func (d *disk) recover() error {
	files, err := os.ReadDir(d.root)
	if err != nil {
		return err
	}
	var saved []os.FileInfo
	for _, f := range files {
		if f.Type().IsRegular() && strings.HasPrefix(f.Name(), ".fill-") {
			if err = os.Remove(filepath.Join(d.root, f.Name())); err != nil {
				return err
			}
			continue
		}
		if !f.Type().IsRegular() || len(f.Name()) != 64 {
			continue
		}
		if _, err = hex.DecodeString(f.Name()); err != nil {
			continue
		}
		info, err := f.Info()
		if err != nil {
			return err
		}
		saved = append(saved, info)
	}
	sort.Slice(saved, func(i, j int) bool { return saved[i].ModTime().Before(saved[j].ModTime()) })
	for _, f := range saved {
		d.insert(f.Name(), f.Size())
	}
	return d.makeSpace(0)
}
func (d *disk) insert(id string, size int64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.entries[id] = d.lru.PushBack(entry{id, size})
	d.used += size
}

// Called under mutation (or during startup). Removal compares index identity
// so a delayed corruption report cannot unlink a newer publication.
func (d *disk) remove(id string, expected *list.Element) error {
	d.mu.Lock()
	current := d.entries[id]
	d.mu.Unlock()
	if current == nil || current != expected {
		return nil
	}
	err := os.Remove(filepath.Join(d.root, id))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	d.mu.Lock()
	delete(d.entries, id)
	d.lru.Remove(current)
	d.used -= current.Value.(entry).size
	d.mu.Unlock()
	return nil
}
func (d *disk) makeSpace(n int64) error {
	if n > d.limit {
		return cg.Busy
	}
	for {
		d.mu.Lock()
		fits := n <= d.limit-d.used
		old := d.lru.Front()
		d.mu.Unlock()
		if fits {
			return nil
		}
		if err := d.remove(old.Value.(entry).id, old); err != nil {
			return err
		}
	}
}
func (d *disk) read(b block) ([]byte, cg.Status) {
	id := b.id()
	d.mu.Lock()
	e := d.entries[id]
	if e != nil {
		d.lru.MoveToBack(e)
	}
	d.mu.Unlock()
	if e == nil {
		return nil, cg.Miss
	}
	f, err := os.Open(filepath.Join(d.root, id))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, cg.Unavailable
	}
	st := cg.Miss
	if err == nil {
		defer f.Close()
		data, err := io.ReadAll(io.LimitReader(f, int64(headerLen)+int64(b.key.BlockLength)+1))
		if err != nil {
			return nil, cg.Unavailable
		}
		if int64(len(data)) == int64(headerLen)+int64(b.key.BlockLength) && string(data[:len(magic)]) == magic && string(data[len(magic):headerLen-sha256.Size]) == id {
			sum := sha256.Sum256(data[headerLen:])
			if bytes.Equal(sum[:], data[headerLen-sha256.Size:headerLen]) {
				return data[headerLen:], cg.Data
			}
		}
		st = cg.Corrupt
	}
	d.mutation.Lock()
	err = d.remove(id, e)
	d.mutation.Unlock()
	if err != nil && st == cg.Miss {
		return nil, cg.Unavailable
	}
	return nil, st
}
func (d *disk) publish(b block, data []byte) error {
	if uint64(len(data)) != uint64(b.key.BlockLength) {
		return cg.Corrupt
	}
	id := b.id()
	size := int64(headerLen) + int64(len(data))
	d.mutation.Lock()
	defer d.mutation.Unlock()
	d.mu.Lock()
	prior := d.entries[id]
	d.mu.Unlock()
	if prior != nil {
		// A previous lookup may have found corruption but failed to unlink
		// it. Never count that index entry as a successful publication.
		if err := d.remove(id, prior); err != nil {
			return err
		}
	}
	if err := d.makeSpace(size); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(d.root, ".fill-")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	sum := sha256.Sum256(data)
	header := append([]byte(magic+id), sum[:]...)
	if _, err = tmp.Write(header); err == nil {
		_, err = tmp.Write(data)
	}
	closeErr := tmp.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if err = os.Rename(tmp.Name(), filepath.Join(d.root, id)); err != nil {
		return err
	}
	d.insert(id, size)
	return nil
}
