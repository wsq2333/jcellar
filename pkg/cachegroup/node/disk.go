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
	"container/list"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"hash/crc32"
	"hash/fnv"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"syscall"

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

// On-disk v2 format (JCB2):
//   [magic: 4B "JCB2"] [id: 64B hex] [payload: blockLen B] [crc32c: numSub*4 B]
// Each 64 KiB sub-block has a Castagnoli CRC32C checksum so range reads only
// fetch and verify the overlapping sub-blocks instead of the full block.
const (
	magic        = "JCB2"
	idHexLen     = 64
	headerLen    = len(magic) + idHexLen
	subBlockSize = 64 << 10 // 64 KiB
	numShards    = 64
)

var (
	crc32cTable  = crc32.MakeTable(crc32.Castagnoli)
	subBlockPool = sync.Pool{
		New: func() any {
			b := make([]byte, subBlockSize)
			return &b
		},
	}
)

func subBlockCount(blockLen int) int {
	if blockLen <= 0 {
		return 0
	}
	return (blockLen-1)/subBlockSize + 1
}

func crcBytes(blockLen int) int64 {
	return int64(subBlockCount(blockLen)) * 4
}

func blockDiskSize(blockLen uint32) int64 {
	return int64(headerLen) + int64(blockLen) + crcBytes(int(blockLen))
}

func computeChecksums(data []byte) []byte {
	n := subBlockCount(len(data))
	out := make([]byte, n*4)
	for i := 0; i < n; i++ {
		start := i * subBlockSize
		end := start + subBlockSize
		if end > len(data) {
			end = len(data)
		}
		binary.BigEndian.PutUint32(out[i*4:], crc32.Checksum(data[start:end], crc32cTable))
	}
	return out
}

func shardIndex(id string) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(id))
	return int(h.Sum32() % numShards)
}

type entry struct {
	id   string
	size int64
}

type disk struct {
	root       string
	tmpDir     string
	mode       Mode
	lock       *flock.Flock
	limit      int64
	unhealthy  atomic.Bool
	removeFile func(string) error // defaults to os.Remove; overridden in fault-injection tests
	renameFile func(string, string) error
	shardLocks [numShards]sync.Mutex // serializes per-key namespace changes without blocking unrelated keys
	mu         sync.Mutex            // protects index, LRU, and used bytes
	used       int64
	entries    map[string]*list.Element
	lru        list.List
}

func openDisk(root string, limit int64) (*disk, error) {
	return openDiskWithMode(root, limit, ModeFSCache)
}

func openDiskWithMode(root string, limit int64, mode Mode) (*disk, error) {
	mode, err := normalizeMode(mode)
	if err != nil {
		return nil, err
	}
	if root == "" || limit <= 0 {
		return nil, cg.Invalid
	}
	// Scope cleanup and locking to our own subdirectory on the supplied disk.
	root = filepath.Join(root, "jcellar-v2")
	tmpDir := filepath.Join(root, ".tmp")
	if err := os.MkdirAll(tmpDir, 0700); err != nil {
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
	d := &disk{
		root:       root,
		tmpDir:     tmpDir,
		mode:       mode,
		lock:       lock,
		limit:      limit,
		removeFile: os.Remove,
		renameFile: os.Rename,
		entries:    make(map[string]*list.Element),
	}
	if err = d.recover(); err != nil {
		_ = lock.Unlock()
		return nil, err
	}
	return d, nil
}

func (d *disk) dataPath(id string) string {
	return filepath.Join(d.root, id[:2], id[2:4], id)
}

func (d *disk) recover() error {
	// Sweep aborted temp files from previous runs.
	if tmpEntries, err := os.ReadDir(d.tmpDir); err == nil {
		for _, f := range tmpEntries {
			if err = os.RemoveAll(filepath.Join(d.tmpDir, f.Name())); err != nil {
				return err
			}
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}

	var saved []os.FileInfo
	err := filepath.WalkDir(d.root, func(path string, de os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if de.IsDir() {
			if path == d.tmpDir {
				return filepath.SkipDir
			}
			return nil
		}
		name := de.Name()
		if !de.Type().IsRegular() || len(name) != idHexLen {
			return nil
		}
		if _, err = hex.DecodeString(name); err != nil {
			return nil
		}
		info, err := de.Info()
		if err != nil {
			return err
		}
		saved = append(saved, info)
		return nil
	})
	if err != nil {
		return err
	}
	if err = verifyOrCreateModeFile(d.root, d.mode, len(saved) > 0); err != nil {
		return err
	}
	sort.Slice(saved, func(i, j int) bool { return saved[i].ModTime().Before(saved[j].ModTime()) })
	for _, f := range saved {
		d.insert(f.Name(), f.Size())
	}
	return d.makeSpace(0)
}

func (d *disk) insert(id string, size int64) {
	d.mu.Lock()
	d.entries[id] = d.lru.PushBack(entry{id, size})
	d.used += size
	d.mu.Unlock()
}

// remove compares index identity so a delayed corruption report cannot unlink
// a newer publication. Caller holds d.shardLocks[shardIndex(id)] (or runs in startup).
func (d *disk) remove(id string, expected *list.Element) error {
	d.mu.Lock()
	current := d.entries[id]
	d.mu.Unlock()
	if current == nil || current != expected {
		return nil
	}
	err := d.removeFile(d.dataPath(id))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		d.markIfIOErr(err)
		return err
	}
	d.mu.Lock()
	if d.entries[id] == expected {
		delete(d.entries, id)
		d.lru.Remove(expected)
		d.used -= expected.Value.(entry).size
	}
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
		if old == nil {
			return cg.Busy
		}
		id := old.Value.(entry).id
		sl := &d.shardLocks[shardIndex(id)]
		sl.Lock()
		err := d.remove(id, old)
		sl.Unlock()
		if err != nil {
			return err
		}
	}
}

func (d *disk) markIfIOErr(err error) {
	if errors.Is(err, syscall.EIO) || errors.Is(err, syscall.EROFS) {
		d.unhealthy.Store(true)
	}
}

func (d *disk) read(b block) ([]byte, cg.Status) {
	return d.readRange(b, cg.BlockRange{Offset: 0, Length: b.key.BlockLength})
}

func (d *disk) readRange(b block, r cg.BlockRange) ([]byte, cg.Status) {
	return d.readRangeByID(b.id(), b, r)
}

func (d *disk) readRangeByID(id string, b block, r cg.BlockRange) ([]byte, cg.Status) {
	if d.unhealthy.Load() {
		return nil, cg.Unavailable
	}
	blockLen := int(b.key.BlockLength)
	if blockLen == 0 || r.Length == 0 || int(r.Offset) >= blockLen || int(r.Length) > blockLen-int(r.Offset) {
		return nil, cg.Invalid
	}
	d.mu.Lock()
	e := d.entries[id]
	if e != nil {
		d.lru.MoveToBack(e)
	}
	d.mu.Unlock()
	if e == nil {
		return nil, cg.Miss
	}

	f, err := os.Open(d.dataPath(id))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			d.evictCorrupt(id, e)
			return nil, cg.Miss
		}
		d.markIfIOErr(err)
		return nil, cg.Unavailable
	}
	defer f.Close()

	fi, err := f.Stat()
	if err != nil {
		d.markIfIOErr(err)
		return nil, cg.Unavailable
	}
	expectedSize := blockDiskSize(b.key.BlockLength)
	if fi.Size() != expectedSize {
		d.evictCorrupt(id, e)
		return nil, cg.Corrupt
	}

	var hdr [headerLen]byte
	if _, err = f.ReadAt(hdr[:], 0); err != nil {
		d.markIfIOErr(err)
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			d.evictCorrupt(id, e)
			return nil, cg.Corrupt
		}
		return nil, cg.Unavailable
	}
	if string(hdr[:len(magic)]) != magic || string(hdr[len(magic):]) != id {
		d.evictCorrupt(id, e)
		return nil, cg.Corrupt
	}

	// Compute the 64 KiB aligned window covering [r.Offset, r.Offset+r.Length).
	reqStart := int(r.Offset)
	reqEnd := reqStart + int(r.Length)
	firstSub := reqStart / subBlockSize
	lastSub := (reqEnd - 1) / subBlockSize
	alignedStart := firstSub * subBlockSize
	alignedEnd := (lastSub + 1) * subBlockSize
	if alignedEnd > blockLen {
		alignedEnd = blockLen
	}
	alignedLen := alignedEnd - alignedStart

	// Fast path: aligned requests read directly into the returned buffer (zero clone).
	var readBuf []byte
	var pooled *[]byte
	if alignedStart == reqStart && alignedEnd == reqEnd {
		readBuf = make([]byte, alignedLen)
	} else if alignedLen <= subBlockSize {
		pooled = subBlockPool.Get().(*[]byte)
		readBuf = (*pooled)[:alignedLen]
		defer subBlockPool.Put(pooled)
	} else {
		readBuf = make([]byte, alignedLen)
	}

	if _, err = f.ReadAt(readBuf, int64(headerLen)+int64(alignedStart)); err != nil {
		d.markIfIOErr(err)
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			d.evictCorrupt(id, e)
			return nil, cg.Corrupt
		}
		return nil, cg.Unavailable
	}

	subCount := lastSub - firstSub + 1
	var crcStack [64]byte // covers up to 16 sub-blocks (1 MiB) without heap alloc
	var crcBuf []byte
	if subCount*4 <= len(crcStack) {
		crcBuf = crcStack[:subCount*4]
	} else {
		crcBuf = make([]byte, subCount*4)
	}
	crcOff := int64(headerLen) + int64(blockLen) + int64(firstSub)*4
	if _, err = f.ReadAt(crcBuf, crcOff); err != nil {
		d.markIfIOErr(err)
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			d.evictCorrupt(id, e)
			return nil, cg.Corrupt
		}
		return nil, cg.Unavailable
	}

	for i := 0; i < subCount; i++ {
		s := i * subBlockSize
		end := s + subBlockSize
		if end > alignedLen {
			end = alignedLen
		}
		got := crc32.Checksum(readBuf[s:end], crc32cTable)
		want := binary.BigEndian.Uint32(crcBuf[i*4:])
		if got != want {
			d.evictCorrupt(id, e)
			return nil, cg.Corrupt
		}
	}

	if alignedStart == reqStart && alignedEnd == reqEnd {
		return readBuf, cg.Data
	}
	out := make([]byte, int(r.Length))
	copy(out, readBuf[reqStart-alignedStart:reqEnd-alignedStart])
	return out, cg.Data
}

func (d *disk) evictCorrupt(id string, e *list.Element) {
	sl := &d.shardLocks[shardIndex(id)]
	sl.Lock()
	_ = d.remove(id, e)
	sl.Unlock()
}

func (d *disk) publish(b block, data []byte) error {
	return d.publishByID(b.id(), b, data)
}

func (d *disk) publishByID(id string, b block, data []byte) error {
	if d.unhealthy.Load() {
		return cg.Unavailable
	}
	if uint64(len(data)) != uint64(b.key.BlockLength) {
		return cg.Corrupt
	}
	size := blockDiskSize(b.key.BlockLength)
	if size > d.limit {
		return cg.Busy
	}

	// Write header, payload, and CRC32C trailer completely outside locks.
	var hdr [headerLen]byte
	copy(hdr[:], magic)
	copy(hdr[len(magic):], id)
	sums := computeChecksums(data)

	target := d.dataPath(id)
	if err := os.MkdirAll(filepath.Dir(target), 0700); err != nil {
		d.markIfIOErr(err)
		return err
	}
	tmp, err := os.CreateTemp(d.tmpDir, ".fill-")
	if err != nil {
		d.markIfIOErr(err)
		return err
	}
	defer os.Remove(tmp.Name())
	if _, err = tmp.Write(hdr[:]); err == nil {
		_, err = tmp.Write(data)
	}
	if err == nil {
		_, err = tmp.Write(sums)
	}
	closeErr := tmp.Close()
	if err != nil {
		d.markIfIOErr(err)
		return err
	}
	if closeErr != nil {
		d.markIfIOErr(closeErr)
		return closeErr
	}

	// Lock only the key's shard to atomically replace prior entry and publish.
	sl := &d.shardLocks[shardIndex(id)]
	sl.Lock()
	d.mu.Lock()
	prior := d.entries[id]
	d.mu.Unlock()
	if prior != nil {
		if err = d.remove(id, prior); err != nil {
			sl.Unlock()
			d.markIfIOErr(err)
			return err
		}
	}
	sl.Unlock()

	if err = d.makeSpace(size); err != nil {
		return err
	}
	sl.Lock()
	err = d.renameFile(tmp.Name(), target)
	if err != nil {
		sl.Unlock()
		d.markIfIOErr(err)
		return err
	}
	// Replace any concurrent publication's index entry only after Rename succeeds,
	// so a failed Rename never leaves an orphaned file or leaks d.used.
	d.mu.Lock()
	if existing := d.entries[id]; existing != nil {
		d.lru.Remove(existing)
		d.used -= existing.Value.(entry).size
	}
	d.entries[id] = d.lru.PushBack(entry{id, size})
	d.used += size
	d.mu.Unlock()
	sl.Unlock()
	return nil
}

func (d *disk) close() error {
	return d.lock.Unlock()
}

// multiDisk stripes blocks across one or more independent NVMe directories.
// If a disk encounters EIO/EROFS, it is skipped while healthy disks keep serving.
type multiDisk struct {
	disks   []*disk
	perDisk int64
}

func openDisks(roots []string, totalLimit int64) (*multiDisk, error) {
	return openDisksWithMode(roots, totalLimit, ModeFSCache)
}

func openDisksWithMode(roots []string, totalLimit int64, mode Mode) (*multiDisk, error) {
	mode, err := normalizeMode(mode)
	if err != nil {
		return nil, err
	}
	if len(roots) == 0 || totalLimit <= 0 {
		return nil, cg.Invalid
	}
	perDisk := totalLimit / int64(len(roots))
	if perDisk <= 0 {
		return nil, cg.Invalid
	}
	disks := make([]*disk, 0, len(roots))
	for _, r := range roots {
		d, err := openDiskWithMode(r, perDisk, mode)
		if err != nil {
			for _, opened := range disks {
				_ = opened.close()
			}
			return nil, err
		}
		disks = append(disks, d)
	}
	return &multiDisk{disks: disks, perDisk: perDisk}, nil
}

func (m *multiDisk) perDiskLimit() int64 {
	return m.perDisk
}

func (m *multiDisk) pick(b block) *disk {
	return m.pickByID(b.id())
}

func (m *multiDisk) pickByID(id string) *disk {
	if len(m.disks) == 1 {
		return m.disks[0]
	}
	h := fnv.New64a()
	_, _ = h.Write([]byte(id))
	idx := int(h.Sum64() % uint64(len(m.disks)))
	for i := 0; i < len(m.disks); i++ {
		d := m.disks[(idx+i)%len(m.disks)]
		if !d.unhealthy.Load() {
			return d
		}
	}
	return m.disks[idx]
}

func (m *multiDisk) read(b block) ([]byte, cg.Status) {
	id := b.id()
	return m.pickByID(id).readRangeByID(id, b, cg.BlockRange{Offset: 0, Length: b.key.BlockLength})
}

func (m *multiDisk) readRange(b block, r cg.BlockRange) ([]byte, cg.Status) {
	id := b.id()
	return m.pickByID(id).readRangeByID(id, b, r)
}

func (m *multiDisk) publish(b block, data []byte) error {
	id := b.id()
	return m.pickByID(id).publishByID(id, b, data)
}

func (m *multiDisk) close() error {
	var first error
	for _, d := range m.disks {
		if err := d.close(); err != nil && first == nil {
			first = err
		}
	}
	return first
}
