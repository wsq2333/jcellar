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
	"context"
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
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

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
//
//	[magic: 4B "JCB2"] [id: 64B hex] [payload: blockLen B] [crc32c: numSub*4 B]
//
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

type stagingFile interface {
	io.WriteCloser
	Name() string
}

type publication struct {
	prior    *list.Element
	reserved int64
	corrupt  bool
}

type disk struct {
	root           string
	tmpDir         string
	mode           Mode
	missingMode    bool
	skipped        int
	retryAfter     time.Time
	probing        bool
	lock           *flock.Flock
	limit          int64
	unhealthy      atomic.Bool
	removeFile     func(string) error // defaults to os.Remove; overridden in fault-injection tests
	renameFile     func(string, string) error
	shardLocks     [numShards]sync.Mutex // serializes per-key namespace changes without blocking unrelated keys
	mu             sync.Mutex            // protects index, LRU, and used bytes
	used, reserved int64
	publishing     map[string]*publication
	createTemp     func(string, string) (stagingFile, error)
	entries        map[string]*list.Element
	lru            list.List
}

func openDisk(root string, limit int64) (*disk, error) {
	return openDiskWithMode(root, limit, ModeFSCache)
}

func openDiskWithMode(root string, limit int64, mode Mode) (*disk, error) {
	m, err := openDisksWithMode([]string{root}, limit, mode)
	if err != nil {
		return nil, err
	}
	return m.disks[0], nil
}
func prepareDisk(root string, limit int64, mode Mode) (*disk, error) {
	if root == "" || limit <= 0 {
		return nil, cg.Invalid
	}
	// Scope cleanup and locking to our own subdirectory on the supplied disk.
	root = filepath.Join(root, "jcellar-v2")
	tmpDir := filepath.Join(root, ".tmp")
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
	d := &disk{
		root:       root,
		tmpDir:     tmpDir,
		mode:       mode,
		lock:       lock,
		limit:      limit,
		removeFile: os.Remove,
		renameFile: os.Rename,
		entries:    make(map[string]*list.Element),
		publishing: make(map[string]*publication),
		createTemp: func(dir, pattern string) (stagingFile, error) { return os.CreateTemp(dir, pattern) },
	}
	if d.missingMode, err = checkModeFile(root, mode); err != nil {
		_ = lock.Unlock()
		return nil, err
	}
	return d, nil
}

func (d *disk) dataPath(id string) string {
	return filepath.Join(d.root, id[:2], id[2:4], id)
}

func (d *disk) recover() error {
	if d.missingMode {
		if err := createModeFile(d.root, d.mode); err != nil {
			return err
		}
	}
	if err := os.MkdirAll(d.tmpDir, 0700); err != nil {
		return err
	}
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
	modePath, lockPath := filepath.Join(d.root, modeFileName), filepath.Join(d.root, "node.lock")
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
		if path == modePath || path == lockPath {
			return nil
		}
		if !de.Type().IsRegular() || len(name) != idHexLen || path != d.dataPath(name) || strings.ToLower(name) != name {
			d.skipped++
			return nil
		}
		if _, err = hex.DecodeString(name); err != nil {
			d.skipped++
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

	sort.Slice(saved, func(i, j int) bool { return saved[i].ModTime().Before(saved[j].ModTime()) })
	for _, f := range saved {
		d.insert(f.Name(), f.Size())
	}
	return d.reserve(context.Background(), nil, 0)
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

// reserve atomically checks and charges growth. A nil publication is used
// for startup trimming. Never wait on a shard lock while holding d.mu.
func (d *disk) reserve(ctx context.Context, p *publication, n int64) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		d.mu.Lock()
		if n <= d.limit-d.used-d.reserved {
			if p != nil {
				p.reserved = n
				d.reserved += n
			}
			d.mu.Unlock()
			return nil
		}
		d.mu.Unlock()
		// Recovery is single-threaded. A zero-length file still counts
		// as progress if its entry was actually removed.
		var before int
		if p == nil {
			before = d.lru.Len()
		}
		_, err := d.evictOne()
		if err != nil {
			return err
		}
		if p == nil && d.lru.Len() >= before {
			return cg.Invalid
		}
	}
}

func (d *disk) evictOne() (int64, error) {
	d.mu.Lock()
	old := d.lru.Front()
	for old != nil && d.publishing[old.Value.(entry).id] != nil {
		old = old.Next()
	}
	d.mu.Unlock()
	if old == nil {
		return 0, cg.Busy
	}
	victim := old.Value.(entry)
	sl := &d.shardLocks[shardIndex(victim.id)]
	sl.Lock()
	defer sl.Unlock()
	d.mu.Lock()
	eligible := d.entries[victim.id] == old && d.publishing[victim.id] == nil
	d.mu.Unlock()
	if !eligible {
		return 0, nil
	} // another writer made progress; recheck quota
	if err := d.remove(victim.id, old); err != nil {
		return 0, err
	}
	return victim.size, nil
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
	d.mu.Lock()
	if p := d.publishing[id]; p != nil && p.prior == e {
		p.corrupt = true
		d.mu.Unlock()
		sl.Unlock()
		return
	}
	d.mu.Unlock()
	_ = d.remove(id, e)
	sl.Unlock()
}

func (d *disk) publish(b block, data []byte) error {
	return d.publishByID(context.Background(), b.id(), b, data)
}

func (d *disk) canPublish() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return !d.unhealthy.Load() && !d.probing && !time.Now().Before(d.retryAfter)
}

func (d *disk) publishByID(ctx context.Context, id string, b block, data []byte) (result error) {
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

	sl := &d.shardLocks[shardIndex(id)]
	sl.Lock()
	d.mu.Lock()
	if d.publishing[id] != nil || d.probing || time.Now().Before(d.retryAfter) {
		d.mu.Unlock()
		sl.Unlock()
		return cg.Busy
	}
	retryAfter := d.retryAfter
	probe := !retryAfter.IsZero()
	d.probing = probe
	p := &publication{prior: d.entries[id]}
	d.publishing[id] = p
	d.mu.Unlock()
	sl.Unlock()
	committed := false
	defer func() {
		if committed {
			return
		}
		sl.Lock()
		defer sl.Unlock()
		d.mu.Lock()
		if probe {
			d.probing = false
		}
		if errors.Is(result, syscall.ENOSPC) {
			d.retryAfter = time.Now().Add(time.Second)
		}
		d.reserved -= p.reserved
		delete(d.publishing, id)
		d.mu.Unlock()
		if p.corrupt {
			_ = d.remove(id, p.prior)
		}
	}()
	growth := size
	if p.prior != nil {
		growth = max(0, size-p.prior.Value.(entry).size)
	}
	if err := d.reserve(ctx, p, growth); err != nil {
		return err
	}
	// Compute once, including when an ENOSPC retry needs a new temp file.
	var hdr [headerLen]byte
	copy(hdr[:], magic)
	copy(hdr[len(magic):], id)
	sums := computeChecksums(data)

	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := d.stage(id, hdr[:], data, sums, func(tmp, target string) error {
			sl.Lock()
			defer sl.Unlock()
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := d.renameFile(tmp, target); err != nil {
				return err
			}
			d.mu.Lock()
			if p.prior != nil {
				d.lru.Remove(p.prior)
				d.used -= p.prior.Value.(entry).size
			}
			d.entries[id] = d.lru.PushBack(entry{id, size})
			d.used += size
			if probe {
				d.probing = false
				// A concurrent older publication may have started a new cooldown.
				if d.retryAfter == retryAfter {
					d.retryAfter = time.Time{}
				}
			}
			d.reserved -= p.reserved
			delete(d.publishing, id)
			d.mu.Unlock()
			committed = true
			return nil
		})
		if err == nil {
			return nil
		}
		d.markIfIOErr(err)
		if attempt != 0 || !errors.Is(err, syscall.ENOSPC) {
			return err
		}
		// The filesystem can run out of blocks before our logical byte limit.
		// Never evict more than one pass over the current LRU for a single retry.
		d.mu.Lock()
		budget := d.lru.Len()
		d.mu.Unlock()
		var freed int64
		for i := 0; i < budget && freed < size; i++ {
			if ctx.Err() != nil {
				return err
			}
			n, e := d.evictOne()
			if e == cg.Busy {
				break
			}
			if e != nil {
				return e
			}
			freed += n
		}
		if freed == 0 {
			return err
		}
	}
}

func (d *disk) stage(id string, hdr, data, sums []byte, commit func(string, string) error) error {
	target := d.dataPath(id)
	if err := os.MkdirAll(filepath.Dir(target), 0700); err != nil {
		return err
	}
	tmp, err := d.createTemp(d.tmpDir, ".fill-")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	for _, part := range [][]byte{hdr, data, sums} {
		var n int
		n, err = tmp.Write(part)
		if err != nil {
			break
		}
		if n != len(part) {
			err = io.ErrShortWrite
			break
		}
	}
	closeErr := tmp.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	return commit(tmp.Name(), target)
}

func (d *disk) close() error {
	if d == nil || d.lock == nil {
		return nil
	}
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
	return openDisksUsing(roots, totalLimit, mode, prepareDisk)
}
func openDisksUsing(roots []string, totalLimit int64, mode Mode, prepare func(string, int64, Mode) (*disk, error)) (*multiDisk, error) {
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
	m := &multiDisk{perDisk: perDisk, disks: make([]*disk, len(roots))}
	// Keep the original stripe positions and capacity denominator.
	var lastErr error
	isolate := func(i int, err error) bool {
		if !errors.Is(err, syscall.EIO) && !errors.Is(err, syscall.EROFS) && !errors.Is(err, syscall.ENOSPC) {
			return false
		}
		lastErr = err
		if m.disks[i] != nil {
			_ = m.disks[i].close()
		}
		d := &disk{limit: perDisk}
		d.unhealthy.Store(true)
		m.disks[i] = d
		return true
	}
	for i, r := range roots {
		d, err := prepare(r, perDisk, mode)
		if err != nil {
			if isolate(i, err) {
				continue
			}
			_ = m.close()
			return nil, err
		}
		m.disks[i] = d
	}
	healthy := 0
	for i, d := range m.disks {
		if d.unhealthy.Load() {
			continue
		}
		if err := d.recover(); err != nil {
			if isolate(i, err) {
				continue
			}
			_ = m.close()
			return nil, err
		}
		healthy++
	}
	if healthy == 0 {
		return nil, lastErr
	}
	return m, nil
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
	return m.publishContext(context.Background(), b, data)
}

func (m *multiDisk) publishContext(ctx context.Context, b block, data []byte) error {
	id := b.id()
	return m.pickByID(id).publishByID(ctx, id, b, data)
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
