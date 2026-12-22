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

package node

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
	"github.com/wsq2333/jcellar/pkg/cachegroup/auth"
)

type get struct {
	ctx   context.Context
	r     cg.Request
	reply chan []byte
}
type source struct {
	calls  chan get
	denied atomic.Bool
}

func (s *source) Authorize(_ auth.Peer, r cg.Request) error {
	if s.denied.Load() {
		return cg.Denied
	}
	layout := cg.VolumeLayout{UUID: [16]byte{1}, BlockSize: 4, MaxSliceSize: 64}
	if st := r.Validate("g", layout, time.Now()); st != cg.OK {
		return st
	}
	return nil
}
func (s *source) ReadBlockForPeer(ctx context.Context, p auth.Peer, r cg.Request, m *auth.SourceRead) ([]byte, error) {
	if err := s.Authorize(p, r); err != nil {
		return nil, err
	}
	c := get{ctx, r, make(chan []byte, 1)}
	m.Gets++
	select {
	case s.calls <- c:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	select {
	case data := <-c.reply:
		m.Bytes = uint64(len(data))
		return data, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
func config(t *testing.T) Config {
	return Config{Directory: t.TempDir(), DiskBytes: 4096, WorkBytes: 16, BackgroundBytes: 8, MaxJobs: 3, BackgroundJobs: 2, BackgroundWorkers: 1, MaxWaiters: 3, MaxRequests: 16, WorkTimeout: 5 * time.Second}
}
func fixture(t *testing.T) (*Node, *source) {
	n, err := Open(config(t), new(auth.Policy))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := n.Close(); err != nil {
			t.Error(err)
		}
	})
	s := &source{calls: make(chan get, 10)}
	n.policy = s
	return n, s
}
func request(op cg.Operation, id uint64) cg.Request {
	r := cg.Request{Major: 1, Operation: op, GroupID: "g", Key: cg.BlockKey{VolumeUUID: [16]byte{1}, SliceID: id, BlockLength: 4}, Deadline: time.Now().Add(time.Minute)}
	if op != cg.SubmitLoad {
		r.Range = cg.BlockRange{Offset: 1, Length: 2}
	}
	return r
}
func handle(n *Node, r cg.Request) cg.Reply { return n.Handle(context.Background(), auth.Peer{}, r) }
func async(n *Node, ctx context.Context, r cg.Request) <-chan cg.Reply {
	c := make(chan cg.Reply, 1)
	go func() { c <- n.Handle(ctx, auth.Peer{}, r) }()
	return c
}
func wait(t *testing.T, ok func() bool) {
	t.Helper()
	until := time.Now().Add(4 * time.Second)
	for !ok() {
		if time.Now().After(until) {
			t.Fatal("condition timed out")
		}
		runtime.Gosched()
	}
}
func receive[T any](t *testing.T, in <-chan T) T {
	t.Helper()
	select {
	case v := <-in:
		return v
	case <-time.After(4 * time.Second):
		t.Fatal("missing event")
		var z T
		return z
	}
}
func empty(n *Node) bool { n.mu.Lock(); defer n.mu.Unlock(); return n.count == 0 && n.used == 0 }
func check(t *testing.T, r cg.Reply, s cg.Status, data string) {
	t.Helper()
	if r.Status != s || string(r.Bytes) != data {
		t.Fatalf("got %s %q want %s %q", r.Status, r.Bytes, s, data)
	}
}

func TestMergedReads(t *testing.T) {
	n, s := fixture(t)
	load := request(cg.SubmitLoad, 9)
	cached := request(cg.ReadCached, 9)
	through := request(cg.ReadThrough, 9)
	check(t, handle(n, cached), cg.Miss, "")
	check(t, handle(n, load), cg.Accepted, "")
	c := receive(t, s.calls)
	check(t, handle(n, load), cg.Accepted, "") // replay after lost acceptance reply
	ctx, cancel := context.WithCancel(context.Background())
	one := async(n, ctx, through)
	through.Range = cg.BlockRange{Offset: 2, Length: 2}
	two := async(n, context.Background(), through)
	wait(t, func() bool { return n.Stats().Merged == 3 })
	cancel()
	check(t, receive(t, one), cg.Canceled, "")
	check(t, handle(n, cached), cg.Miss, "")
	c.reply <- []byte("abcd")
	check(t, receive(t, two), cg.Data, "cd")
	wait(t, func() bool { return empty(n) })
	check(t, handle(n, cached), cg.Data, "bc")
	check(t, handle(n, load), cg.Resident, "")
	st := n.Stats()
	if st.Load.Gets != 1 || st.Load.Bytes != 4 || st.Through.Gets != 0 || st.Published != 1 {
		t.Fatal(st)
	}
}
func TestAdmissionAndQueuedRevocation(t *testing.T) {
	n, s := fixture(t)
	check(t, handle(n, request(cg.SubmitLoad, 1)), cg.Accepted, "")
	first := receive(t, s.calls)
	check(t, handle(n, request(cg.SubmitLoad, 2)), cg.Accepted, "")
	check(t, handle(n, request(cg.SubmitLoad, 3)), cg.Busy, "")
	ctx, cancel := context.WithCancel(context.Background())
	read := async(n, ctx, request(cg.ReadThrough, 3))
	third := receive(t, s.calls)
	if third.r.Key.SliceID != 3 {
		t.Fatal(third.r)
	}
	cancel()
	check(t, receive(t, read), cg.Canceled, "")
	<-third.ctx.Done()
	s.denied.Store(true)
	first.reply <- []byte("abcd")
	wait(t, func() bool { return empty(n) })
	if n.Stats().Load.Gets != 1 {
		t.Fatal("queued job used withdrawn grant")
	}
	s.denied.Store(false)
	check(t, handle(n, request(cg.SubmitLoad, 2)), cg.Accepted, "")
	receive(t, s.calls).reply <- []byte("xy")
	wait(t, func() bool { return empty(n) })
	check(t, handle(n, request(cg.ReadCached, 2)), cg.Miss, "")
	r := async(n, context.Background(), request(cg.ReadThrough, 2))
	receive(t, s.calls).reply <- []byte("good")
	check(t, receive(t, r), cg.Data, "oo")
}

func TestDiskFullDoesNotHoldRead(t *testing.T) {
	n, s := fixture(t)
	entered, release := make(chan struct{}), make(chan struct{})
	n.owned.disks[0].createTemp = func(string, string) (stagingFile, error) { close(entered); <-release; return nil, syscall.ENOSPC }
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	r := async(n, context.Background(), request(cg.ReadThrough, 1))
	receive(t, s.calls).reply <- []byte("abcd")
	receive(t, entered)
	check(t, receive(t, r), cg.Data, "bc")
	check(t, handle(n, request(cg.ReadCached, 1)), cg.Miss, "")
	check(t, handle(n, request(cg.ReadThrough, 1)), cg.Data, "bc")
	close(release)
	wait(t, func() bool { return empty(n) })
	check(t, handle(n, request(cg.SubmitLoad, 1)), cg.Busy, "")
	check(t, handle(n, request(cg.ReadCached, 1)), cg.Miss, "")
	st := n.Stats()
	if st.Through.Gets != 1 || st.PublishFailed != 1 {
		t.Fatal(st)
	}
}
func TestDiskRecoveryAndEviction(t *testing.T) {
	root := t.TempDir()
	limit := blockDiskSize(4)
	d, err := openDisk(root, limit)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = openDisk(root, limit); !errors.Is(err, cg.Busy) {
		t.Fatal(err)
	}
	a := block{"g", request(cg.SubmitLoad, 1).Key}
	b := block{"g", request(cg.SubmitLoad, 2).Key}
	if err = d.publish(a, []byte("abc")); err != cg.Corrupt {
		t.Fatal(err)
	}
	if err = d.publish(a, []byte("abcd")); err != nil {
		t.Fatal(err)
	}
	old := d.entries[a.id()]
	fd, err := os.Open(d.dataPath(a.id()))
	if err != nil {
		t.Fatal(err)
	}
	defer fd.Close()
	if err = d.publish(b, []byte("efgh")); err != nil {
		t.Fatal(err)
	}
	if _, st := d.read(a); st != cg.Miss {
		t.Fatal(st)
	}
	if err = d.publish(a, []byte("abcd")); err != nil {
		t.Fatal(err)
	}
	sl := &d.shardLocks[shardIndex(a.id())]
	sl.Lock()
	err = d.remove(a.id(), old)
	sl.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 4)
	if _, err = fd.ReadAt(buf, int64(headerLen)); err != nil || string(buf) != "abcd" {
		t.Fatal(buf, err)
	}
	aborted := filepath.Join(d.tmpDir, ".fill-aborted")
	if err = os.WriteFile(aborted, []byte("half"), 0600); err != nil {
		t.Fatal(err)
	}
	if err = d.close(); err != nil {
		t.Fatal(err)
	}
	d, err = openDisk(root, limit)
	if err != nil {
		t.Fatal(err)
	}
	defer d.close()
	if _, err = os.Stat(aborted); !os.IsNotExist(err) {
		t.Fatal(err)
	}
	if v, st := d.read(a); st != cg.Data || string(v) != "abcd" {
		t.Fatal(v, st)
	}
	file := d.dataPath(a.id())
	raw, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	// Flip a payload byte (not just the trailer) to confirm CRC32C detection.
	raw[headerLen] ^= 1
	if err = os.WriteFile(file, raw, 0600); err != nil {
		t.Fatal(err)
	}
	if v, st := d.read(a); st != cg.Corrupt || len(v) != 0 {
		t.Fatal(st)
	}
	if _, st := d.read(a); st != cg.Miss {
		t.Fatal(st)
	}
}

type slowLookup struct {
	store
	started chan struct{}
	resume  chan struct{}
}

func (s *slowLookup) read(b block) ([]byte, cg.Status) {
	close(s.started)
	<-s.resume
	return s.store.read(b)
}
func TestLookupCancellationAndShutdown(t *testing.T) {
	n, _ := fixture(t)
	d := &slowLookup{n.disk, make(chan struct{}), make(chan struct{})}
	n.disk = d
	ctx, cancel := context.WithCancel(context.Background())
	r := async(n, ctx, request(cg.ReadCached, 2))
	receive(t, d.started)
	cancel()
	check(t, receive(t, r), cg.Canceled, "")
	if len(n.diskReads) != 1 {
		t.Fatal("abandoned lookup lost its slot")
	}
	n.Drain()
	check(t, handle(n, request(cg.ReadCached, 2)), cg.StaleRoute, "")
	close(d.resume)
	wait(t, func() bool { return len(n.diskReads) == 0 })
}
func TestCloseCancelsFill(t *testing.T) {
	n, s := fixture(t)
	r := async(n, context.Background(), request(cg.ReadThrough, 1))
	c := receive(t, s.calls)
	if err := n.Close(); err != nil {
		t.Fatal(err)
	}
	check(t, receive(t, r), cg.Canceled, "")
	<-c.ctx.Done()
	if !empty(n) {
		t.Fatal("shutdown leaked a flight")
	}
}

func TestRPCReplyLength(t *testing.T) {
	r := request(cg.ReadThrough, 1)
	for _, tc := range []struct {
		declared int64
		body     string
		want     cg.Status
	}{{2, "xy", cg.Data}, {2, "x", cg.Corrupt}, {3, "xyz", cg.Corrupt}, {-1, "x", cg.Corrupt}} {
		res := &http.Response{Header: make(http.Header), StatusCode: http.StatusOK, ContentLength: tc.declared, Body: io.NopCloser(strings.NewReader(tc.body))}
		res.Header.Set(statusHeader, string(cg.Data))
		reply := decodeReply(context.Background(), r, res)
		if reply.Status != tc.want || (reply.Status != cg.Data && len(reply.Bytes) != 0) {
			t.Fatal(reply)
		}
	}
}

type countedDisk struct {
	store
	reads atomic.Uint64
}

func (d *countedDisk) read(b block) ([]byte, cg.Status) { d.reads.Add(1); return d.store.read(b) }
func TestAuthorizationPrecedesDiskAndDelivery(t *testing.T) {
	n, s := fixture(t)
	d := &countedDisk{store: n.disk}
	n.disk = d
	s.denied.Store(true)
	for _, op := range []cg.Operation{cg.ReadCached, cg.SubmitLoad, cg.ReadThrough} {
		check(t, handle(n, request(op, 1)), cg.Denied, "")
	}
	if d.reads.Load() != 0 || !empty(n) || len(s.calls) != 0 {
		t.Fatal("denied request had side effects")
	}
	s.denied.Store(false)
	read := async(n, context.Background(), request(cg.ReadThrough, 5))
	c := receive(t, s.calls)
	s.denied.Store(true)
	c.reply <- []byte("abcd")
	check(t, receive(t, read), cg.Denied, "")
}

func TestAcceptedLoadOutlivesRequest(t *testing.T) {
	n, s := fixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	r := request(cg.SubmitLoad, 8)
	check(t, n.Handle(ctx, auth.Peer{}, r), cg.Accepted, "")
	cancel()
	c := receive(t, s.calls)
	if c.ctx.Err() != nil || !c.r.Deadline.Before(r.Deadline) {
		t.Fatal("load did not get its own bounded lifetime")
	}
	c.reply <- []byte("cold")
	wait(t, func() bool { return empty(n) })
	check(t, handle(n, request(cg.ReadCached, 8)), cg.Data, "ol")
}

func TestRepairIndexedCorruption(t *testing.T) {
	d, err := openDisk(t.TempDir(), 1024)
	if err != nil {
		t.Fatal(err)
	}
	defer d.close()
	b := block{"g", request(cg.SubmitLoad, 1).Key}
	if err = d.publish(b, []byte("abcd")); err != nil {
		t.Fatal(err)
	}
	// The entry is still indexed, as after a temporary failure to unlink it.
	if err = os.WriteFile(d.dataPath(b.id()), []byte("bad"), 0600); err != nil {
		t.Fatal(err)
	}
	if err = d.publish(b, []byte("abcd")); err != nil {
		t.Fatal(err)
	}
	data, st := d.read(b)
	if st != cg.Data || string(data) != "abcd" {
		t.Fatal(st, string(data))
	}
}

func TestRangeReadSubBlockCRC(t *testing.T) {
	const blockLen = 3 * subBlockSize
	d, err := openDisk(t.TempDir(), 16<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer d.close()

	b := block{
		group: "g",
		key:   cg.BlockKey{VolumeUUID: [16]byte{2}, SliceID: 1, BlockIndex: 0, BlockLength: blockLen},
	}
	payload := make([]byte, blockLen)
	for i := range payload {
		payload[i] = byte(i*17 + 3)
	}
	if err = d.publish(b, payload); err != nil {
		t.Fatal(err)
	}

	// Aligned single sub-block read matches exactly.
	got, st := d.readRange(b, cg.BlockRange{Offset: subBlockSize, Length: subBlockSize})
	if st != cg.Data || string(got) != string(payload[subBlockSize:2*subBlockSize]) {
		t.Fatalf("aligned read: status=%s len=%d", st, len(got))
	}
	// Unaligned cross-sub-block read matches exactly.
	off, length := uint32(subBlockSize-13), uint32(256)
	got, st = d.readRange(b, cg.BlockRange{Offset: off, Length: length})
	if st != cg.Data || string(got) != string(payload[off:off+length]) {
		t.Fatalf("unaligned read: status=%s len=%d", st, len(got))
	}

	// Flip a byte inside sub-block 2 (leaving sub-block 0 healthy).
	file := d.dataPath(b.id())
	raw, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	raw[headerLen+2*subBlockSize+5] ^= 0x40
	if err = os.WriteFile(file, raw, 0600); err != nil {
		t.Fatal(err)
	}

	// Reading only sub-block 0 must succeed without touching corrupted sub-block 2.
	got, st = d.readRange(b, cg.BlockRange{Offset: 0, Length: 4096})
	if st != cg.Data || string(got) != string(payload[:4096]) {
		t.Fatalf("healthy sub-block read failed: status=%s len=%d", st, len(got))
	}
	// Reading sub-block 2 must detect corruption and evict the block.
	if got, st = d.readRange(b, cg.BlockRange{Offset: 2 * subBlockSize, Length: 4096}); st != cg.Corrupt || len(got) != 0 {
		t.Fatalf("expected Corrupt for bad sub-block, got status=%s len=%d", st, len(got))
	}
	if _, st = d.readRange(b, cg.BlockRange{Offset: 0, Length: 4096}); st != cg.Miss {
		t.Fatalf("expected Miss after eviction, got %s", st)
	}
}

func TestMultiDiskStripeAndFailover(t *testing.T) {
	roots := []string{t.TempDir(), t.TempDir(), t.TempDir()}
	md, err := openDisks(roots, 30<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer md.close()

	hit := make([]int, len(roots))
	for i := uint64(0); i < 64; i++ {
		b := block{
			group: "g",
			key:   cg.BlockKey{VolumeUUID: [16]byte{3}, SliceID: i + 1, BlockIndex: 0, BlockLength: 4},
		}
		if err = md.publish(b, []byte("data")); err != nil {
			t.Fatal(err)
		}
		for idx, d := range md.disks {
			d.mu.Lock()
			_, ok := d.entries[b.id()]
			d.mu.Unlock()
			if ok {
				hit[idx]++
			}
		}
	}
	for idx, c := range hit {
		if c == 0 {
			t.Fatalf("disk %d received 0 blocks (counts=%v)", idx, hit)
		}
	}

	// Simulate an EIO failure on disk 0: blocks mapped to disk 0 fail over to a healthy disk.
	var target block
	for i := uint64(100); i < 500; i++ {
		b := block{
			group: "g",
			key:   cg.BlockKey{VolumeUUID: [16]byte{3}, SliceID: i, BlockIndex: 0, BlockLength: 4},
		}
		if md.pick(b) == md.disks[0] {
			target = b
			break
		}
	}
	md.disks[0].markIfIOErr(syscall.EIO)
	if md.pick(target) == md.disks[0] {
		t.Fatal("unhealthy disk was still selected")
	}
	if err = md.publish(target, []byte("safe")); err != nil {
		t.Fatalf("publish after EIO failover failed: %v", err)
	}
	if got, st := md.readRange(target, cg.BlockRange{Offset: 0, Length: 4}); st != cg.Data || string(got) != "safe" {
		t.Fatalf("read after EIO failover failed: status=%s data=%q", st, got)
	}
}

func TestMultiDiskSubmitLoadPerDiskLimit(t *testing.T) {
	n, s := fixture(t)
	md, err := openDisks([]string{t.TempDir(), t.TempDir()}, 2*(blockDiskSize(4)-1))
	if err != nil {
		t.Fatal(err)
	}
	// Total capacity exceeds blockDiskSize(4), but each individual disk cannot hold it.
	origOwned := n.owned
	n.disk = md
	n.owned = md
	n.cfg.DiskBytes = 2 * (blockDiskSize(4) - 1)
	defer func() {
		n.owned = origOwned
		_ = md.close()
	}()
	check(t, handle(n, request(cg.SubmitLoad, 1)), cg.Busy, "")
	if len(s.calls) != 0 {
		t.Fatalf("expected zero source calls when block exceeds per-disk limit, got %d", len(s.calls))
	}
}

func TestMakeSpaceIOErrMarksUnhealthy(t *testing.T) {
	limit := blockDiskSize(4)
	d, err := openDisk(t.TempDir(), limit)
	if err != nil {
		t.Fatal(err)
	}
	defer d.close()
	a := block{"g", request(cg.SubmitLoad, 1).Key}
	b := block{"g", request(cg.SubmitLoad, 2).Key}
	if err = d.publish(a, []byte("abcd")); err != nil {
		t.Fatal(err)
	}
	d.removeFile = func(string) error { return syscall.EROFS }
	if err = d.publish(b, []byte("efgh")); !errors.Is(err, syscall.EROFS) {
		t.Fatalf("expected EROFS from makeSpace, got %v", err)
	}
	if !d.unhealthy.Load() {
		t.Fatal("expected disk to be marked unhealthy after EROFS during eviction")
	}
}

func TestPublishRenameFailurePreservesExistingIndex(t *testing.T) {
	d, err := openDisk(t.TempDir(), 4*blockDiskSize(4))
	if err != nil {
		t.Fatal(err)
	}
	defer d.close()
	b := block{"g", request(cg.SubmitLoad, 1).Key}
	id := b.id()
	size := blockDiskSize(4)

	// Simulate a concurrent publication winning the slot right before Rename fails.
	d.renameFile = func(_, _ string) error {
		d.insert(id, size)
		return syscall.EIO
	}
	if err = d.publish(b, []byte("abcd")); !errors.Is(err, syscall.EIO) {
		t.Fatalf("expected EIO from rename, got %v", err)
	}
	d.mu.Lock()
	_, indexed := d.entries[id]
	used := d.used
	d.mu.Unlock()
	if !indexed || used != size {
		t.Fatalf("failed Rename dropped concurrent index entry: indexed=%v used=%d want=%d", indexed, used, size)
	}
	if !d.unhealthy.Load() {
		t.Fatal("expected disk to be marked unhealthy after EIO during rename")
	}
}

func TestEOFBeforeReply(t *testing.T) {
	tr := &http.Transport{DialTLSContext: func(context.Context, string, string) (net.Conn, error) {
		client, server := net.Pipe()
		go func() {
			defer server.Close()
			req, err := http.ReadRequest(bufio.NewReader(server))
			if err == nil {
				_, _ = io.Copy(io.Discard, req.Body)
				req.Body.Close()
			}
		}()
		return client, nil
	}}
	defer tr.CloseIdleConnections()
	for _, op := range []cg.Operation{cg.ReadCached, cg.SubmitLoad} {
		got := send(context.Background(), tr, "node.local:443", cg.Request{Major: 1, Operation: op, Deadline: time.Now().Add(time.Second)})
		if got.Status != cg.Unavailable {
			t.Errorf("%s: %s", op, got.Status)
		}
	}
}

type stalledDisk struct {
	store
	entered chan struct{}
	release chan struct{}
}

func (d *stalledDisk) publishContext(context.Context, block, []byte) error {
	close(d.entered)
	<-d.release
	return syscall.ENOSPC
}
