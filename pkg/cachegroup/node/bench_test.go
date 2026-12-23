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
	"fmt"
	"testing"
	"time"

	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
	"github.com/wsq2333/jcellar/pkg/cachegroup/auth"
)

type allowAllPolicy struct{}

func (allowAllPolicy) Authorize(auth.Peer, cg.Request) error { return nil }
func (allowAllPolicy) ReadBlockForPeer(context.Context, auth.Peer, cg.Request, *auth.SourceRead) ([]byte, error) {
	return nil, cg.SourceError
}

func makeBenchBlock(size uint32) (block, []byte) {
	b := block{
		group: "bench",
		key: cg.BlockKey{
			VolumeUUID:  [16]byte{1},
			SliceID:     1,
			BlockIndex:  0,
			BlockLength: size,
		},
	}
	data := make([]byte, size)
	for i := range data {
		data[i] = byte(i * 31)
	}
	return b, data
}

func BenchmarkDiskRead(b *testing.B) {
	const blockSize = 4 << 20 // 4 MiB
	d, err := openDisks([]string{b.TempDir()}, 64<<20)
	if err != nil {
		b.Fatal(err)
	}
	defer d.close()

	blk, data := makeBenchBlock(blockSize)
	if err := d.publish(blk, data); err != nil {
		b.Fatal(err)
	}

	for _, reqSize := range []uint32{4 << 10, 64 << 10, 1 << 20, 4 << 20} {
		b.Run(fmt.Sprintf("req=%d", reqSize), func(b *testing.B) {
			r := cg.BlockRange{Offset: 0, Length: reqSize}
			b.SetBytes(int64(reqSize))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				got, st := d.readRange(blk, r)
				if st != cg.Data {
					b.Fatalf("unexpected status: %s", st)
				}
				if len(got) != int(reqSize) {
					b.Fatalf("short reply: %d", len(got))
				}
			}
		})
	}
}

func BenchmarkDiskPublish(b *testing.B) {
	// Real cache fills publish distinct immutable keys and trigger LRU eviction
	// once the disk limit is reached.
	benchmarkDiskPublish(b, false)
}

func BenchmarkDiskPublishOverwrite(b *testing.B) {
	// Atomic rename over an existing file triggers ext4 auto_da_alloc writeback
	// flush on Linux; kept separate from the immutable fill benchmark.
	benchmarkDiskPublish(b, true)
}

func benchmarkDiskPublish(b *testing.B, overwrite bool) {
	const blockSize = 4 << 20 // 4 MiB
	d, err := openDisk(b.TempDir(), 128<<20)
	if err != nil {
		b.Fatal(err)
	}
	defer d.lock.Unlock()

	_, data := makeBenchBlock(blockSize)
	b.SetBytes(blockSize)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		sliceID := uint64(i + 1)
		if overwrite {
			sliceID = uint64(i%8 + 1)
		}
		blk := block{
			group: "bench",
			key: cg.BlockKey{
				VolumeUUID:  [16]byte{1},
				SliceID:     sliceID,
				BlockIndex:  0,
				BlockLength: blockSize,
			},
		}
		if err := d.publish(blk, data); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkNodeHandleCached(b *testing.B) {
	const blockSize = 4 << 20 // 4 MiB
	d, err := openDisks([]string{b.TempDir()}, 64<<20)
	if err != nil {
		b.Fatal(err)
	}
	defer d.close()

	blk, data := makeBenchBlock(blockSize)
	if err := d.publish(blk, data); err != nil {
		b.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n := &Node{
		cfg: Config{
			DiskBytes:         64 << 20,
			WorkBytes:         256 << 20,
			BackgroundBytes:   128 << 20,
			MaxJobs:           16,
			BackgroundJobs:    8,
			BackgroundWorkers: 4,
			MaxWaiters:        128,
			MaxRequests:       128,
			WorkTimeout:       10 * time.Second,
		},
		policy:    allowAllPolicy{},
		disk:      d,
		owned:     d,
		ctx:       ctx,
		cancel:    cancel,
		jobs:      make(map[block]*flight),
		workers:   make(chan struct{}, 4),
		requests:  make(chan struct{}, 128),
		diskReads: make(chan struct{}, 128),
	}

	for _, reqSize := range []uint32{64 << 10, 1 << 20, 4 << 20} {
		b.Run(fmt.Sprintf("req=%d", reqSize), func(b *testing.B) {
			req := cg.Request{
				Major:     cg.ProtocolMajor,
				Operation: cg.ReadCached,
				GroupID:   blk.group,
				Key:       blk.key,
				Range:     cg.BlockRange{Offset: 0, Length: reqSize},
				Deadline:  time.Now().Add(time.Hour),
			}
			b.SetBytes(int64(reqSize))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				rep := n.Handle(ctx, auth.Peer{}, req)
				if rep.Status != cg.Data || len(rep.Bytes) != int(reqSize) {
					b.Fatalf("unexpected reply: %s len=%d", rep.Status, len(rep.Bytes))
				}
			}
		})
	}
}

func BenchmarkNodeHandleCachedL1(b *testing.B) {
	const blockSize = 4 << 20 // 4 MiB
	d, err := openDisks([]string{b.TempDir()}, 64<<20)
	if err != nil {
		b.Fatal(err)
	}
	defer d.close()

	blk, data := makeBenchBlock(blockSize)
	if err := d.publish(blk, data); err != nil {
		b.Fatal(err)
	}
	l1, err := NewDRAMCache(64<<20, 4<<20, "sieve")
	if err != nil {
		b.Fatal(err)
	}
	l1.Put(blk.id(), data)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n := &Node{
		mode: ModeFSCache,
		cfg: Config{
			Mode:              ModeFSCache,
			DiskBytes:         64 << 20,
			DRAMBytes:         64 << 20,
			WorkBytes:         256 << 20,
			BackgroundBytes:   128 << 20,
			MaxJobs:           16,
			BackgroundJobs:    8,
			BackgroundWorkers: 4,
			MaxWaiters:        128,
			MaxRequests:       128,
			WorkTimeout:       10 * time.Second,
		},
		policy:    allowAllPolicy{},
		l1:        l1,
		disk:      d,
		owned:     d,
		ctx:       ctx,
		cancel:    cancel,
		jobs:      make(map[block]*flight),
		workers:   make(chan struct{}, 4),
		requests:  make(chan struct{}, 128),
		diskReads: make(chan struct{}, 128),
	}

	for _, reqSize := range []uint32{64 << 10, 1 << 20, 4 << 20} {
		b.Run(fmt.Sprintf("req=%d", reqSize), func(b *testing.B) {
			req := cg.Request{
				Major:     cg.ProtocolMajor,
				Operation: cg.ReadCached,
				GroupID:   blk.group,
				Key:       blk.key,
				Range:     cg.BlockRange{Offset: 0, Length: reqSize},
				Deadline:  time.Now().Add(time.Hour),
			}
			b.SetBytes(int64(reqSize))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				rep := n.Handle(ctx, auth.Peer{}, req)
				if rep.Status != cg.Data || len(rep.Bytes) != int(reqSize) {
					b.Fatalf("unexpected reply: %s len=%d", rep.Status, len(rep.Bytes))
				}
			}
		})
	}
}
