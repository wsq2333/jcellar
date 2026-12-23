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

package mds

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log"
	"slices"
	"sync/atomic"
	"time"
)

const (
	maxSweepRecords = 256
	maxSweepBytes   = 1 << 20
	maxSweepDeletes = 64
	sweepInterval   = 100 * time.Millisecond
)

type receiptCounters struct {
	bytes, deleted, invalid, failures atomic.Uint64
	round, oldest                     atomic.Int64
}

// ReceiptStats reports committed GC work on this process across terms.
type ReceiptStats struct {
	Bytes, Deleted, Invalid, Failures uint64
	Round, Oldest                     time.Duration
}

func (s *TiKVShardedStore) ReceiptGCStats() ReceiptStats {
	c := &s.gc
	return ReceiptStats{c.bytes.Load(), c.deleted.Load(), c.invalid.Load(), c.failures.Load(), time.Duration(c.round.Load()), time.Duration(c.oldest.Load())}
}

type sweepPage struct {
	scanned, bytes, deleted, invalid int
	wrapped, oversized               bool
	oldest                           time.Duration
}

func (s *TiKVShardedStore) cursorKey() []byte { return []byte(s.prefix + "meta/receipt-cursor") }

func decodeReceipt(raw []byte, r *shardedStoredReceipt) bool {
	if json.Unmarshal(raw, r) != nil || r.Until.IsZero() || r.Digest == ([32]byte{}) || r.Receipt.Caller == "" || r.Receipt.Revision == 0 {
		return false
	}
	switch r.Receipt.Operation {
	case Register, MarkReady, Drain, Remove:
		return validMemberState(r.Receipt.State)
	}
	return false
}

// Use a key-only scan on TiKV. Backends without prefetch can stop their
// ordinary walk at the first record without extending the ShardedTxn API.
func walkReceiptPage(ctx context.Context, tx ShardedTxn, start, end []byte, single bool, visit func([]byte, []byte) bool) error {
	if !single {
		return tx.Walk(ctx, start, end, visit)
	}
	scanner, ok := tx.(interface {
		FirstKey(context.Context, []byte, []byte) ([]byte, error)
	})
	if !ok {
		return tx.Walk(ctx, start, end, visit)
	}
	key, err := scanner.FirstKey(ctx, start, end)
	if err != nil || key == nil {
		return err
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	value, err := tx.Get(ctx, key)
	if err != nil {
		return err
	}
	visit(key, value)
	return nil
}

func (l *TiKVShardedLeader) sweepReceipts(ctx context.Context) (sweepPage, error) {
	return l.sweepReceiptPage(ctx, false)
}

// A cursor is the last processed key, including quarantined records. A new
// key that sorts before the cursor is examined on the next lap.
func (l *TiKVShardedLeader) sweepReceiptPage(ctx context.Context, single bool) (sweepPage, error) {
	var page sweepPage
	err := l.writeTxn(ctx, sweepSlot, l.cursorKey(), func(tx ShardedTxn, now time.Time) error {
		page = sweepPage{wrapped: true}
		cursor := l.cursorKey()
		start := l.receiptPfx
		prev, err := tx.Get(ctx, cursor)
		if err == nil {
			if !bytes.HasPrefix(prev, start) {
				return ErrCorrupt
			}
			start = append(slices.Clone(prev), 0)
		} else if !l.kv.IsNotFound(err) {
			return err
		}
		var last []byte
		var deletes [][]byte
		err = walkReceiptPage(ctx, tx, start, prefixEndKey(l.receiptPfx), single, func(k, v []byte) bool {
			size := len(k) + len(v)
			// Defer a regular record that doesn't fit to the beginning of the
			// next page. A single oversized value must never pin the cursor.
			if size <= maxSweepBytes && size > maxSweepBytes-page.bytes {
				page.wrapped = false
				return false
			}
			if len(k) > maxSweepBytes-page.bytes {
				page.wrapped = false
				return false
			}
			page.scanned++
			last = append(last[:0], k...)
			var r shardedStoredReceipt
			if size > maxSweepBytes {
				page.oversized = true
				page.bytes += len(k)
				page.invalid++
			} else {
				page.bytes += size
				if !decodeReceipt(v, &r) {
					page.invalid++
				} else if !r.Until.After(now) {
					deletes = append(deletes, slices.Clone(k))
					page.deleted++
					page.oldest = max(page.oldest, now.Sub(r.Until))
				}
			}
			if single || page.oversized || page.scanned >= maxSweepRecords || page.bytes >= maxSweepBytes || page.deleted >= maxSweepDeletes {
				page.wrapped = false
				return false
			}
			return true
		})
		if err != nil {
			return err
		}
		if err = ctx.Err(); err != nil {
			return err
		}
		for _, key := range deletes {
			if err = tx.Delete(key); err != nil {
				return err
			}
		}
		if page.wrapped {
			if prev == nil {
				return nil
			}
			return tx.Delete(cursor)
		}
		if last == nil {
			return ErrCorrupt
		}
		return tx.Set(cursor, last)
	})
	if err != nil {
		return sweepPage{}, err
	}
	l.gc.bytes.Add(uint64(page.bytes))
	l.gc.deleted.Add(uint64(page.deleted))
	if page.invalid > 0 {
		l.gc.invalid.Add(uint64(page.invalid))
		log.Printf("cachegroup receipt GC group=%q term=%d skipped %d malformed or oversized records", l.cfg.GroupID, l.term, page.invalid)
	}
	return page, nil
}

func (l *TiKVShardedLeader) runReceiptGC(ctx context.Context) {
	start := time.Now()
	var oldest time.Duration
	var deleted int
	delay := sweepInterval
	single := false
	for ctx.Err() == nil {
		began := time.Now()
		attempt, cancel := context.WithTimeout(ctx, 2*time.Second)
		page, err := l.sweepReceiptPage(attempt, single)
		cancel()
		if ctx.Err() != nil || errors.Is(err, ErrFenced) {
			return
		}
		if err != nil {
			// Never infer cursor progress from an error, including lost ACKs.
			single = true
			l.gc.failures.Add(1)
			delay = min(5*time.Second, delay*2)
		} else {
			single = single && page.oversized
			oldest = max(oldest, page.oldest)
			deleted += page.deleted
			if page.oversized || (page.wrapped && deleted == 0) {
				delay = min(5*time.Second, delay*2)
			} else {
				delay = sweepInterval
			}
			if page.wrapped {
				l.gc.round.Store(int64(time.Since(start)))
				l.gc.oldest.Store(int64(oldest))
				start = time.Now()
				deleted = 0
				oldest = 0
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay - time.Since(began)):
		}
	}
}
