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
	"fmt"
	"testing"
	"time"
)

// Also runs unchanged at the pre-fix baseline. Use the integration load
// tests separately to measure real TiKV latency, conflicts and backlog.
func BenchmarkTiKVRecoveryPaths(b *testing.B) {
	b.Run("Renew", func(b *testing.B) {
		l, _ := newGroup(b, newMemShardedKV())
		ctx := b.Context()
		if _, err := l.Apply(ctx, "node", request("node", Register)); err != nil {
			b.Fatal(err)
		}
		var seq uint64
		b.ReportAllocs()
		for b.Loop() {
			seq++
			if err := l.Renew(ctx, "node", 1, seq); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("ReceiptPage", func(b *testing.B) {
		kv := newMemShardedKV()
		l, _ := newGroup(b, kv)
		ctx := b.Context()
		// A complete page of live receipts keeps the workload steady.
		const entries = 128
		raw := sweepFixture(kv.nowFn().Add(time.Hour))
		for i := range entries {
			kv.data[string(l.receiptKey(fmt.Sprint(i)))] = raw
		}
		b.SetBytes(int64(len(raw) * entries))
		b.ReportAllocs()
		for b.Loop() {
			page, err := l.sweepReceipts(ctx)
			if err != nil || page.scanned != entries || !page.wrapped {
				b.Fatal(page, err)
			}
		}
	})
}
