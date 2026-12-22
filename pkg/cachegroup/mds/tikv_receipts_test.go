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
	"fmt"
	"testing"
	"time"

	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
)

func sweepFixture(until time.Time) []byte {
	v, _ := json.Marshal(shardedStoredReceipt{Digest: [32]byte{1}, Until: until, Receipt: MutationReceipt{Caller: "node", Operation: Register, Revision: 1, State: cg.Joining}})
	return v
}

func TestTiKVReceiptPages(t *testing.T) {
	kv := newMemShardedKV()
	a, b := newGroup(t, kv)
	now := kv.nowFn()
	ctx := t.Context()
	key := func(i int) string { return string(a.receiptKey(fmt.Sprintf("%04d", i))) }
	for i := range 256 {
		kv.data[key(i)] = sweepFixture(now.Add(time.Hour))
	}
	for i := 256; i < 386; i++ {
		kv.data[key(i)] = sweepFixture(now)
	}
	kv.data[key(386)] = []byte("broken")
	kv.data[key(387)] = bytes.Repeat([]byte("x"), maxSweepBytes+1)
	kv.data[key(388)] = sweepFixture(now)
	p, err := a.sweepReceipts(ctx)
	if err != nil || p.scanned != 256 || p.wrapped || p.deleted != 0 || string(kv.data[string(a.cursorKey())]) != key(255) {
		t.Fatal(p, err)
	}
	next, err := b.Recover(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range []int{64, 64, 3} {
		p, err = next.sweepReceipts(ctx)
		if err != nil || p.deleted != n || p.bytes > maxSweepBytes {
			t.Fatal(p, err)
		}
	}
	if !p.wrapped || p.invalid != 2 || kv.data[key(386)] == nil || kv.data[key(387)] == nil || kv.data[key(388)] != nil || kv.data[key(0)] == nil || kv.data[string(a.cursorKey())] != nil {
		t.Fatal(p)
	}
	if _, err = a.sweepReceipts(ctx); !errors.Is(err, ErrFenced) {
		t.Fatal(err)
	}
	// An individually valid record beyond the byte limit starts the next page.
	for i := range 2 {
		kv.data[key(i)] = append(sweepFixture(now.Add(time.Hour)), bytes.Repeat([]byte(" "), 600<<10)...)
	}
	p, err = next.sweepReceipts(ctx)
	if err != nil || p.scanned != 1 || p.wrapped || string(kv.data[string(a.cursorKey())]) != key(0) {
		t.Fatal(p, err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err = next.sweepReceipts(canceled); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if string(kv.data[string(a.cursorKey())]) != key(0) {
		t.Fatal("canceled page advanced cursor")
	}
}

func TestTiKVReceiptReplacement(t *testing.T) {
	kv := newMemShardedKV()
	a, _ := newGroup(t, kv)
	ctx := t.Context()
	m := request("a", Register)
	kv.data[string(a.receiptKey(m.RequestID))] = sweepFixture(kv.nowFn())
	a.kv = &commitHook{kv, func(ctx context.Context, tx ShardedTxn) error {
		if _, e := a.Apply(ctx, "a", m); e != nil {
			t.Fatal(e)
		}
		return tx.Commit(ctx)
	}}
	p, err := a.sweepReceipts(ctx)
	if err != nil || p.deleted != 0 || kv.data[string(a.receiptKey(m.RequestID))] == nil {
		t.Fatal(p, err)
	}
}

func TestTiKVReceiptFailureDoesNotStopTicks(t *testing.T) {
	kv := newMemShardedKV()
	a, _ := newGroup(t, kv)
	delete(kv.data, string(a.fenceKey(sweepSlot)))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- a.Run(ctx, 5*time.Millisecond) }()
	deadline := time.After(2 * time.Second)
	for {
		select {
		case err := <-done:
			t.Fatal("tick failed", err)
		case <-deadline:
			t.Fatal("no independent progress")
		case <-time.After(10 * time.Millisecond):
			v, err := a.View(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if v.Leader.RenewSeq >= 3 && a.ReceiptGCStats().Failures > 0 {
				cancel()
				select {
				case <-done:
					return
				case <-time.After(time.Second):
					t.Fatal("GC did not stop")
				}
			}
		}
	}
}
