//go:build !notikv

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
	"context"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/tikv/client-go/v2/txnkv"
	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
)

// Kept standalone so the same fixture can also run at the pre-fence baseline.
func isolatedTiKV(t testing.TB) txnkvShardedAdapter {
	t.Helper()
	pd := os.Getenv("JUICEFS_T09_PD")
	if pd == "" {
		t.Skip("requires JUICEFS_T09_PD pointing to disposable PD endpoints")
	}
	db, err := txnkv.NewClient(strings.Split(pd, ","))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return txnkvShardedAdapter{db}
}

type measuredKV struct {
	ShardedKV
	txns, bytes, conflicts atomic.Uint64
}
type measuredTxn struct {
	ShardedTxn
	k *measuredKV
}

func (k *measuredKV) Begin() (ShardedTxn, error) {
	tx, err := k.ShardedKV.Begin()
	if err != nil {
		return nil, err
	}
	k.txns.Add(1)
	return measuredTxn{tx, k}, nil
}
func (t measuredTxn) Set(k, v []byte) error {
	t.k.bytes.Add(uint64(len(k) + len(v)))
	return t.ShardedTxn.Set(k, v)
}
func (t measuredTxn) Commit(ctx context.Context) error {
	err := t.ShardedTxn.Commit(ctx)
	if t.k.IsWriteConflict(err) {
		t.k.conflicts.Add(1)
	}
	return err
}

func TestTiKVShardedRenewLoad(t *testing.T) {
	kv := &measuredKV{ShardedKV: isolatedTiKV(t)}
	cfg := shardedCfg(cg.RingSpecV2)
	cfg.GroupID = uuid.NewString()
	cfg.TakeoverWindow = 6 * time.Second
	a, err := NewShardedStore(kv, cfg)
	if err != nil {
		t.Fatal(err)
	}
	b, err := NewShardedStore(kv, cfg)
	if err != nil {
		t.Fatal(err)
	}
	l, err := a.Initialize(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	const nodes = 100
	ids := make([]string, nodes)
	for i := range nodes {
		ids[i] = fmt.Sprintf("node-%03d", i)
		if _, err := l.Apply(ctx, ids[i], request(ids[i], Register)); err != nil {
			t.Fatal(err)
		}
	}
	kv.txns.Store(0)
	kv.bytes.Store(0)
	kv.conflicts.Store(0)
	var samples []time.Duration
	for seq := uint64(1); seq <= 10; seq++ {
		var wg sync.WaitGroup
		var times [nodes]time.Duration
		start := make(chan struct{})
		for i, id := range ids {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				begin := time.Now()
				if err := l.Renew(ctx, id, 1, seq); err != nil {
					t.Error(err)
				}
				times[i] = time.Since(begin)
			}()
		}
		close(start)
		wg.Wait()
		samples = append(samples, times[:]...)
	}
	slices.Sort(samples)
	t.Logf("100-node renew P99=%s txns=%d write_bytes=%d conflicts=%d", samples[len(samples)*99/100-1], kv.txns.Load(), kv.bytes.Load(), kv.conflicts.Load())
	if kv.conflicts.Load() != 0 {
		t.Fatal("unexpected fence conflicts")
	}
	takeover, stop := context.WithTimeout(ctx, 11*time.Second)
	defer stop()
	start := time.Now()
	if _, err := b.Recover(takeover); err != nil {
		t.Fatal(err)
	}
	t.Logf("takeover=%s observation=%s", time.Since(start), b.cfg.TakeoverWindow)
}
