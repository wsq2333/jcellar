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
	"slices"
	"time"

	kvErr "github.com/tikv/client-go/v2/error"
	"github.com/tikv/client-go/v2/oracle"
	"github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/txnkv"
	"github.com/tikv/client-go/v2/txnkv/transaction"
	"github.com/tikv/client-go/v2/txnkv/txnsnapshot"
)

type txnkvShardedAdapter struct {
	client *txnkv.Client
}

func (a txnkvShardedAdapter) Begin() (ShardedTxn, error) {
	tx, err := a.client.Begin()
	if err != nil {
		return nil, err
	}
	return &txnkvShardedTxn{tx: tx, client: a.client}, nil
}

func (txnkvShardedAdapter) IsNotFound(err error) bool      { return kvErr.IsErrNotFound(err) }
func (txnkvShardedAdapter) IsWriteConflict(err error) bool { return kvErr.IsErrWriteConflict(err) }

type txnkvShardedTxn struct {
	tx     *transaction.KVTxn
	client *txnkv.Client
}

func (t *txnkvShardedTxn) StartTS() uint64 { return t.tx.StartTS() }
func (t *txnkvShardedTxn) Now() time.Time {
	return time.UnixMilli(oracle.ExtractPhysical(t.tx.StartTS())).UTC()
}

func (t *txnkvShardedTxn) Prefetch(ctx context.Context, keys ...[]byte) error {
	// BatchGet fills client-go's per-transaction cache, including negative entries.
	_, err := t.tx.BatchGet(ctx, keys)
	return err
}

func (t *txnkvShardedTxn) Get(ctx context.Context, key []byte) ([]byte, error) {
	v, err := t.tx.Get(ctx, key)
	if err != nil {
		return nil, err
	}
	return v.Value, nil
}

func (t *txnkvShardedTxn) Set(key, value []byte) error { return t.tx.Set(key, value) }
func (t *txnkvShardedTxn) Delete(key []byte) error     { return t.tx.Delete(key) }
func (t *txnkvShardedTxn) Commit(ctx context.Context) error {
	return t.tx.Commit(ctx)
}
func (t *txnkvShardedTxn) Rollback() error { return t.tx.Rollback() }

// Iter creates a background backoffer with a fixed RPC timeout. Use a
// snapshot at exactly this txn's StartTS and a scan-local transport so
// cancellation does not change the caller's shared client.
type scanStore struct {
	*tikv.KVStore
	ctx context.Context
}

func (s scanStore) GetTiKVClient() tikv.Client { return scanClient{s.KVStore.GetTiKVClient(), s.ctx} }

type scanClient struct {
	tikv.Client
	scan context.Context
}

func (c scanClient) SendRequest(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
	if c.scan.Err() != nil {
		return nil, context.Canceled
	}
	timeout = min(timeout, time.Second)
	if deadline, ok := c.scan.Deadline(); ok {
		timeout = min(timeout, time.Until(deadline))
	}
	if timeout <= 0 {
		return nil, context.Canceled
	}
	rpcCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	stop := context.AfterFunc(c.scan, cancel)
	defer stop()
	return c.Client.SendRequest(rpcCtx, addr, req, timeout)
}

func (t *txnkvShardedTxn) Walk(ctx context.Context, start, end []byte, visit func([]byte, []byte) bool) error {
	return t.walk(ctx, start, end, false, visit)
}

// FirstKey closes the iterator before the caller reads the value. client-go
// resets a batch size of one to its default, so explicitly disable values.
func (t *txnkvShardedTxn) FirstKey(ctx context.Context, start, end []byte) ([]byte, error) {
	var key []byte
	err := t.walk(ctx, start, end, true, func(k, _ []byte) bool {
		key = slices.Clone(k)
		return false
	})
	return key, err
}

func (t *txnkvShardedTxn) walk(ctx context.Context, start, end []byte, keysOnly bool, visit func([]byte, []byte) bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	snap := txnsnapshot.NewTiKVSnapshot(scanStore{t.client.KVStore, ctx}, t.StartTS(), 0)
	snap.SetScanBatchSize(16)
	snap.SetKeyOnly(keysOnly)
	snap.SetKVReadTimeout(time.Second)
	it, err := snap.Iter(start, end)
	if err != nil {
		return err
	}
	defer it.Close()
	for it.Valid() {
		if err = ctx.Err(); err != nil {
			return err
		}
		if !visit(it.Key(), it.Value()) {
			break
		}
		if err = ctx.Err(); err != nil {
			return err
		}
		if err = it.Next(); err != nil {
			return err
		}
	}
	return ctx.Err()
}

// NewTiKVShardedStore constructs a prefix-sharded MDS store on top of TiKV.
func NewTiKVShardedStore(client *txnkv.Client, cfg Config) (*TiKVShardedStore, error) {
	if client == nil {
		return nil, errUninitializedClient
	}
	return NewShardedStore(txnkvShardedAdapter{client: client}, cfg)
}

var errUninitializedClient = ErrUninitialized
