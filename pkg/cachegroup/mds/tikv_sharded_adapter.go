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
	"github.com/tikv/client-go/v2/txnkv"
	"github.com/tikv/client-go/v2/txnkv/transaction"
)

type txnkvShardedAdapter struct {
	client *txnkv.Client
}

func (a txnkvShardedAdapter) Begin() (ShardedTxn, error) {
	tx, err := a.client.Begin()
	if err != nil {
		return nil, err
	}
	return &txnkvShardedTxn{tx: tx}, nil
}

func (txnkvShardedAdapter) IsNotFound(err error) bool      { return kvErr.IsErrNotFound(err) }
func (txnkvShardedAdapter) IsWriteConflict(err error) bool { return kvErr.IsErrWriteConflict(err) }

type txnkvShardedTxn struct {
	tx *transaction.KVTxn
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

func (t *txnkvShardedTxn) ScanPrefix(ctx context.Context, prefix []byte) ([][2][]byte, error) {
	end := prefixEndKey(prefix)
	it, err := t.tx.Iter(prefix, end)
	if err != nil {
		return nil, err
	}
	defer it.Close()
	var out [][2][]byte
	for it.Valid() {
		out = append(out, [2][]byte{slices.Clone(it.Key()), slices.Clone(it.Value())})
		if err = it.Next(); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (t *txnkvShardedTxn) Walk(ctx context.Context, start, end []byte, visit func([]byte, []byte) bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	it, err := t.tx.Iter(start, end)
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
