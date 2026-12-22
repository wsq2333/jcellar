//go:build !notikv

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

package runtime

import (
	"context"
	"errors"

	"github.com/tikv/client-go/v2/txnkv"
	"github.com/wsq2333/jcellar/pkg/cachegroup/mds"
)

func adaptElection[L haLeader](run func(context.Context) (L, error), err error) (electionAttempt, error) {
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context) (haLeader, error) { return run(ctx) }, nil
}

type tikvStoreAdapter struct{ *mds.TiKVStore }

func (a tikvStoreAdapter) prepareElection(ctx context.Context, bootstrap bool) (electionAttempt, error) {
	return adaptElection(a.PrepareElection(ctx, bootstrap))
}

func (a tikvStoreAdapter) Initialize(ctx context.Context) (haLeader, error) {
	return a.TiKVStore.Initialize(ctx)
}
func (a tikvStoreAdapter) Recover(ctx context.Context) (haLeader, error) {
	return a.TiKVStore.Recover(ctx)
}

type tikvShardedStoreAdapter struct{ *mds.TiKVShardedStore }

func (a tikvShardedStoreAdapter) prepareElection(ctx context.Context, bootstrap bool) (electionAttempt, error) {
	return adaptElection(a.PrepareElection(ctx, bootstrap))
}

func (a tikvShardedStoreAdapter) View(ctx context.Context) (mds.CommittedView, error) {
	v, err := a.TiKVShardedStore.View(ctx)
	return mds.CommittedView{Snapshot: v.Snapshot, Leader: v.Leader, Time: v.Time}, err
}
func (a tikvShardedStoreAdapter) Initialize(ctx context.Context) (haLeader, error) {
	return a.TiKVShardedStore.Initialize(ctx)
}
func (a tikvShardedStoreAdapter) Recover(ctx context.Context) (haLeader, error) {
	return a.TiKVShardedStore.Recover(ctx)
}

func init() {
	serveTiKV = func(ctx context.Context, c Config, k credentials, cfg mds.Config) error {
		_, renewInterval, electionTimeout, err := c.mdsTiming()
		if err != nil {
			return err
		}
		db, err := txnkv.NewClient(c.PDEndpoints)
		if err != nil {
			return err
		}
		defer db.Close()
		var store haStore
		if c.TiKVSharded {
			s, err := mds.NewTiKVShardedStore(db, cfg)
			if err != nil {
				return err
			}
			store = tikvShardedStoreAdapter{s}
		} else {
			s, err := mds.NewTiKVStore(db, cfg)
			if err != nil {
				return err
			}
			store = tikvStoreAdapter{s}
		}
		if c.HA != nil {
			return c.serveReplica(ctx, k, store, renewInterval, electionTimeout)
		}
		leader, err := store.Initialize(ctx)
		if errors.Is(err, mds.ErrFenced) {
			leader, err = store.Recover(ctx)
		}
		if err != nil {
			return err
		}
		return c.serveSingle(ctx, k, leader, renewInterval)
	}
}
