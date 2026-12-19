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

	"github.com/wsq2333/jcellar/pkg/cachegroup/mds"
	"github.com/tikv/client-go/v2/txnkv"
)

func init() {
	serveTiKV = func(ctx context.Context, c Config, k credentials, cfg mds.Config) error {
		db, err := txnkv.NewClient(c.PDEndpoints)
		if err != nil {
			return err
		}
		defer db.Close()
		store, err := mds.NewTiKVStore(db, cfg)
		if err != nil {
			return err
		}
		if c.HA != nil {
			return c.serveReplica(ctx, k, store)
		}
		leader, err := store.Initialize(ctx)
		if errors.Is(err, mds.ErrFenced) {
			leader, err = store.Recover(ctx)
		}
		if err != nil {
			return err
		}
		return c.serveSingle(ctx, k, leader)
	}
}
