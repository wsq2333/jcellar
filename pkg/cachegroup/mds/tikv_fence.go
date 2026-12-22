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
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"

	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
)

// The slot numbers are persistent format, independent of local concurrency.
const (
	projectionSlot = 0
	renewSlots     = 128
	sweepSlot      = renewSlots + 1
)

type termFence struct{ Term, StartTS uint64 }

func (s *TiKVShardedStore) fenceKey(slot int) []byte {
	return []byte(fmt.Sprintf("%sfence/%03d", s.prefix, slot))
}

func (s *TiKVShardedStore) resetFences(tx ShardedTxn, term uint64) error {
	for i := projectionSlot; i <= sweepSlot; i++ {
		if err := setJSON(tx, s.fenceKey(i), termFence{term, tx.StartTS()}); err != nil {
			return err
		}
	}
	return nil
}

func (l *TiKVShardedLeader) touchFence(ctx context.Context, tx ShardedTxn, slot int) error {
	key := l.fenceKey(slot)
	raw, err := tx.Get(ctx, key)
	if l.kv.IsNotFound(err) {
		return ErrCorrupt
	}
	if err != nil {
		return err
	}
	var f termFence
	if json.Unmarshal(raw, &f) != nil || f.Term != l.term || f.StartTS == 0 {
		return ErrCorrupt
	}
	return setJSON(tx, key, termFence{l.term, tx.StartTS()})
}

// A snapshot read of Leader alone cannot conflict with a concurrent takeover.
// Every successful business write (even a replay) intersects activation.
func (l *TiKVShardedLeader) writeTxn(ctx context.Context, slot int, dataKey []byte, f func(ShardedTxn, time.Time) error) error {
	return l.runTxn(ctx, true, func(tx ShardedTxn, now time.Time) error {
		if _, err := l.fencedLeader(ctx, tx); err != nil {
			return err
		}
		if err := l.touchFence(ctx, tx, slot); err != nil {
			return err
		}
		return f(tx, now)
	}, formatKey(l.cfg.GroupID), l.leaderKey, l.fenceKey(slot), dataKey)
}

// PrepareElection validates the group before HA opens any listeners. The
// returned attempt uses its own context and never trusts a stale local term.
func (s *TiKVShardedStore) PrepareElection(ctx context.Context, bootstrap bool) (func(context.Context) (*TiKVShardedLeader, error), error) {
	old, err := openGroup(ctx, s.kv, s.cfg, s.instance, s, bootstrap)
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context) (*TiKVShardedLeader, error) {
		if !old.Frozen && old.InstanceID == s.instance {
			current, err := s.View(ctx)
			if err != nil {
				return nil, err
			}
			if current.Leader.Frozen || current.Leader.InstanceID != s.instance || current.Leader.Term != old.Term {
				return nil, ErrFenced
			}
		}
		return s.recoverFrom(ctx, old)
	}, nil
}

func (s *TiKVShardedStore) Recover(ctx context.Context) (*TiKVShardedLeader, error) {
	old, err := openGroup(ctx, s.kv, s.cfg, s.instance, s, false)
	if err != nil {
		return nil, err
	}
	return s.recoverFrom(ctx, old)
}

func (s *TiKVShardedStore) recoverFrom(ctx context.Context, old LeaderRecord) (*TiKVShardedLeader, error) {
	var err error
	for {
		if !old.Frozen && old.InstanceID == s.instance {
			return s.newLeader(old.Term), nil
		}
		if old.Term == math.MaxUint64 {
			return nil, cg.Invalid
		}
		if !old.Frozen {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(s.cfg.TakeoverWindow):
			}
			if err = s.changePhase(ctx, old); errors.Is(err, errRetry) {
				v, e := s.View(ctx)
				if e != nil {
					return nil, e
				}
				old = v.Leader
				continue
			} else if err != nil {
				return nil, err
			}
			old.Frozen = true
		}
		if err = s.changePhase(ctx, old); err != nil {
			return nil, err
		}
		return s.newLeader(old.Term + 1), nil
	}
}

// Active -> Frozen closes admission. Frozen -> Active atomically replaces
// the complete fence set. Never infer either transition from a timeout.
func (s *TiKVShardedStore) changePhase(ctx context.Context, old LeaderRecord) error {
	if old.Term == math.MaxUint64 {
		return cg.Invalid
	}
	var next LeaderRecord
	var submitted bool
	err := s.runTxn(ctx, true, func(tx ShardedTxn, now time.Time) error {
		submitted = false
		cur, e := s.readLeader(ctx, tx)
		if e != nil {
			return e
		}
		if cur != old {
			if old.Frozen {
				return ErrFenced
			}
			return errRetry
		}
		next = old
		next.Frozen = true
		if old.Frozen {
			next = LeaderRecord{InstanceID: s.instance, Term: old.Term + 1, RenewSeq: 1, Since: now}
			if e = s.resetFences(tx, next.Term); e != nil {
				return e
			}
		}
		if e = setJSON(tx, s.leaderKey, next); e != nil {
			return e
		}
		submitted = true
		return nil
	})
	if err == nil || !submitted {
		return err
	}
	// A lost commit reply can only be resolved with a new snapshot.
	v, e := s.View(ctx)
	if e == nil && v.Leader == next {
		return nil
	}
	return cg.Unavailable
}
