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

package mds

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"strconv"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
)

// Service holds a writer fence for one group. All authoritative state is in Redis.
type Service struct {
	*RedisStore
	term  uint64
	since time.Time
}

func (s *Service) RenewLeadership(ctx context.Context) error {
	for {
		l, err := s.leader(ctx)
		if err != nil {
			return err
		}
		if l.Term != s.term || l.InstanceID != s.instance {
			return ErrFenced
		}
		if l.RenewSeq == math.MaxUint64 {
			return cg.Invalid
		}
		_, err = s.run(ctx, "", "tick", s.instance, s.term, l.RenewSeq, l.RenewSeq+1)
		if !errors.Is(err, errRetry) {
			return err
		}
	}
}

func (s *Service) member(ctx context.Context, id string) (cg.MemberRecord, string, error) {
	raw, err := s.client.HGet(ctx, s.prefix+":members", id).Result()
	if errors.Is(err, redis.Nil) {
		return cg.MemberRecord{}, "", nil
	}
	if err != nil {
		return cg.MemberRecord{}, "", err
	}
	m, err := decodeMember(raw, id)
	return m, raw, err
}

func (s *Service) Renew(ctx context.Context, id string, generation, seq uint64) error {
	if id == "" || generation == 0 || seq == 0 {
		return cg.Invalid
	}
	for {
		m, raw, err := s.member(ctx, id)
		if err != nil {
			return err
		}
		if generation != m.Generation || m.State == cg.Removed || seq < m.RenewSeq {
			return ErrConflict
		}
		payload := ""
		if seq > m.RenewSeq {
			m.RenewSeq = seq
			payload = memberPayload(m)
		}
		_, err = s.run(ctx, "", "renew", s.instance, s.term, id, raw, payload)
		if !errors.Is(err, errRetry) {
			return err
		}
	}
}

// Apply accepts an identity established by the caller's trusted transport.
func (s *Service) Apply(ctx context.Context, caller string, m Mutation) (MutationReceipt, error) {
	if m.Operation == expire {
		return MutationReceipt{}, cg.Invalid
	}
	return s.apply(ctx, caller, m, 0)
}

func (s *Service) apply(ctx context.Context, caller string, m Mutation, observed uint64) (MutationReceipt, error) {
	if caller == "" || m.RequestID == "" || m.NodeID == "" || m.Generation == 0 || m.Deadline.IsZero() ||
		!utf8.ValidString(caller) || !utf8.ValidString(m.NodeID) || !utf8.ValidString(m.Address) || !utf8.ValidString(m.RequestID) {
		return MutationReceipt{}, cg.Invalid
	}
	m.Deadline = m.Deadline.UTC().Truncate(time.Millisecond)
	sum, legacy, err := receiptDigests(caller, m, &observed)
	if err != nil {
		return MutationReceipt{}, err
	}
	digest := hex.EncodeToString(sum[:])
	var oldDigest string
	if legacy != nil {
		oldDigest = hex.EncodeToString(legacy[:])
	}
	for {
		result, err := s.commitMutation(ctx, caller, m, digest, oldDigest, observed)
		if !errors.Is(err, errRetry) {
			return result, err
		}
	}
}

func (s *Service) commitMutation(ctx context.Context, caller string, m Mutation, digest, oldDigest string, observed uint64) (MutationReceipt, error) {
	var result MutationReceipt
	raw, err := s.client.Get(ctx, s.prefix+":snapshot").Result()
	if errors.Is(err, redis.Nil) {
		return result, ErrCorrupt
	}
	if err != nil {
		return result, err
	}
	snap, err := s.decodeSnapshot(raw)
	if err != nil {
		return result, err
	}
	old, memberRaw, err := s.member(ctx, m.NodeID)
	if err != nil {
		return result, err
	}
	next, decision := transition(old, m, observed)
	if m.ExpectedRevision != 0 && m.ExpectedRevision != snap.Revision {
		decision = ErrConflict
	}
	updated := snap
	if decision == nil {
		updated, decision = project(snap, old, next)
	}
	var payload, stamp, newSnapshot string
	var earliest int64
	if decision == nil {
		if next != old {
			payload = memberPayload(next)
			if !next.LastRenewal.IsZero() {
				stamp = strconv.FormatInt(next.LastRenewal.UnixMilli(), 10)
			}
		}
		if updated.Revision != snap.Revision {
			data, _ := json.Marshal(updated)
			newSnapshot = string(data)
		}
		if m.Operation == expire {
			earliest = s.expiresAt(old).UnixMilli()
		}
	}
	code := "ok"
	if errors.Is(decision, ErrConflict) {
		code = "conflict"
	} else if decision != nil {
		code = "invalid"
	}
	encoded, _ := json.Marshal(MutationReceipt{Caller: caller, Operation: m.Operation, Revision: updated.Revision, State: next.State})
	// Even a local rejection goes through the fence and receipt lookup: a
	// previous success may have made this request's preconditions stale.
	reply, err := s.run(ctx, m.RequestID, "mutate", s.instance, s.term, m.Deadline.UnixMilli(), s.cfg.RetryWindow.Milliseconds(),
		digest, m.NodeID, memberRaw, raw, code, payload, stamp, newSnapshot, encoded, earliest, oldDigest)
	if err != nil {
		return result, err
	}
	if json.Unmarshal([]byte(reply[0]), &result) != nil || result.Revision == 0 || result.Caller != caller || result.Operation != m.Operation {
		return MutationReceipt{}, ErrCorrupt
	}
	return result, nil
}

func (s *Service) expiresAt(m cg.MemberRecord) time.Time {
	start := m.LastRenewal
	if start.Before(s.since) {
		start = s.since
	}
	return start.Add(s.cfg.Lease)
}

// Expire scans one group's records. The commit rechecks the observed
// generation and renewal sequence as well as Redis time, even after a retry.
func (s *Service) Expire(ctx context.Context) (int, error) {
	now, err := s.client.Time(ctx).Result()
	if err != nil {
		return 0, err
	}
	count := 0
	var cursor uint64
	for {
		entries, next, err := s.client.HScan(ctx, s.prefix+":members", cursor, "", 128).Result()
		if err != nil {
			return count, err
		}
		for i := 0; i < len(entries); i += 2 {
			id := entries[i]
			if id == "" {
				continue
			}
			m, err := decodeMember(entries[i+1], id)
			if err != nil {
				return count, err
			}
			if m.State == cg.Removed || now.Before(s.expiresAt(m)) {
				continue
			}
			request := Mutation{RequestID: uuid.NewString(), NodeID: id, Generation: m.Generation, Operation: expire, Deadline: now.Add(s.cfg.RetryWindow)}
			_, err = s.apply(ctx, s.instance, request, m.RenewSeq)
			if errors.Is(err, ErrConflict) {
				continue
			}
			if err != nil {
				return count, err
			}
			count++
		}
		cursor = next
		if cursor == 0 {
			return count, nil
		}
	}
}

// Run maintains leadership and reaps expired members until cancellation or
// a Redis/fencing error. The owner must stop serving writes if Run returns.
func (s *Service) Run(ctx context.Context, interval time.Duration) error {
	if interval <= 0 || interval >= s.cfg.TakeoverWindow || interval >= s.cfg.Lease {
		return cg.Invalid
	}
	tick := time.NewTicker(interval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
			if err := s.RenewLeadership(ctx); err != nil {
				return err
			}
			if _, err := s.Expire(ctx); err != nil {
				return err
			}
		}
	}
}
