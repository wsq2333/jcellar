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
	_ "embed"
	"encoding/base64"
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

//go:embed commit.lua
var luaSource string
var commitScript = redis.NewScript(luaSource)
var errRetry = errors.New("mds: concurrent update")

type Config struct {
	RenewInterval, ElectionTimeout     time.Duration // Normalized runtime settings for TiKV format binding.
	GroupID                            string
	Lease, TakeoverWindow, RetryWindow time.Duration
	RingSpec                           string // optional; "" defaults to cg.RingSpecV1
}

// RedisStore is scoped to one group and one MDS process lifetime. The caller
// owns the client and supplies an isolated, non-evicting Redis primary.
type RedisStore struct {
	client           *redis.Client
	cfg              Config
	instance, prefix string
}

func NewRedisStore(client *redis.Client, cfg Config) (*RedisStore, error) {
	if cfg.RingSpec != "" && cfg.RingSpec != cg.RingSpecV1 {
		return nil, cg.Unsupported
	}
	if client == nil || cfg.GroupID == "" || !utf8.ValidString(cfg.GroupID) {
		return nil, cg.Invalid
	}
	for _, d := range []time.Duration{cfg.Lease, cfg.TakeoverWindow, cfg.RetryWindow} {
		if d < time.Millisecond || d%time.Millisecond != 0 {
			return nil, cg.Invalid
		}
	}
	prefix := "jfs:cachegroup:v1:{" + base64.RawURLEncoding.EncodeToString([]byte(cfg.GroupID)) + "}"
	return &RedisStore{client, cfg, uuid.NewString(), prefix}, nil
}

func (s *RedisStore) run(ctx context.Context, requestID string, args ...any) ([]string, error) {
	keys := []string{s.prefix + ":leader", s.prefix + ":members", s.prefix + ":snapshot"}
	if requestID != "" {
		keys = append(keys, s.prefix+":req:"+requestID)
	}
	reply, err := commitScript.Run(ctx, s.client, keys, args...).StringSlice()
	if err != nil {
		return nil, err
	}
	switch reply[0] {
	case "ok":
		return reply[1:], nil
	case "retry":
		return nil, errRetry
	case "conflict":
		return nil, ErrConflict
	case "expired":
		return nil, ErrExpired
	case "fenced":
		return nil, ErrFenced
	case "invalid":
		return nil, cg.Invalid
	case "absent":
		return nil, ErrUninitialized
	default:
		return nil, ErrCorrupt
	}
}

func (s *RedisStore) decodeSnapshot(raw string) (cg.TopologySnapshot, error) {
	var snapshot cg.TopologySnapshot
	if err := json.Unmarshal([]byte(raw), &snapshot); err != nil {
		return snapshot, ErrCorrupt
	}
	view, status := (cg.SnapshotView{}).Update(snapshot, s.cfg.GroupID, cg.RingSpecV1)
	if status != cg.OK {
		return snapshot, status
	}
	return view.Snapshot(), nil
}

func (s *RedisStore) Snapshot(ctx context.Context) (cg.TopologySnapshot, error) {
	raw, err := s.client.Get(ctx, s.prefix+":snapshot").Result()
	if errors.Is(err, redis.Nil) {
		err = ErrUninitialized
	}
	if err != nil {
		return cg.TopologySnapshot{}, err
	}
	return s.decodeSnapshot(raw)
}

// Member reads the node and revision in one Redis transaction.
func (s *RedisStore) Member(ctx context.Context, id string) (cg.MemberRecord, uint64, error) {
	tx := s.client.TxPipeline()
	raw := tx.HGet(ctx, s.prefix+":members", id)
	snap := tx.Get(ctx, s.prefix+":snapshot")
	if _, err := tx.Exec(ctx); err != nil {
		if errors.Is(err, redis.Nil) {
			err = ErrConflict
		}
		return cg.MemberRecord{}, 0, err
	}
	ss, err := s.decodeSnapshot(snap.Val())
	if err != nil {
		return cg.MemberRecord{}, 0, err
	}
	m, err := decodeMember(raw.Val(), id)
	return m, ss.Revision, err
}

// validateGroup checks both sides of the persisted Ready projection in a
// consistent Redis read before attaching a writer to an existing group.
func (s *RedisStore) validateGroup(ctx context.Context) error {
	tx := s.client.TxPipeline()
	snap := tx.Get(ctx, s.prefix+":snapshot")
	records := tx.HGetAll(ctx, s.prefix+":members")
	if _, err := tx.Exec(ctx); err != nil {
		if errors.Is(err, redis.Nil) {
			return ErrCorrupt
		}
		return err
	}
	ss, err := s.decodeSnapshot(snap.Val())
	if err != nil {
		return err
	}
	ready := make(map[string]cg.RoutingMember, len(ss.Members))
	for _, m := range ss.Members {
		ready[m.NodeID] = m
	}
	if records.Val()[""] != "1" {
		return ErrCorrupt
	}
	for id, raw := range records.Val() {
		if id == "" {
			continue
		}
		m, err := decodeMember(raw, id)
		if err != nil {
			return err
		}
		if m.State == cg.Ready {
			if ready[id] != m.RoutingMember {
				return ErrCorrupt
			}
			delete(ready, id)
		}
	}
	if len(ready) != 0 {
		return ErrCorrupt
	}
	view, _ := (cg.SnapshotView{}).Update(ss, s.cfg.GroupID, cg.RingSpecV1)
	if _, status := cg.BuildRing(view); status != cg.OK {
		return status
	}
	return nil
}

type LeaderRecord struct {
	InstanceID     string
	Term, RenewSeq uint64
	Since          time.Time
	Frozen         bool `json:",omitempty"`
}

func (s *RedisStore) leader(ctx context.Context) (LeaderRecord, error) {
	out, err := s.run(ctx, "", "observe", s.instance, 0)
	if err != nil {
		return LeaderRecord{}, err
	}
	term, e1 := strconv.ParseUint(out[1], 10, 64)
	seq, e2 := strconv.ParseUint(out[2], 10, 64)
	since, e3 := strconv.ParseInt(out[3], 10, 64)
	if e1 != nil || e2 != nil || e3 != nil || term == 0 || seq == 0 || since <= 0 || out[0] == "" {
		return LeaderRecord{}, ErrCorrupt
	}
	return LeaderRecord{InstanceID: out[0], Term: term, RenewSeq: seq, Since: time.UnixMilli(since).UTC()}, nil
}

func (s *RedisStore) attach(ctx context.Context) (*Service, error) {
	if err := s.validateGroup(ctx); err != nil {
		return nil, err
	}
	l, err := s.leader(ctx)
	if err != nil {
		return nil, err
	}
	if l.InstanceID != s.instance {
		return nil, ErrFenced
	}
	return &Service{s, l.Term, l.Since}, nil
}

func (s *RedisStore) Initialize(ctx context.Context) (*Service, error) {
	snapshot := cg.TopologySnapshot{Major: cg.ProtocolMajor, GroupID: s.cfg.GroupID, Revision: 1, RingSpec: cg.RingSpecV1, Members: []cg.RoutingMember{}}
	raw, _ := json.Marshal(snapshot)
	if _, err := s.run(ctx, "", "init", s.instance, 0, raw); err != nil {
		return nil, err
	}
	return s.attach(ctx)
}

// Recover waits a full observation window on a monotonic process clock;
// the final CAS includes the observed writer, term and renewal sequence.
func (s *RedisStore) Recover(ctx context.Context) (*Service, error) {
	for {
		l, err := s.leader(ctx)
		if err != nil {
			return nil, err
		}
		if l.InstanceID == s.instance {
			return s.attach(ctx)
		}
		if l.Term == math.MaxUint64 {
			return nil, cg.Invalid
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(s.cfg.TakeoverWindow):
		}
		if err := s.validateGroup(ctx); err != nil {
			return nil, err
		}
		_, err = s.run(ctx, "", "takeover", s.instance, l.Term, l.InstanceID, l.RenewSeq, l.Term+1)
		if errors.Is(err, errRetry) {
			continue
		}
		if err != nil {
			return nil, err
		}
		return s.attach(ctx)
	}
}
