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
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
)

func clientAt(t *testing.T, socket string) *redis.Client {
	t.Helper()
	c := redis.NewClient(&redis.Options{Network: "unix", Addr: socket, MaxRetries: -1})
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// Each test owns an isolated Redis over a private Unix socket. No configured
// Redis URL, shared DB or host credentials are used.
func isolatedRedis(t *testing.T) (*redis.Client, string) {
	t.Helper()
	bin, err := exec.LookPath("redis-server")
	if err != nil {
		t.Skip("redis-server required for MDS integration tests")
	}
	dir, err := os.MkdirTemp("", "jfs-mds-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	socket := filepath.Join(dir, "r.sock")
	cmd := exec.Command(bin, "--port", "0", "--unixsocket", socket, "--unixsocketperm", "700", "--dir", dir, "--save", "", "--appendonly", "no")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	c := clientAt(t, socket)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for c.Ping(ctx).Err() != nil {
		select {
		case <-ctx.Done():
			t.Fatal("isolated Redis did not start")
		case <-time.After(10 * time.Millisecond):
		}
	}
	return c, socket
}

func openStore(t *testing.T, c *redis.Client) *RedisStore {
	t.Helper()
	s, err := NewRedisStore(c, Config{GroupID: "training", Lease: 100 * time.Millisecond, TakeoverWindow: 30 * time.Millisecond, RetryWindow: 30 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func startGroup(t *testing.T, c *redis.Client) *Service {
	t.Helper()
	s, err := openStore(t, c).Initialize(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func request(id string, op Operation) Mutation {
	return Mutation{RequestID: uuid.NewString(), NodeID: id, Operation: op, Generation: 1, Address: id + ":80", Weight: 1, Deadline: time.Now().UTC().Add(20 * time.Second)}
}

func apply(t *testing.T, s *Service, m Mutation, revision uint64) MutationReceipt {
	t.Helper()
	r, err := s.Apply(context.Background(), "operator", m)
	if err != nil || r.Revision != revision {
		t.Fatalf("%s %s: %+v %v, want revision %d", m.Operation, m.NodeID, r, err, revision)
	}
	return r
}

func ringOwners(t *testing.T, store *RedisStore, revision uint64) []string {
	t.Helper()
	s, err := store.Snapshot(context.Background())
	if err != nil || s.Revision != revision {
		t.Fatalf("snapshot %+v %v", s, err)
	}
	v, status := (cg.SnapshotView{}).Update(s, store.cfg.GroupID, cg.RingSpecV1)
	if status != cg.OK {
		t.Fatal(status)
	}
	r, status := cg.BuildRing(v)
	if status != cg.OK {
		t.Fatal(status)
	}
	var ids []string
	for i := range 256 {
		m, ok := r.Owner(cg.BlockKey{SliceID: uint64(i + 1), BlockLength: 4})
		if !ok {
			t.Fatal("missing owner")
		}
		ids = append(ids, m.NodeID)
	}
	return ids
}

func TestPublishedLifecycle(t *testing.T) {
	c, socket := isolatedRedis(t)
	s := startGroup(t, c)
	ctx := context.Background()
	reader := openStore(t, clientAt(t, socket))
	apply(t, s, request("A", Register), 1)
	apply(t, s, request("A", MarkReady), 2)
	one := ringOwners(t, reader, 2)
	apply(t, s, request("B", Register), 2)
	m := request("B", MarkReady)
	m.ExpectedRevision = 2
	original := apply(t, s, m, 3)
	two := ringOwners(t, reader, 3)
	if !slices.Contains(two, "A") || !slices.Contains(two, "B") {
		t.Fatal("second owner invisible")
	}
	raw := func() string { return c.Get(ctx, s.prefix+":snapshot").Val() }
	before := raw()
	const seq = uint64(1)<<53 + 1
	if err := s.Renew(ctx, "B", 1, seq); err != nil {
		t.Fatal(err)
	}
	_, first, _ := s.member(ctx, "B")
	if err := s.Renew(ctx, "B", 1, seq); err != nil {
		t.Fatal(err)
	}
	_, second, _ := s.member(ctx, "B")
	if first != second || raw() != before {
		t.Fatal("renewal replay changed lease or snapshot")
	}
	if err := s.Renew(ctx, "B", 1, seq-1); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
	apply(t, s, request("B", Drain), 4)
	apply(t, s, request("B", Remove), 4)
	if !slices.Equal(one, ringOwners(t, reader, 4)) {
		t.Fatal("1->2->1 changed owners")
	}
	if got := apply(t, s, m, 3); got != original {
		t.Fatal("lost receipt")
	}
	m.Operation = Drain
	if _, err := s.Apply(ctx, "operator", m); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
	m.Operation = MarkReady
	if _, err := s.Apply(ctx, "other", m); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
	if err := s.Renew(ctx, "B", 1, seq+1); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
	// Expired request with no remaining receipt must never become a new intent.
	late := request("C", Register)
	late.Deadline = time.Now().Add(-time.Second)
	if _, err := s.Apply(ctx, "operator", late); !errors.Is(err, ErrExpired) {
		t.Fatal(err)
	}
	if _, raw, _ := s.member(ctx, "C"); raw != "" {
		t.Fatal("expired registration committed")
	}
}

func TestConcurrentPublicationAndCapacity(t *testing.T) {
	c, _ := isolatedRedis(t)
	s := startGroup(t, c)
	ctx := context.Background()
	for _, id := range []string{"A", "B"} {
		apply(t, s, request(id, Register), 1)
	}
	var wg sync.WaitGroup
	for _, id := range []string{"A", "B"} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := s.Apply(ctx, "operator", request(id, MarkReady))
			if err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if ss, err := s.Snapshot(ctx); err != nil || ss.Revision != 3 || len(ss.Members) != 2 {
		t.Fatalf("%+v %v", ss, err)
	}
	m := request("heavy", Register)
	m.Weight = 510
	apply(t, s, m, 3)
	apply(t, s, request("heavy", MarkReady), 4)
	apply(t, s, request("extra", Register), 4)
	m = request("extra", MarkReady)
	if _, err := s.Apply(ctx, "operator", m); !errors.Is(err, cg.Invalid) {
		t.Fatal(err)
	}
	if record, _, _ := s.member(ctx, "extra"); record.State != cg.Joining {
		t.Fatal(record)
	}
	if n := c.Exists(ctx, s.prefix+":req:"+m.RequestID).Val(); n != 0 {
		t.Fatal("failure wrote receipt")
	}
	if ss, _ := s.Snapshot(ctx); ss.Revision != 4 {
		t.Fatal(ss)
	}
}

func TestExpiryAndFencing(t *testing.T) {
	c, _ := isolatedRedis(t)
	s := startGroup(t, c)
	ctx := context.Background()
	const generation = uint64(1)<<53 + 1
	m := request("A", Register)
	m.Generation = generation
	apply(t, s, m, 1)
	m = request("A", MarkReady)
	m.Generation = generation
	apply(t, s, m, 2)
	if err := s.Renew(ctx, "A", generation-1, 1); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
	time.Sleep(s.cfg.Lease + 5*time.Millisecond)
	// Reap a previously observed candidate after its renewal committed.
	if err := s.Renew(ctx, "A", generation, 1); err != nil {
		t.Fatal(err)
	}
	m = request("A", expire)
	m.Generation = generation
	if _, err := s.apply(ctx, s.instance, m, 0); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
	time.Sleep(s.cfg.Lease + 5*time.Millisecond)
	next, err := openStore(t, c).Recover(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := next.Expire(ctx); err != nil || n != 0 {
		t.Fatalf("takeover grace: %d %v", n, err)
	}
	if err := s.Renew(ctx, "A", generation, 2); !errors.Is(err, ErrFenced) {
		t.Fatal(err)
	}
	if _, err := s.Apply(ctx, "operator", request("B", Register)); !errors.Is(err, ErrFenced) {
		t.Fatal(err)
	}
	if err := next.RenewLeadership(ctx); err != nil {
		t.Fatal(err)
	}
	time.Sleep(next.cfg.Lease + 5*time.Millisecond)
	if n, err := next.Expire(ctx); err != nil || n != 1 {
		t.Fatalf("expiry: %d %v", n, err)
	}
	if err := next.Renew(ctx, "A", generation, 2); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
}

// Lose a successful script response at the Redis client boundary.
type loseScriptReply struct{ err error }

func (h loseScriptReply) DialHook(next redis.DialHook) redis.DialHook { return next }
func (h loseScriptReply) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}
func (h loseScriptReply) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		err := next(ctx, cmd)
		if err == nil && (cmd.Name() == "evalsha" || cmd.Name() == "eval") {
			return h.err
		}
		return err
	}
}

// The child commits a Ready request then exits without returning its receipt.
// The parent starts a fresh MDS instance against the surviving Redis.
func TestProcessRecovery(t *testing.T) {
	const env = "JUICEFS_T03_RECOVERY_SOCKET"
	ctx := context.Background()
	if socket := os.Getenv(env); socket != "" {
		s := startGroup(t, clientAt(t, socket))
		apply(t, s, request("A", Register), 1)
		var m Mutation
		if err := json.Unmarshal([]byte(os.Getenv("JUICEFS_T03_REPLAY")), &m); err != nil {
			t.Fatal(err)
		}
		lost := errors.New("test: reply lost after commit")
		s.client.AddHook(loseScriptReply{lost})
		if _, err := s.Apply(ctx, "operator", m); !errors.Is(err, lost) {
			t.Fatalf("expected lost reply, got %v", err)
		}
		return
	}
	c, socket := isolatedRedis(t)
	m := request("A", MarkReady)
	m.ExpectedRevision = 1
	encoded, _ := json.Marshal(m)
	cmd := exec.Command(os.Args[0], "-test.run=^TestProcessRecovery$")
	cmd.Env = append(os.Environ(), env+"="+socket, "JUICEFS_T03_REPLAY="+string(encoded))
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	store := openStore(t, c)
	owners := ringOwners(t, store, 2)
	snapshotKey := store.prefix + ":snapshot"
	raw, err := c.Get(ctx, snapshotKey).Bytes()
	if err != nil {
		t.Fatal(err)
	}
	before := sha256.Sum256(raw)
	s, err := store.Recover(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if s.term != 2 {
		t.Fatal(s.term)
	}
	if r := apply(t, s, m, 2); r.State != cg.Ready {
		t.Fatal(r)
	}
	raw, err = c.Get(ctx, snapshotKey).Bytes()
	if err != nil {
		t.Fatal(err)
	}
	after := sha256.Sum256(raw)
	if before != after {
		t.Fatal("takeover or replay rewrote the topology")
	}
	t.Logf("term 1 -> %d, replayed Ready at revision 2, snapshot SHA256 %x", s.term, after)
	if !slices.Equal(owners, ringOwners(t, store, 2)) {
		t.Fatal("leader replacement remapped blocks")
	}
	// A missing member hash must not be treated as a fresh empty group.
	if err := c.Del(ctx, store.prefix+":members").Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := openStore(t, c).Recover(ctx); !errors.Is(err, ErrCorrupt) {
		t.Fatal(err)
	}
}

// While the current writer renews, a second instance must keep observing.
func TestLeaderMaintenance(t *testing.T) {
	c, _ := isolatedRedis(t)
	store := openStore(t, c)
	store.cfg.TakeoverWindow = 200 * time.Millisecond
	s, err := store.Initialize(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	standby := openStore(t, c)
	standby.cfg.TakeoverWindow = store.cfg.TakeoverWindow
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx, 10*time.Millisecond) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Errorf("maintenance: %v", err)
		}
	})
	wait, stop := context.WithTimeout(ctx, 450*time.Millisecond)
	defer stop()
	if _, err := standby.Recover(wait); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	l, err := store.leader(ctx)
	if err != nil || l.Term != 1 || l.RenewSeq <= 1 {
		t.Fatalf("leader %+v, %v", l, err)
	}
}

func TestCommitFailureAndReceiptExpiry(t *testing.T) {
	c, _ := isolatedRedis(t)
	s := startGroup(t, c)
	ctx := context.Background()
	m := request("A", Register)
	key := s.prefix + ":req:" + m.RequestID
	// A pre-existing key of an unexpected type must fail before any change.
	if err := c.HSet(ctx, key, "unexpected", "value").Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Apply(ctx, "operator", m); err == nil {
		t.Fatal("commit unexpectedly succeeded")
	}
	if _, raw, _ := s.member(ctx, "A"); raw != "" {
		t.Fatal("failed transaction changed member")
	}
	if snap, err := s.Snapshot(ctx); err != nil || snap.Revision != 1 {
		t.Fatalf("%+v %v", snap, err)
	}
	if err := c.Del(ctx, key).Err(); err != nil {
		t.Fatal(err)
	}
	m.Deadline = time.Now().UTC().Add(250 * time.Millisecond)
	apply(t, s, m, 1)
	time.Sleep(time.Until(m.Deadline) + 5*time.Millisecond)
	if n := c.Exists(ctx, key).Val(); n != 0 {
		t.Fatal("expired receipt still present")
	}
	if _, err := s.Apply(ctx, "operator", m); !errors.Is(err, ErrExpired) {
		t.Fatal(err)
	}
	if n := c.Exists(ctx, key).Val(); n != 0 {
		t.Fatal("expired request created new receipt")
	}
}

func TestRedisRejectAddress(t *testing.T) {
	c, _ := isolatedRedis(t)
	s := startGroup(t, c)
	bad := request("a", Register)
	bad.Address = "cache-a"
	if _, err := s.Apply(context.Background(), "operator", bad); !errors.Is(err, cg.Invalid) {
		t.Fatal(err)
	}
	apply(t, s, request("a", Register), 1)
	apply(t, s, request("a", MarkReady), 2)
}

// Independent JSON fixtures for the two receipt formats. Only the deadline
// varies so the integration tests can replay inside the actual lease window.
func readyDigest(deadline time.Time, redisBackend, legacy bool) [32]byte {
	domain := `,"FaultDomain":""`
	if legacy {
		domain = ""
	}
	observed := ""
	if redisBackend {
		observed = `,"Observed":0`
	}
	raw := fmt.Sprintf(`{"Caller":"node","RequestID":"ready","NodeID":"node","Operation":"ready","Generation":1,"ExpectedRevision":1,"Address":"localhost:9000"%s,"Weight":1,"Deadline":%q%s}`, domain, deadline.UTC().Truncate(time.Millisecond).Format(time.RFC3339Nano), observed)
	return sha256.Sum256([]byte(raw))
}

func TestRedisReceiptFormats(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		t.Run(fmt.Sprintf("legacy=%v", legacy), func(t *testing.T) {
			ctx := t.Context()
			client, _ := isolatedRedis(t)
			first := startGroup(t, client)
			m := Mutation{RequestID: "register", NodeID: "node", Generation: 1, Address: "localhost:9000", Weight: 1, Operation: Register, Deadline: time.Now().Add(20 * time.Second)}
			if _, err := first.Apply(ctx, "node", m); err != nil {
				t.Fatal(err)
			}
			m.RequestID, m.Operation, m.ExpectedRevision = "ready", MarkReady, 1
			want, err := first.Apply(ctx, "node", m)
			if err != nil || want.Revision != 2 {
				t.Fatal(want, err)
			}
			key := first.prefix + ":req:" + m.RequestID
			raw, err := client.Get(ctx, key).Result()
			parts := strings.SplitN(raw, "\n", 3)
			current := readyDigest(m.Deadline, true, false)
			if err != nil || len(parts) != 3 || parts[0] != "1" || parts[1] != hex.EncodeToString(current[:]) {
				t.Fatal("wrong current receipt", raw, err)
			}
			if legacy {
				old := readyDigest(m.Deadline, true, true)
				parts[1] = hex.EncodeToString(old[:])
				raw = strings.Join(parts, "\n")
				if err := client.Set(ctx, key, raw, redis.KeepTTL).Err(); err != nil {
					t.Fatal(err)
				}
			}
			before := client.PTTL(ctx, key).Val()
			time.Sleep(first.cfg.Lease + 5*time.Millisecond)
			next, err := openStore(t, client).Recover(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := first.Apply(ctx, "node", m); !errors.Is(err, ErrFenced) {
				t.Fatal("stale leader", err)
			}
			if got, err := next.Apply(ctx, "node", m); err != nil || want != got {
				t.Fatal("lost receipt", got, err)
			}
			if _, err := next.Apply(ctx, "other", m); !errors.Is(err, ErrConflict) {
				t.Fatal("caller", err)
			}
			if _, err := next.apply(ctx, "node", m, 1); !errors.Is(err, ErrConflict) {
				t.Fatal("observed", err)
			}
			m.FaultDomain = "rack-b"
			if _, err := next.Apply(ctx, "node", m); !errors.Is(err, ErrConflict) {
				t.Fatal("domain", err)
			}
			if got, err := next.Snapshot(ctx); err != nil || got.Revision != want.Revision {
				t.Fatal(got, err)
			}
			if got, err := client.Get(ctx, key).Result(); err != nil || got != raw {
				t.Fatal("receipt rewritten", err)
			}
			if after := client.PTTL(ctx, key).Val(); after <= 0 || after >= before {
				t.Fatal(before, after)
			}
		})
	}
}
