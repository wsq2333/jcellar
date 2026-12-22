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
	"crypto/sha256"
	"encoding/json"
	"errors"
	"log"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
	"github.com/wsq2333/jcellar/pkg/cachegroup/mds"
	"golang.org/x/sync/errgroup"
)

type haLeader interface {
	controlStore
	Term() uint64
	Run(context.Context, time.Duration) error
}

type electionAttempt func(context.Context) (haLeader, error)

type haStore interface {
	prepareElection(context.Context, bool) (electionAttempt, error)
	InstanceID() string
	View(context.Context) (mds.CommittedView, error)
	Snapshot(context.Context) (cg.TopologySnapshot, error)
	Member(context.Context, string) (cg.MemberRecord, uint64, error)
	Initialize(context.Context) (haLeader, error)
	Recover(context.Context) (haLeader, error)
}

type replica struct {
	haStore
	peers           *peerNetwork
	cfg             Config
	hub             *watchHub
	electionTimeout time.Duration
	firstElection   electionAttempt
	leader          atomic.Pointer[haLeader]
	view            atomic.Pointer[mds.CommittedView]
	confirmed       atomic.Pointer[time.Time]
}

func (r *replica) identity() peerIdentity {
	id := peerIdentity{ID: r.cfg.HA.ID, Instance: r.InstanceID(), Digest: r.peers.digest}
	if l := r.leader.Load(); l != nil {
		id.Term = (*l).Term()
	}
	return id
}

func fatalElectionError(err error) bool {
	return errors.Is(err, mds.ErrCorrupt) || errors.Is(err, cg.Invalid) || errors.Is(err, cg.Unsupported)
}

// A missing group is transient for a follower waiting for the bootstrapper.
func (r *replica) prepare(ctx context.Context, bootstrap bool) (electionAttempt, error) {
	for {
		attempt, cancel := context.WithTimeout(ctx, r.electionTimeout)
		run, err := r.prepareElection(attempt, bootstrap)
		cancel()
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if err == nil || fatalElectionError(err) {
			return run, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(300 * time.Millisecond):
		}
	}
}

func (r *replica) runElection(ctx context.Context, interval time.Duration) error {
	run := r.firstElection
	r.firstElection = nil
	for ctx.Err() == nil {
		if run == nil {
			var err error
			run, err = r.prepare(ctx, false)
			if err != nil {
				return err
			}
		}
		// Validation must not consume any of the takeover observation window.
		attempt, cancel := context.WithTimeout(ctx, r.electionTimeout)
		leader, err := run(attempt)
		cancel()
		run = nil
		if err == nil {
			lp := leader
			r.leader.Store(&lp)
			log.Printf("cachegroup acquired instance=%q term=%d", r.InstanceID(), leader.Term())
			err = leader.Run(ctx, interval)
			r.leader.CompareAndSwap(&lp, nil)
			log.Printf("cachegroup relinquished instance=%q term=%d", r.InstanceID(), leader.Term())
		}
		if fatalElectionError(err) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(300 * time.Millisecond):
		}
	}
	return ctx.Err()
}

func (r *replica) Run(ctx context.Context, interval time.Duration) error {
	g, ctx := errgroup.WithContext(ctx)
	g.Go(func() error { return r.peers.serve(ctx, r.identity, r.commit) })
	g.Go(func() error { return r.runElection(ctx, interval) })
	g.Go(func() error {
		ticker := time.NewTicker(500 * time.Millisecond)
		defer ticker.Stop()
		for {
			attempt, stop := context.WithTimeout(ctx, 1500*time.Millisecond)
			v, err := r.View(attempt)
			stop()
			if err == nil {
				old := r.view.Load()
				changed := old == nil || old.Snapshot.Revision != v.Snapshot.Revision || old.Leader.Term != v.Leader.Term
				if changed {
					data, _ := json.Marshal(v.Snapshot)
					log.Printf("cachegroup committed replica=%q term=%d revision=%d digest=%x", r.cfg.HA.ID, v.Leader.Term, v.Snapshot.Revision, sha256.Sum256(data))
				}
				r.view.Store(&v)
				now := time.Now()
				r.confirmed.Store(&now)
				r.hub.publish(v.Snapshot)
			} else {
				r.confirmed.Store(nil)
				r.hub.setError(cg.Unavailable)
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-ticker.C:
			}
		}
	})
	return g.Wait()
}

// Watch shares a single confirmed poll and wakes via watchHub.
// Fetch uses the backing store's Snapshot directly.
func (r *replica) watched() (cg.TopologySnapshot, error) {
	last := r.confirmed.Load()
	v := r.view.Load()
	if v == nil || last == nil || time.Since(*last) > 2*time.Second {
		return cg.TopologySnapshot{}, cg.Unavailable
	}
	return v.Snapshot, nil
}

func (r *replica) waitState() (cg.TopologySnapshot, <-chan struct{}, error) {
	last := r.confirmed.Load()
	if last == nil || time.Since(*last) > 2*time.Second {
		return cg.TopologySnapshot{}, nil, cg.Unavailable
	}
	return r.hub.waitState()
}

func (r *replica) ready() bool { _, err := r.watched(); return err == nil }
func (r *replica) commit(ctx context.Context, f forwarded) (mds.MutationReceipt, error) {
	var receipt mds.MutationReceipt
	lp := r.leader.Load()
	if lp == nil || f.Target.Instance != r.InstanceID() || f.Target.Term != (*lp).Term() || f.Target.Digest != r.peers.digest {
		return receipt, mds.ErrFenced
	}
	l := *lp
	m, err := r.cfg.memberMutation(f.Caller, f.Request)
	if err != nil {
		return receipt, err
	}
	if m.Operation == "renew" {
		err = l.Renew(ctx, m.NodeID, m.Generation, f.Request.Seq)
	} else {
		receipt, err = l.Apply(ctx, f.Caller, m)
		if err == nil {
			if cur, ok := r.hub.latest(); !ok || receipt.Revision > cur.Revision {
				if snap, snapErr := l.Snapshot(ctx); snapErr == nil {
					r.hub.publish(snap)
				}
			}
		}
	}
	auditWrite("commit", f.Target, f, receipt, err)
	return receipt, err
}

func (r *replica) route(ctx context.Context, caller string, h heartbeat) (mds.MutationReceipt, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	id := r.identity()
	f := forwarded{Target: id, Caller: caller, Request: h}
	if id.Term != 0 {
		return r.commit(ctx, f)
	}
	var receipt mds.MutationReceipt
	v, err := r.View(ctx)
	if err != nil {
		return receipt, err
	}
	if v.Leader.Frozen || v.Leader.InstanceID == r.InstanceID() {
		return receipt, cg.Unavailable
	}
	f.Target, err = r.peers.discover(ctx, v.Leader)
	if err != nil {
		return receipt, err
	}
	err = r.peers.call(ctx, f.Target.ID, &f, &receipt)
	if err != nil {
		r.peers.target.Store(nil)
	}
	auditWrite("forward", f.Target, f, receipt, err)
	return receipt, err
}

func (r *replica) Renew(ctx context.Context, id string, gen, seq uint64) error {
	_, err := r.route(ctx, "spiffe://"+r.cfg.Domain+"/node/"+id, heartbeat{Group: r.cfg.Group, Operation: "renew", Generation: gen, Seq: seq})
	return err
}

func (r *replica) Apply(ctx context.Context, caller string, m mds.Mutation) (mds.MutationReceipt, error) {
	h := heartbeat{Group: r.cfg.Group, Operation: m.Operation, RequestID: m.RequestID, Generation: m.Generation, Deadline: m.Deadline}
	rebuilt, err := r.cfg.memberMutation(caller, h)
	if err != nil || rebuilt != m {
		return mds.MutationReceipt{}, cg.Denied
	}
	return r.route(ctx, caller, h)
}

func (c Config) serveReplica(ctx context.Context, k credentials, store haStore, renewInterval, electionTimeout time.Duration) error {
	peers, err := newPeerNetwork(c)
	if err != nil {
		return err
	}
	if electionTimeout <= 0 {
		electionTimeout = 11 * time.Second
	}
	r := &replica{haStore: store, peers: peers, cfg: c, hub: newWatchHub(), electionTimeout: electionTimeout}
	// Fetch reads the store directly. Gate listeners as well as Watch and ready.
	r.firstElection, err = r.prepare(ctx, c.HA.Bootstrap)
	if err != nil {
		return err
	}
	reg, metrics := newMetrics()
	receiptMetrics(metrics, store)
	metrics.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "mds_leader_term", Help: "Local active leader term, zero on followers."}, func() float64 { return float64(r.identity().Term) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "revision", Help: "Last confirmed Ready projection."}, func() float64 {
			if v := r.view.Load(); v != nil {
				return float64(v.Snapshot.Revision)
			}
			return 0
		}))
	closeMetrics, err := c.serveMetrics(reg, r.ready)
	if err != nil {
		return err
	}
	defer closeMetrics()
	return c.serveLeader(ctx, k, r, renewInterval)
}
