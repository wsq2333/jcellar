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

	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
	"github.com/wsq2333/jcellar/pkg/cachegroup/mds"
	"github.com/prometheus/client_golang/prometheus"
	"golang.org/x/sync/errgroup"
)

type replica struct {
	*mds.TiKVStore
	peers     *peerNetwork
	cfg       Config
	leader    atomic.Pointer[mds.TiKVLeader]
	view      atomic.Pointer[mds.CommittedView]
	confirmed atomic.Pointer[time.Time]
}

func (r *replica) identity() peerIdentity {
	id := peerIdentity{ID: r.cfg.HA.ID, Instance: r.InstanceID(), Digest: r.peers.digest}
	if l := r.leader.Load(); l != nil {
		id.Term = l.Term()
	}
	return id
}

func (r *replica) runElection(ctx context.Context, interval time.Duration) error {
	bootstrap := r.cfg.HA.Bootstrap
	for ctx.Err() == nil {
		var leader *mds.TiKVLeader
		var err error
		if bootstrap {
			attempt, cancel := context.WithTimeout(ctx, 2*time.Second)
			leader, err = r.Initialize(attempt)
			cancel()
			if err == nil || errors.Is(err, mds.ErrFenced) {
				bootstrap = false
			}
		} else {
			// Bound a single election round, including the full takeover window.
			attempt, cancel := context.WithTimeout(ctx, 11*time.Second)
			leader, err = r.Recover(attempt)
			cancel()
		}
		if err == nil {
			r.leader.Store(leader)
			log.Printf("cachegroup acquired instance=%q term=%d", r.InstanceID(), leader.Term())
			err = leader.Run(ctx, interval)
			r.leader.CompareAndSwap(leader, nil)
			log.Printf("cachegroup relinquished instance=%q term=%d", r.InstanceID(), leader.Term())
		}
		if errors.Is(err, mds.ErrCorrupt) || errors.Is(err, cg.Invalid) {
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
				if old == nil || old.Snapshot.Revision != v.Snapshot.Revision || old.Leader.Term != v.Leader.Term {
					data, _ := json.Marshal(v.Snapshot)
					log.Printf("cachegroup committed replica=%q term=%d revision=%d digest=%x", r.cfg.HA.ID, v.Leader.Term, v.Snapshot.Revision, sha256.Sum256(data))
				}
				r.view.Store(&v)
				now := time.Now()
				r.confirmed.Store(&now)
			} else {
				r.confirmed.Store(nil)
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

// Watch shares a single confirmed poll. Fetch uses TiKVStore.Snapshot directly.
func (r *replica) watched() (cg.TopologySnapshot, error) {
	last := r.confirmed.Load()
	v := r.view.Load()
	if v == nil || last == nil || time.Since(*last) > 2*time.Second {
		return cg.TopologySnapshot{}, cg.Unavailable
	}
	return v.Snapshot, nil
}

func (r *replica) ready() bool { _, err := r.watched(); return err == nil }
func (r *replica) commit(ctx context.Context, f forwarded) (mds.MutationReceipt, error) {
	var receipt mds.MutationReceipt
	l := r.leader.Load()
	if l == nil || f.Target.Instance != r.InstanceID() || f.Target.Term != l.Term() || f.Target.Digest != r.peers.digest {
		return receipt, mds.ErrFenced
	}
	m, err := r.cfg.memberMutation(f.Caller, f.Request)
	if err != nil {
		return receipt, err
	}
	if m.Operation == "renew" {
		err = l.Renew(ctx, m.NodeID, m.Generation, f.Request.Seq)
	} else {
		receipt, err = l.Apply(ctx, f.Caller, m)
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
	if v.Leader.InstanceID == r.InstanceID() {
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

func (c Config) serveReplica(ctx context.Context, k credentials, store *mds.TiKVStore) error {
	peers, err := newPeerNetwork(c)
	if err != nil {
		return err
	}
	r := &replica{TiKVStore: store, peers: peers, cfg: c}
	reg, metrics := newMetrics()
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
	return c.serveLeader(ctx, k, r)
}
