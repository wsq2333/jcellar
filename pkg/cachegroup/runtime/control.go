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
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
	"github.com/wsq2333/jcellar/pkg/cachegroup/mds"
	"golang.org/x/sync/errgroup"
)

type controlClient struct {
	url, group string
	http       *http.Client
}

func (c *controlClient) snapshot(ctx context.Context, group string, rev uint64, watch bool) (cg.TopologySnapshot, error) {
	var s cg.TopologySnapshot
	if group != c.group {
		return s, cg.Denied
	}
	q := url.Values{"group": {group}, "revision": {strconv.FormatUint(rev, 10)}, "watch": {strconv.FormatBool(watch)}}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.url+"/v1/topology?"+q.Encode(), nil)
	if err != nil {
		return s, err
	}
	res, err := c.http.Do(req)
	if err != nil {
		return s, err
	}
	defer res.Body.Close()
	if res.StatusCode == http.StatusForbidden {
		return s, cg.Denied
	}
	if res.StatusCode != http.StatusOK {
		return s, cg.Unavailable
	}
	if err = json.NewDecoder(io.LimitReader(res.Body, 4<<20)).Decode(&s); err != nil {
		return s, err
	}
	for _, m := range s.Members {
		if !cg.ValidNodeAddress(m.Address) {
			return cg.TopologySnapshot{}, cg.Invalid
		}
	}
	return s, nil
}
func (c *controlClient) Fetch(ctx context.Context, g string, min uint64) (cg.TopologySnapshot, error) {
	return c.snapshot(ctx, g, min, false)
}
func (c *controlClient) Watch(ctx context.Context, g string, after uint64) (cg.TopologySnapshot, error) {
	return c.snapshot(ctx, g, after, true)
}

type heartbeat struct {
	Group           string
	Generation, Seq uint64
	Operation       mds.Operation
	RequestID       string
	Deadline        time.Time
}

func (c *controlClient) send(ctx context.Context, h heartbeat) error {
	data, err := json.Marshal(h)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.url+"/v1/member", bytes.NewReader(data))
	if err != nil {
		return err
	}
	res, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	switch res.StatusCode {
	case http.StatusNoContent:
		return nil
	case http.StatusConflict:
		return mds.ErrConflict
	case http.StatusForbidden:
		return cg.Denied
	default:
		return cg.Unavailable
	}
}

type controlStore interface {
	Snapshot(context.Context) (cg.TopologySnapshot, error)
	Member(context.Context, string) (cg.MemberRecord, uint64, error)
	Renew(context.Context, string, uint64, uint64) error
	Apply(context.Context, string, mds.Mutation) (mds.MutationReceipt, error)
}

func (c Config) handler(store controlStore) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.TLS == nil || len(r.TLS.VerifiedChains) == 0 {
			w.WriteHeader(403)
			return
		}
		leaf := r.TLS.VerifiedChains[0][0]
		for _, cert := range r.TLS.VerifiedChains[0] {
			if !time.Now().Before(cert.NotAfter) {
				w.WriteHeader(http.StatusForbidden)
				return
			}
		}
		if len(leaf.URIs) != 1 {
			w.WriteHeader(403)
			return
		}
		id := leaf.URIs[0]
		parts := strings.Split(id.Path, "/")
		if len(parts) != 3 || parts[2] == "" || id.String() != "spiffe://"+c.Domain+"/"+parts[1]+"/"+parts[2] {
			w.WriteHeader(403)
			return
		}
		who := parts[2]
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/topology":
			if parts[1] != "mount" || (!slices.Contains(c.Mounts, who) && !slices.Contains(c.ProbeMounts, who)) || r.URL.Query().Get("group") != c.Group {
				w.WriteHeader(403)
				return
			}
			rev, e := strconv.ParseUint(r.URL.Query().Get("revision"), 10, 64)
			watch, e2 := strconv.ParseBool(r.URL.Query().Get("watch"))
			if e != nil || e2 != nil {
				w.WriteHeader(400)
				return
			}
			ctx, cancel := context.WithTimeout(r.Context(), 20*time.Second)
			defer cancel()
			if notifier, ok := store.(watchNotifier); watch && ok {
				for {
					s, ch, e := notifier.waitState()
					if e != nil {
						w.WriteHeader(503)
						return
					}
					if s.Revision > rev {
						w.Header().Set("Content-Type", "application/json")
						_ = json.NewEncoder(w).Encode(s)
						return
					}
					select {
					case <-ctx.Done():
						w.WriteHeader(503)
						return
					case <-ch:
					}
				}
			}
			for {
				var s cg.TopologySnapshot
				var e error
				if observed, ok := store.(interface {
					watched() (cg.TopologySnapshot, error)
				}); watch && ok {
					s, e = observed.watched()
				} else {
					s, e = store.Snapshot(ctx)
				}
				if e != nil {
					w.WriteHeader(503)
					return
				}
				if s.Revision > rev || !watch && s.Revision == rev {
					w.Header().Set("Content-Type", "application/json")
					_ = json.NewEncoder(w).Encode(s)
					return
				}
				if !watch {
					w.WriteHeader(409)
					return
				}
				select {
				case <-ctx.Done():
					w.WriteHeader(503)
					return
				case <-time.After(500 * time.Millisecond):
				}
			}
		case r.Method == http.MethodGet && r.URL.Path == "/v1/member/self":
			if _, ok := c.resolveNode(who); !ok || parts[1] != "node" || r.URL.Query().Get("group") != c.Group {
				w.WriteHeader(403)
				return
			}
			m, rev, err := store.Member(r.Context(), who)
			if errors.Is(err, mds.ErrConflict) {
				w.WriteHeader(409)
				return
			}
			if err != nil {
				w.WriteHeader(503)
				return
			}
			_ = json.NewEncoder(w).Encode(memberState{Generation: m.Generation, Seq: m.RenewSeq, State: m.State, Revision: rev})
		case r.Method == http.MethodPost && (r.URL.Path == "/v1/member" || r.URL.Path == "/v1/member/lifecycle"):
			spec, ok := c.resolveNode(who)
			if parts[1] != "node" || !ok {
				w.WriteHeader(403)
				return
			}
			var h heartbeat
			d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
			d.DisallowUnknownFields()
			if d.Decode(&h) != nil || d.Decode(new(any)) != io.EOF || h.Group != c.Group || h.Generation == 0 {
				w.WriteHeader(400)
				return
			}
			lifecycle := r.URL.Path == "/v1/member/lifecycle"
			if lifecycle != (h.Operation == mds.Drain || h.Operation == mds.Remove) || lifecycle && (h.Seq != 0 || h.RequestID == "" || h.Deadline.IsZero()) {
				w.WriteHeader(400)
				return
			}
			var err error
			var receipt mds.MutationReceipt
			switch h.Operation {
			case "renew":
				err = store.Renew(r.Context(), who, h.Generation, h.Seq)
			case mds.Register, mds.MarkReady, mds.Drain, mds.Remove:
				receipt, err = store.Apply(r.Context(), id.String(), mds.Mutation{
					Operation:   h.Operation,
					NodeID:      who,
					Address:     spec.Address,
					Weight:      spec.Weight,
					FaultDomain: spec.FaultDomain,
					Generation:  h.Generation,
					RequestID:   h.RequestID,
					Deadline:    h.Deadline,
				})
			default:
				w.WriteHeader(400)
				return
			}
			if errors.Is(err, mds.ErrExpired) {
				w.WriteHeader(410)
				return
			}
			if errors.Is(err, mds.ErrConflict) {
				w.WriteHeader(409)
				return
			}
			if err != nil {
				w.WriteHeader(503)
				return
			}
			if receipt.Revision > 0 {
				w.Header().Set("X-Cache-Revision", strconv.FormatUint(receipt.Revision, 10))
			}
			if lifecycle {
				_ = json.NewEncoder(w).Encode(receipt)
				return
			}
			w.WriteHeader(204)
		default:
			http.NotFound(w, r)
		}
	})
}

type activeLeader interface {
	controlStore
	Run(context.Context, time.Duration) error
}

var serveTiKV = func(context.Context, Config, credentials, mds.Config) error { return cg.Unsupported }

func (c Config) ServeMDS(ctx context.Context) error {
	if c.TiKVSharded && len(c.PDEndpoints) == 0 {
		return cg.Invalid
	}
	if !c.TiKVSharded && c.RingSpec != "" && c.RingSpec != cg.RingSpecV1 {
		return cg.Unsupported
	}
	k, err := c.credentials()
	if err != nil {
		return err
	}
	if (c.HA != nil && (len(c.PDEndpoints) == 0 || c.MetricsListen == "")) || c.Listen == "" || (len(c.PDEndpoints) > 0) == (c.RedisURLFile != "") {
		return cg.Invalid
	}
	for _, id := range c.ProbeMounts {
		if slices.Contains(c.Mounts, id) {
			return cg.Invalid
		}
	}
	cfg, renewInterval, _, err := c.mdsTiming()
	if err != nil {
		return err
	}
	if len(c.PDEndpoints) > 0 {
		return serveTiKV(ctx, c, k, cfg)
	}
	raw, err := os.ReadFile(c.RedisURLFile)
	if err != nil {
		return err
	}
	opt, err := redis.ParseURL(strings.TrimSpace(string(raw)))
	if err != nil {
		return cg.Invalid
	}
	db := redis.NewClient(opt)
	defer db.Close()
	store, err := mds.NewRedisStore(db, cfg)
	if err != nil {
		return err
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
func (c Config) serveSingle(ctx context.Context, k credentials, l activeLeader, renewInterval time.Duration) error {
	if c.MetricsListen != "" {
		registry, metrics := newMetrics()
		receiptMetrics(metrics, l)
		var rev atomic.Uint64
		metrics.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "revision", Help: "Last confirmed Ready projection."}, func() float64 { return float64(rev.Load()) }))
		stop, err := c.serveMetrics(registry, nil)
		if err != nil {
			return err
		}
		defer stop()
		ctx, cancel := context.WithCancel(ctx)
		stopped := make(chan struct{})
		defer func() { cancel(); <-stopped }()
		go func() {
			defer close(stopped)
			tick := time.NewTicker(2 * time.Second)
			defer tick.Stop()
			for ctx.Err() == nil {
				a, done := context.WithTimeout(ctx, time.Second)
				if s, e := l.Snapshot(a); e == nil {
					rev.Store(s.Revision)
				}
				done()
				select {
				case <-ctx.Done():
					return
				case <-tick.C:
				}
			}
		}()
	}
	return c.serveLeader(ctx, k, l, renewInterval)
}
func (c Config) serveLeader(ctx context.Context, k credentials, leader activeLeader, renewInterval time.Duration) error {
	if renewInterval <= 0 {
		renewInterval = 2 * time.Second
	}
	if _, ok := leader.(watchNotifier); !ok {
		leader = newWatchLeader(leader)
	}
	l, err := net.Listen("tcp", c.Listen)
	if err != nil {
		return err
	}
	defer l.Close()
	cfg := &tls.Config{Certificates: []tls.Certificate{k.pair}, ClientCAs: k.roots, ClientAuth: tls.RequireAndVerifyClientCert, MinVersion: tls.VersionTLS13}
	server := &http.Server{Handler: c.handler(leader), ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 5 * time.Second, WriteTimeout: 25 * time.Second, IdleTimeout: 30 * time.Second}
	g, ctx := errgroup.WithContext(ctx)
	server.BaseContext = func(net.Listener) context.Context { return ctx }
	g.Go(func() error { return leader.Run(ctx, renewInterval) })
	g.Go(func() error {
		stop := context.AfterFunc(ctx, func() { _ = server.Close() })
		defer stop()
		return server.Serve(tls.NewListener(l, cfg))
	})
	return g.Wait()
}
