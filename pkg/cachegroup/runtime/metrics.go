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
	"encoding/hex"
	"log"
	"net"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
	"github.com/wsq2333/jcellar/pkg/cachegroup/client"
	"github.com/wsq2333/jcellar/pkg/cachegroup/mds"
	"github.com/wsq2333/jcellar/pkg/cachegroup/node"
)

func newMetrics() (*prometheus.Registry, prometheus.Registerer) {
	r := prometheus.NewRegistry()
	reg := prometheus.WrapRegistererWithPrefix("cachegroup_", r)
	now := float64(time.Now().UnixNano()) / 1e9
	reg.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "start_seconds", Help: "Start of this cache group instance."}, func() float64 { return now }))
	return r, reg
}

func (c Config) serveMetrics(r *prometheus.Registry, ready func() bool) (func(), error) {
	if c.MetricsListen == "" {
		return func() {}, nil
	}
	l, err := net.Listen("tcp", c.MetricsListen)
	if err != nil {
		return nil, err
	}
	root := prometheus.NewRegistry()
	prometheus.WrapRegistererWithPrefix("juicefs_", root).MustRegister(r)
	mux := http.NewServeMux()
	if ready != nil {
		mux.HandleFunc("/ready", func(w http.ResponseWriter, r *http.Request) {
			if !ready() {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(204)
		})
	}
	mux.Handle("/metrics", promhttp.HandlerFor(root, promhttp.HandlerOpts{}))
	s := &http.Server{Handler: mux, ReadHeaderTimeout: 3 * time.Second, WriteTimeout: 10 * time.Second}
	go func() {
		if err := s.Serve(l); err != http.ErrServerClosed {
			log.Printf("cache group metrics: %v", err)
		}
	}()
	return func() { _ = s.Close() }, nil
}

func nodeMetrics(reg prometheus.Registerer, n *node.Node) {
	reg.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "fill_active", Help: "Flights including publication."}, func() float64 { return float64(n.Active()) }))
	for label, get := range map[string]func(node.Stats) uint64{
		"published":      func(s node.Stats) uint64 { return s.Published },
		"publish_failed": func(s node.Stats) uint64 { return s.PublishFailed },
		"failed":         func(s node.Stats) uint64 { return s.LoadFailed },
		"merged":         func(s node.Stats) uint64 { return s.Merged },
		"corrupt":        func(s node.Stats) uint64 { return s.Corrupt },
		"cached_bytes":   func(s node.Stats) uint64 { return s.CachedBytes },
		"hits":           func(s node.Stats) uint64 { return s.CachedHits },
		"misses":         func(s node.Stats) uint64 { return s.CachedMisses },
	} {
		reg.MustRegister(prometheus.NewCounterFunc(prometheus.CounterOpts{Name: "fill_total", Help: "Node cache events.", ConstLabels: prometheus.Labels{"event": label}}, func() float64 { return float64(get(n.Stats())) }))
	}
}

func mountMetrics(reg prometheus.Registerer, q *client.Queue, t *cg.TopologySubscriber) {
	reg.MustRegister(
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "revision", Help: "Last accepted topology revision."}, func() float64 { return float64(t.Stats().Revision) }),
		prometheus.NewCounterFunc(prometheus.CounterOpts{Name: "reconnects_total", Help: "Topology reconnects."}, func() float64 { return float64(t.Stats().Reconnects) }),
		prometheus.NewCounterFunc(prometheus.CounterOpts{Name: "rejected_total", Help: "Rejected topology updates."}, func() float64 {
			var total uint64
			for _, v := range t.Stats().Rejected {
				total += v
			}
			return float64(total)
		}))
	if q == nil {
		return
	}
	reg.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "queue_pending", Help: "Distinct queued and running load submissions."}, func() float64 { return float64(q.Pending()) }))
	for label, get := range map[string]func(client.QueueStats) uint64{
		"admitted":  func(s client.QueueStats) uint64 { return s.Admitted },
		"merged":    func(s client.QueueStats) uint64 { return s.Merged },
		"full":      func(s client.QueueStats) uint64 { return s.Full },
		"calls":     func(s client.QueueStats) uint64 { return s.Calls },
		"retries":   func(s client.QueueStats) uint64 { return s.Retries },
		"done":      func(s client.QueueStats) uint64 { return s.Done },
		"failed":    func(s client.QueueStats) uint64 { return s.Failed },
		"expired":   func(s client.QueueStats) uint64 { return s.Expired },
		"abandoned": func(s client.QueueStats) uint64 { return s.Abandoned },
	} {
		reg.MustRegister(prometheus.NewCounterFunc(prometheus.CounterOpts{Name: "queue_total", Help: "Load intent events.", ConstLabels: prometheus.Labels{"event": label}}, func() float64 { return float64(get(q.Stats())) }))
	}
}

type observedRPC struct {
	client.RPC
	client.Direct
	rpc               *prometheus.HistogramVec
	delivered         *prometheus.CounterVec
	reselect, dropped prometheus.Counter
	keys              map[string]bool
	events            chan routeEvent
}

type routeEvent struct {
	digest, id string
	revision   uint64
	op         cg.Operation
	result     cg.Status
	at         int64
}

func observe(ctx context.Context, reg prometheus.Registerer, pool client.RPC, direct client.Direct, keys []string) *observedRPC {
	o := &observedRPC{RPC: pool, Direct: direct,
		rpc:       prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "rpc_seconds", Help: "Time per block RPC.", Buckets: prometheus.ExponentialBuckets(0.00005, 2, 20)}, []string{"op", "status"}),
		delivered: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "read_bytes_total", Help: "Validated payload bytes per path."}, []string{"route"}),
		reselect:  prometheus.NewCounter(prometheus.CounterOpts{Name: "reselect_total", Help: "Foreground reselections."}),
		dropped:   prometheus.NewCounter(prometheus.CounterOpts{Name: "route_dropped_total", Help: "Dropped optional route samples."})}
	reg.MustRegister(o.rpc, o.delivered, o.reselect, o.dropped)
	if len(keys) > 0 {
		o.keys = map[string]bool{}
		for _, key := range keys {
			o.keys[key] = true
		}
		o.events = make(chan routeEvent, 256)
		go func() {
			for {
				select {
				case <-ctx.Done():
					return
				case e := <-o.events:
					log.Printf("cachegroup route at=%d key=%s revision=%d node=%q op=%s status=%s", e.at, e.digest, e.revision, e.id, e.op, e.result)
				}
			}
		}()
	}
	return o
}

func (o *observedRPC) Reselect() { o.reselect.Inc() }
func (o *observedRPC) Call(ctx context.Context, m cg.RoutingMember, q cg.Request) cg.Reply {
	start := time.Now()
	reply := o.RPC.Call(ctx, m, q)
	data, st := q.Result(reply)
	o.rpc.WithLabelValues(string(q.Operation), string(st)).Observe(time.Since(start).Seconds())
	if st == cg.Data {
		route := "cache"
		if q.Operation == cg.ReadThrough {
			route = "through"
		}
		o.delivered.WithLabelValues(route).Add(float64(len(data)))
	}
	if o.events != nil {
		raw := q.Key.Bytes()
		d := sha256.Sum256(raw[:])
		key := hex.EncodeToString(d[:])
		if o.keys[key] {
			select {
			case o.events <- routeEvent{key, m.NodeID, q.SeenRevision, q.Operation, st, start.UnixNano()}:
			default:
				o.dropped.Inc()
			}
		}
	}
	return reply
}

func (o *observedRPC) ReadDirect(ctx context.Context, q cg.Request) ([]byte, error) {
	data, err := o.Direct.ReadDirect(ctx, q)
	if err == nil && ctx.Err() == nil && uint32(len(data)) == q.Range.Length {
		o.delivered.WithLabelValues("direct").Add(float64(len(data)))
	}
	return data, err
}

func receiptMetrics(reg prometheus.Registerer, store any) {
	s, ok := store.(interface{ ReceiptGCStats() mds.ReceiptStats })
	if !ok {
		return
	}
	reg.MustRegister(
		prometheus.NewCounterFunc(prometheus.CounterOpts{Name: "receipt_gc_bytes_total", Help: "Receipt key and value bytes processed."}, func() float64 { return float64(s.ReceiptGCStats().Bytes) }),
		prometheus.NewCounterFunc(prometheus.CounterOpts{Name: "receipt_gc_deleted_total", Help: "Expired receipts deleted."}, func() float64 { return float64(s.ReceiptGCStats().Deleted) }),
		prometheus.NewCounterFunc(prometheus.CounterOpts{Name: "receipt_gc_invalid_total", Help: "Malformed or oversized receipt encounters."}, func() float64 { return float64(s.ReceiptGCStats().Invalid) }),
		prometheus.NewCounterFunc(prometheus.CounterOpts{Name: "receipt_gc_failures_total", Help: "Failed receipt cleanup batches."}, func() float64 { return float64(s.ReceiptGCStats().Failures) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "receipt_gc_round_seconds", Help: "Wall time of the last completed receipt scan."}, func() float64 { return s.ReceiptGCStats().Round.Seconds() }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "receipt_gc_oldest_seconds", Help: "Maximum expiry lag in the last completed receipt scan."}, func() float64 { return s.ReceiptGCStats().Oldest.Seconds() }),
	)
}
