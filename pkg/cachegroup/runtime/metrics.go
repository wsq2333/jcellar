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
	"github.com/wsq2333/jcellar/pkg/cachegroup/rpc"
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

type nodeCollector struct {
	n          *node.Node
	fillActive *prometheus.Desc
	dramUsed   *prometheus.Desc
	fillTotal  *prometheus.Desc
	busyTotal  *prometheus.Desc
	pubFailed  *prometheus.Desc
}

func newNodeCollector(n *node.Node) *nodeCollector {
	return &nodeCollector{
		n:          n,
		fillActive: prometheus.NewDesc("cachegroup_fill_active", "Flights including publication.", nil, nil),
		dramUsed:   prometheus.NewDesc("cachegroup_dram_used_bytes", "Current L1 DRAM cache bytes.", nil, nil),
		fillTotal:  prometheus.NewDesc("cachegroup_fill_total", "Node cache events.", []string{"event"}, nil),
		busyTotal:  prometheus.NewDesc("cachegroup_busy_total", "Node and RPC Busy rejections by gate.", []string{"reason"}, nil),
		pubFailed:  prometheus.NewDesc("cachegroup_publish_failed_total", "Cache publish failures by reason.", []string{"reason"}, nil),
	}
}

func (c *nodeCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.fillActive
	ch <- c.dramUsed
	ch <- c.fillTotal
	ch <- c.busyTotal
	ch <- c.pubFailed
}

// Collect reads n.Stats() once per scrape so counters and totals share one
// consistent snapshot without repeatedly locking all DRAM shards.
func (c *nodeCollector) Collect(ch chan<- prometheus.Metric) {
	s := c.n.Stats()
	ch <- prometheus.MustNewConstMetric(c.fillActive, prometheus.GaugeValue, float64(c.n.Active()))
	ch <- prometheus.MustNewConstMetric(c.dramUsed, prometheus.GaugeValue, float64(s.DRAMUsedBytes))
	for _, ev := range []struct {
		label string
		val   uint64
	}{
		{"published", s.Published},
		{"publish_failed", s.PublishFailed},
		{"failed", s.LoadFailed},
		{"merged", s.Merged},
		{"corrupt", s.Corrupt},
		{"cached_bytes", s.CachedBytes},
		{"hits", s.CachedHits},
		{"misses", s.CachedMisses},
		{"l1_hits", s.L1Hits},
		{"l1_misses", s.L1Misses},
		{"l1_evictions", s.L1Evictions},
		{"l2_hits", s.L2Hits},
	} {
		ch <- prometheus.MustNewConstMetric(c.fillTotal, prometheus.CounterValue, float64(ev.val), ev.label)
	}
	for _, b := range []struct {
		reason string
		val    uint64
	}{
		{"max_requests", s.BusyMaxRequests},
		{"disk_reads", s.BusyDiskReads},
		{"max_waiters", s.BusyMaxWaiters},
		{"flight_canceled", s.BusyFlightCanceled},
		{"max_jobs", s.BusyMaxJobs},
		{"work_bytes", s.BusyWorkBytes},
		{"bg_jobs", s.BusyBgJobs},
		{"bg_bytes", s.BusyBgBytes},
		{"bg_disk", s.BusyBgDisk},
		{"server_streams", s.BusyServerStreams},
		{"server_inflight", s.BusyServerInFlight},
		{"assembly_bytes", s.BusyAssemblyBytes},
		{"server_write_queue", s.BusyServerWriteQueue},
	} {
		ch <- prometheus.MustNewConstMetric(c.busyTotal, prometheus.CounterValue, float64(b.val), b.reason)
	}
	for _, p := range []struct {
		reason string
		val    uint64
	}{
		{"enospc", s.PublishFailedENOSPC},
		{"canceled", s.PublishFailedCanceled},
		{"deadline", s.PublishFailedDeadline},
		{"other", s.PublishFailedOther},
	} {
		ch <- prometheus.MustNewConstMetric(c.pubFailed, prometheus.CounterValue, float64(p.val), p.reason)
	}
}

func nodeMetrics(registry *prometheus.Registry, n *node.Node) {
	registry.MustRegister(newNodeCollector(n))
}

func mountMetrics(reg prometheus.Registerer, q *client.Queue, t *cg.TopologySubscriber, muxPool *rpc.MuxPool) {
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
	if muxPool != nil {
		reg.MustRegister(
			prometheus.NewCounterFunc(prometheus.CounterOpts{Name: "busy_total", Help: "Client RPC Busy rejections by gate.", ConstLabels: prometheus.Labels{"reason": "mux_streams"}}, func() float64 { return float64(muxPool.BusyStreams()) }),
			prometheus.NewCounterFunc(prometheus.CounterOpts{Name: "busy_total", Help: "Client RPC Busy rejections by gate.", ConstLabels: prometheus.Labels{"reason": "client_write_queue"}}, func() float64 { return float64(muxPool.BusyWriteQueue()) }),
		)
	}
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
	o.recordCall(start, m, q, reply)
	return reply
}

func (o *observedRPC) CallInto(ctx context.Context, m cg.RoutingMember, q cg.Request, dst []byte) cg.Reply {
	start := time.Now()
	var reply cg.Reply
	if into, ok := o.RPC.(client.IntoRPC); ok {
		reply = into.CallInto(ctx, m, q, dst)
	} else {
		reply = o.RPC.Call(ctx, m, q)
	}
	o.recordCall(start, m, q, reply)
	return reply
}

func (o *observedRPC) recordCall(start time.Time, m cg.RoutingMember, q cg.Request, reply cg.Reply) {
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
