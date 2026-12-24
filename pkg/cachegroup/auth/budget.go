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

package auth

import (
	"context"
	"errors"
	"io"
	"os"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
	"golang.org/x/time/rate"
)

const (
	MaxDirectInFlight  = 4096
	MaxThroughInFlight = 512
	MaxLoadInFlight    = 256
)

type SourceLimit struct {
	MaxInFlight                int
	BytesPerSecond, BurstBytes int64
}

type SourceLimits struct{ Direct, Through, Load *SourceLimit }

type sourceBudget struct {
	slots        chan struct{}
	limiter      *rate.Limiter
	active, peak atomic.Int64
}

type sourceCounters struct {
	gets, bytes prometheus.Counter
	outcomes    *prometheus.CounterVec
	waits       *prometheus.HistogramVec
}

type sourcePath struct {
	*sourceBudget
	sourceCounters
}

// BindSource is called once before publishing the immutable volume binding.
// The probe draws on the through budget but never counts as a training GET.
func (s *ReadOnlySource) BindSource(limits *SourceLimits, reg prometheus.Registerer) error {
	if s.paths != nil {
		return cg.Invalid
	}
	var cfg SourceLimits
	if limits != nil {
		cfg = *limits
	}
	s.paths = make(map[string]*sourcePath)
	add := func(name string, limit *SourceLimit, max int, shared *sourceBudget) error {
		b := shared
		if b == nil {
			b = &sourceBudget{}
			if limits != nil {
				if limit == nil || limit.MaxInFlight < 1 || limit.MaxInFlight > max || limit.BytesPerSecond < 1 || limit.BytesPerSecond > 1<<50 || limit.BurstBytes < 1 || limit.BurstBytes > 1<<30 {
					return cg.Invalid
				}
				b.slots = make(chan struct{}, limit.MaxInFlight)
				b.limiter = rate.NewLimiter(rate.Limit(limit.BytesPerSecond), int(limit.BurstBytes))
			}
		}
		p := &sourcePath{sourceBudget: b}
		if reg != nil {
			r := prometheus.WrapRegistererWith(prometheus.Labels{"path": name}, reg)
			p.gets = prometheus.NewCounter(prometheus.CounterOpts{Name: "source_gets_total", Help: "Object GET attempts."})
			p.bytes = prometheus.NewCounter(prometheus.CounterOpts{Name: "source_bytes_total", Help: "Encoded bytes consumed."})
			p.outcomes = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "source_outcomes_total", Help: "Outcome including admission failure."}, []string{"result"})
			p.waits = prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "source_wait_seconds", Help: "Time waiting for admission or bandwidth."}, []string{"kind"})
			r.MustRegister(p.gets, p.bytes, p.outcomes, p.waits)
			if shared == nil {
				r.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "source_inflight", Help: "Active source reservations."}, func() float64 { return float64(b.active.Load()) }),
					prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "source_peak", Help: "Maximum simultaneous reservations."}, func() float64 { return float64(b.peak.Load()) }))
				if limit != nil {
					for key, v := range map[string]float64{"inflight_limit": float64(limit.MaxInFlight), "bytes_per_second": float64(limit.BytesPerSecond), "burst_bytes": float64(limit.BurstBytes)} {
						r.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "source_" + key, Help: "Configured source budget."}, func() float64 { return v }))
					}
				}
			}
		}
		s.paths[name] = p
		return nil
	}
	if s.identity.Role == Mount {
		if cfg.Through != nil || cfg.Load != nil {
			return cg.Invalid
		}
		return add("direct", cfg.Direct, MaxDirectInFlight, nil)
	}
	if cfg.Direct != nil {
		return cg.Invalid
	}
	if err := add("through", cfg.Through, MaxThroughInFlight, nil); err != nil {
		return err
	}
	if err := add("load", cfg.Load, MaxLoadInFlight, nil); err != nil {
		return err
	}
	return add("probe", nil, 0, s.paths["through"].sourceBudget)
}

func (p *sourcePath) admit(ctx context.Context) error {
	if p == nil {
		return ctx.Err()
	}
	if p.slots != nil {
		start := time.Now()
		defer func() {
			if p.waits != nil {
				p.waits.WithLabelValues("slot").Observe(time.Since(start).Seconds())
			}
		}()
		select {
		case p.slots <- struct{}{}:
		case <-ctx.Done():
			if p.outcomes != nil {
				p.outcomes.WithLabelValues("not_admitted").Inc()
			}
			return ctx.Err()
		}
	}
	n := p.active.Add(1)
	for peak := p.peak.Load(); n > peak; peak = p.peak.Load() {
		if p.peak.CompareAndSwap(peak, n) {
			break
		}
	}
	return nil
}

func sourceOutcome(err error) string {
	switch {
	case err == nil:
		return "ok"
	case errors.Is(err, context.Canceled), errors.Is(err, cg.Canceled):
		return "canceled"
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, cg.Deadline):
		return "deadline"
	case errors.Is(err, os.ErrNotExist):
		return "not_found"
	case errors.Is(err, cg.Denied):
		return "denied"
	case errors.Is(err, cg.Unavailable):
		return "unavailable"
	default:
		return "error"
	}
}

func (p *sourcePath) finish(err error) {
	if p == nil {
		return
	}
	p.active.Add(-1)
	if p.slots != nil {
		<-p.slots
	}
	if p.outcomes != nil {
		p.outcomes.WithLabelValues(sourceOutcome(err)).Inc()
	}
}

type sourceReader struct {
	ctx       context.Context
	body      io.Reader
	path      *sourcePath
	remaining int64
}

func (r *sourceReader) Read(buf []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	if r.remaining > 0 && int64(len(buf)) > r.remaining {
		buf = buf[:r.remaining]
	}
	if r.remaining == 0 && len(buf) > 1 {
		buf = buf[:1]
	}
	if l := r.path.limiter; l != nil {
		buf = buf[:min(len(buf), 64<<10, l.Burst())]
		start := time.Now()
		err := l.WaitN(r.ctx, len(buf))
		// WaitN may predict a missed deadline before the parent timer fires.
		if err != nil && r.ctx.Err() == nil {
			<-r.ctx.Done()
		}
		if r.path.waits != nil {
			r.path.waits.WithLabelValues("bytes").Observe(time.Since(start).Seconds())
		}
		if err != nil {
			return 0, r.ctx.Err()
		}
	}
	n, err := r.body.Read(buf)
	if r.remaining >= 0 {
		r.remaining -= int64(n)
	}
	if r.path.sourceCounters.bytes != nil {
		r.path.sourceCounters.bytes.Add(float64(n))
	}
	return n, err
}

type pathKey struct{}

func meteredBody(ctx context.Context, body io.ReadCloser, length int64) io.ReadCloser {
	p, _ := ctx.Value(pathKey{}).(*sourcePath)
	if p == nil {
		return body
	}
	return struct {
		io.Reader
		io.Closer
	}{&sourceReader{ctx, body, p, length}, body}
}

func recordGet(ctx context.Context) {
	if p, _ := ctx.Value(pathKey{}).(*sourcePath); p != nil && p.gets != nil {
		p.gets.Inc()
	}
}

// check is evaluated after waiting for capacity, before any object call.
func (p *Policy) withSource(ctx context.Context, s *state, b VolumeBinding, path string, r cg.Request, check func(time.Time) bool, meter *SourceRead) (data []byte, err error) {
	ctx, cancel := context.WithDeadline(ctx, r.Deadline)
	defer cancel()
	gate := b.Source.paths[path]
	if err = gate.admit(ctx); err != nil {
		return nil, err
	}
	defer func() { gate.finish(err) }()
	now := p.now()
	if p.current.Load() != s || !now.Before(s.expiry) || (!b.Source.expires.IsZero() && !now.Before(b.Source.expires)) || (check != nil && !check(now)) {
		return nil, cg.Denied
	}
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	if gate != nil {
		ctx = context.WithValue(ctx, pathKey{}, gate)
	}
	if path == "direct" {
		data, err = b.direct(ctx, r, now)
	} else {
		data, err = b.readBlock(ctx, r, now, meter)
	}
	if err == nil && p.current.Load() != s {
		return nil, cg.Denied
	}
	return data, err
}

// ProbeBlock accepts only a block reference from the trusted local node config.
func (p *Policy) ProbeBlock(ctx context.Context, group string, key cg.BlockKey) error {
	s := p.current.Load()
	if s == nil || s.self.Role != Node {
		return cg.Denied
	}
	b, ok := s.volumes[key.VolumeUUID]
	if !ok || b.Source == nil {
		return cg.Denied
	}
	deadline, _ := ctx.Deadline()
	r := cg.Request{Major: cg.ProtocolMajor, GroupID: group, Key: key, Operation: cg.SubmitLoad, Deadline: deadline}
	if st := r.Validate(group, b.Layout, p.now()); st != cg.OK {
		return st
	}
	_, err := p.withSource(ctx, s, b, "probe", r, nil, nil)
	return err
}
