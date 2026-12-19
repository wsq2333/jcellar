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
	"time"

	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
	"github.com/wsq2333/jcellar/pkg/cachegroup/auth"
	"github.com/wsq2333/jcellar/pkg/cachegroup/node"
	meta "github.com/wsq2333/jcellar/pkg/adapter/juicefs"
)

// Probe deliberately has no direct-read capability, load queue or fallback.
type Probe struct {
	ctl      *controlClient
	pool     *node.Pool
	policy   *auth.Policy
	ring     *cg.RingView
	layout   cg.VolumeLayout
	snapshot cg.TopologySnapshot
}

func (c Config) NewProbe(ctx context.Context, f *meta.Format) (*Probe, error) {
	if c.OSSFile != "" {
		return nil, cg.Denied
	}
	k, err := c.credentials()
	if err != nil {
		return nil, err
	}
	p, layout, err := c.policy(k, auth.Mount, f, nil)
	if err != nil {
		return nil, err
	}
	ctl, err := c.control(k)
	if err != nil {
		return nil, err
	}
	probe := &Probe{ctl: ctl, policy: p, layout: layout}
	if probe.pool, err = node.NewPool(p, 16); err != nil {
		return nil, err
	}
	s, err := ctl.Fetch(ctx, c.Group, 0)
	if err != nil {
		probe.Close()
		return nil, err
	}
	v, status := (cg.SnapshotView{}).Update(s, c.Group, cg.RingSpecV1)
	if status != cg.OK {
		probe.Close()
		return nil, status
	}
	if probe.ring, status = cg.BuildRing(v); status != cg.OK {
		probe.Close()
		return nil, status
	}
	probe.snapshot = v.Snapshot()
	return probe, nil
}

func (p *Probe) Close()                  { p.policy.Revoke(); p.pool.Close(); p.ctl.http.CloseIdleConnections() }
func (p *Probe) Layout() cg.VolumeLayout { return p.layout }
func (p *Probe) Revision() uint64        { return p.ring.Revision() }
func (p *Probe) Confirm(ctx context.Context) error {
	s, err := p.ctl.Fetch(ctx, p.ring.GroupID(), p.Revision())
	if err != nil {
		return err
	}
	if s.Revision != p.Revision() {
		return cg.SnapshotConflict
	}
	old, _ := (cg.SnapshotView{}).Update(p.snapshot, p.ring.GroupID(), cg.RingSpecV1)
	_, status := old.Update(s, p.ring.GroupID(), cg.RingSpecV1)
	if status != cg.OK {
		return status
	}
	return nil
}

func (p *Probe) Inspect(ctx context.Context, key cg.BlockKey, candidate *cg.RoutingMember) (string, cg.Status) {
	m, ok := p.ring.Owner(key)
	if candidate != nil {
		m = *candidate
	} else if !ok {
		return "", cg.StaleRoute
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	deadline, _ := ctx.Deadline()
	q := cg.Request{Major: cg.ProtocolMajor, Operation: cg.ReadCached, GroupID: p.ring.GroupID(), SeenRevision: p.Revision(), Key: key, Range: cg.BlockRange{Length: 1}, Deadline: deadline}
	if status := q.Validate(p.ring.GroupID(), p.layout, time.Now()); status != cg.OK {
		return m.NodeID, status
	}
	_, st := q.Result(p.pool.Call(ctx, m, q))
	return m.NodeID, st
}
