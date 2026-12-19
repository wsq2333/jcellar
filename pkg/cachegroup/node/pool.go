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

package node

import (
	"context"
	"errors"
	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
	"github.com/wsq2333/jcellar/pkg/cachegroup/auth"
	"net"
	"net/http"
	"sync"
	"time"
)

// Pool belongs to one mount. Each leased transport carries one HTTP/1.1
// request at a time, so policy validation precedes use of its idle session.
type Pool struct {
	policy *auth.Policy
	max    int
	mu     sync.Mutex
	slots  map[*slot]bool // true while leased
	ctx    context.Context
	stop   context.CancelFunc
}
type slot struct {
	member    cg.RoutingMember
	host      string
	tr        *http.Transport
	mu        sync.Mutex
	peer      auth.Peer
	connected bool
}

func NewPool(policy *auth.Policy, max int) (*Pool, error) {
	if policy == nil || max < 1 {
		return nil, cg.Invalid
	}
	ctx, stop := context.WithCancel(context.Background())
	return &Pool{policy: policy, max: max, slots: make(map[*slot]bool), ctx: ctx, stop: stop}, nil
}
func (p *Pool) Close() {
	p.stop()
	p.mu.Lock()
	defer p.mu.Unlock()
	for s := range p.slots {
		s.tr.CloseIdleConnections()
		delete(p.slots, s)
	}
}
func (p *Pool) borrow(m cg.RoutingMember, host string) (*slot, cg.Status) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.ctx.Err() != nil {
		return nil, cg.Canceled
	}
	var victim *slot
	for s, busy := range p.slots {
		if busy {
			continue
		}
		if s.member.NodeID == m.NodeID && s.member.Generation == m.Generation && s.member.Address == m.Address && s.host == host {
			s.mu.Lock()
			valid := s.connected && p.policy.CheckNode(s.peer, m.NodeID) == nil
			s.mu.Unlock()
			if valid {
				p.slots[s] = true
				return s, cg.OK
			}
			s.tr.CloseIdleConnections()
			delete(p.slots, s)
			continue
		}
		victim = s
	}
	if len(p.slots) >= p.max {
		if victim == nil {
			return nil, cg.Busy
		}
		victim.tr.CloseIdleConnections()
		delete(p.slots, victim)
	}
	s := &slot{member: m, host: host, tr: &http.Transport{DisableCompression: true, MaxResponseHeaderBytes: maxEnvelope, MaxConnsPerHost: 1, MaxIdleConnsPerHost: 1}}
	s.tr.DialTLSContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		stop := context.AfterFunc(p.ctx, cancel)
		defer stop()
		c, err := new(net.Dialer).DialContext(ctx, network, addr)
		if err != nil {
			return nil, errors.Join(cg.Unavailable, err)
		}
		secured, peer, err := p.policy.Connect(ctx, c, host, m.NodeID)
		if err != nil {
			c.Close()
			return nil, err
		}
		s.mu.Lock()
		s.peer = peer
		s.connected = true
		s.mu.Unlock()
		return secured, nil
	}
	p.slots[s] = true
	return s, cg.OK
}
func (p *Pool) Call(ctx context.Context, m cg.RoutingMember, r cg.Request) cg.Reply {
	host, _, err := net.SplitHostPort(m.Address)
	if err != nil || r.Deadline.IsZero() || r.Key.BlockLength > 16<<20 {
		return answer(cg.Invalid)
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(p.ctx, cancel)
	defer stop()
	s, st := p.borrow(m, host)
	if st != cg.OK {
		return answer(st)
	}
	reply := send(ctx, s.tr, m.Address, r)
	p.mu.Lock()
	switch reply.Status {
	case cg.Data, cg.Miss, cg.Accepted, cg.Resident, cg.Busy, cg.StaleRoute:
		if p.ctx.Err() == nil {
			p.slots[s] = false
			break
		}
		fallthrough
	default:
		delete(p.slots, s)
		s.tr.CloseIdleConnections()
	}
	p.mu.Unlock()
	return reply
}
