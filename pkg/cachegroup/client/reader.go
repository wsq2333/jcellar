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

// Package client implements the foreground read path for one remote-cache mount.
package client

import (
	"context"
	"errors"
	"io"
	"math/rand/v2"
	"time"

	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
)

const (
	cacheBusyBackoffMin = 10 * time.Millisecond
	cacheBusyBackoffMax = 25 * time.Millisecond
	busyBackoffMin      = 50 * time.Millisecond
	busyBackoffMax      = 100 * time.Millisecond
)

func waitBackoff(ctx context.Context, deadline time.Time, low, high time.Duration) (bool, error) {
	wait := low + time.Duration(rand.Int64N(int64(high-low)+1))
	if time.Until(deadline) <= wait {
		return false, nil
	}
	t := time.NewTimer(wait)
	select {
	case <-ctx.Done():
		t.Stop()
		return false, ctx.Err()
	case <-t.C:
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	return true, nil
}

type Topology interface {
	Current() *cg.RingView
	Refresh(context.Context) error
}
type RPC interface {
	Call(context.Context, cg.RoutingMember, cg.Request) cg.Reply
}

// IntoRPC is an optional extension implemented by transports that can receive
// response bytes directly into a caller-owned slice without an extra copy.
// On non-Data returns dst may hold unverified partial bytes; callers must
// ignore them.
type IntoRPC interface {
	CallInto(context.Context, cg.RoutingMember, cg.Request, []byte) cg.Reply
}
type Direct interface {
	ReadDirect(context.Context, cg.Request) ([]byte, error)
}
type Submitter interface{ TrySubmit(cg.BlockKey) bool }

// ColdReadPolicy selects how Reader serves a cache miss.
const (
	ColdReadDirectFirst = "direct_first" // default: mount reads source directly and submits background load
	ColdReadOwnerPull   = "owner_pull"   // owner single-flights full block via ReadThrough (~1.0x source GETs)
)

type Reader struct {
	Group            string
	Layout           cg.VolumeLayout
	Topology         Topology
	RPC              RPC
	Direct           Direct
	Loads            Submitter
	Timeout, Attempt time.Duration
	ColdReadPolicy   string // "" or "direct_first" (default) | "owner_pull"
}

// ReadMapping fills dst from an already authorized, resolved file extent.
// Partial results carry their exact byte count and the first terminal error.
// On error dst[n:] may contain unverified partial bytes; callers must only read dst[:n].
func (r *Reader) ReadMapping(ctx context.Context, m cg.SliceMapping, off uint32, dst []byte) (int, error) {
	if r.Timeout <= 0 || r.Attempt <= 0 || r.Attempt >= r.Timeout || r.Topology == nil || r.RPC == nil || r.Group == "" || uint64(len(dst)) > 1<<32-1 {
		return 0, cg.Invalid
	}
	if r.ColdReadPolicy != "" && r.ColdReadPolicy != ColdReadDirectFirst && r.ColdReadPolicy != ColdReadOwnerPull {
		return 0, cg.Invalid
	}
	ctx, cancel := context.WithTimeout(ctx, r.Timeout)
	defer cancel()
	for n := 0; n < len(dst); {
		if err := ctx.Err(); err != nil {
			return n, err
		}
		k, span, err := m.Next(r.Layout, off, uint32(len(dst)-n))
		if err != nil {
			return n, err
		}
		if span.Length == 0 {
			return n, io.EOF
		}
		part := dst[n : n+int(span.Length)]
		if k.SliceID == 0 {
			clear(part)
		} else {
			data, err := r.readInto(ctx, k, span, part)
			if err != nil {
				return n, err
			}
			if !sameBacking(data, part) {
				copy(part, data)
			}
		}
		off += span.Length
		n += int(span.Length)
		if n == len(dst) {
			return n, nil
		}
	}
	return 0, nil
}
func (r *Reader) route(k cg.BlockKey, failed *cg.RoutingMember) (cg.RoutingMember, uint64, bool) {
	v := r.Topology.Current()
	if v == nil || v.GroupID() != r.Group {
		return cg.RoutingMember{}, 0, false
	}
	if failed != nil {
		m, ok := v.Reselect(k, *failed)
		return m, v.Revision(), ok
	}
	m, ok := v.Owner(k)
	return m, v.Revision(), ok
}
func sameBacking(a, b []byte) bool {
	return len(a) > 0 && len(b) > 0 && &a[0] == &b[0]
}

func (r *Reader) callRPC(ctx context.Context, m cg.RoutingMember, q cg.Request, dst []byte) cg.Reply {
	if dst != nil {
		if into, ok := r.RPC.(IntoRPC); ok {
			return into.CallInto(ctx, m, q, dst)
		}
	}
	return r.RPC.Call(ctx, m, q)
}

func (r *Reader) attemptInto(ctx context.Context, m cg.RoutingMember, q cg.Request, dst []byte) ([]byte, cg.Status) {
	deadline, _ := ctx.Deadline()
	c, stop := context.WithTimeout(ctx, min(r.Attempt, time.Until(deadline)/2))
	defer stop()
	q.Deadline, _ = c.Deadline()
	data, st := q.Result(r.callRPC(c, m, q, dst))
	if st == cg.Deadline && ctx.Err() == nil {
		return nil, cg.Unavailable
	}
	return data, st
}
func (r *Reader) readInto(ctx context.Context, k cg.BlockKey, span cg.BlockRange, dst []byte) ([]byte, error) {
	deadline, _ := ctx.Deadline()
	m, rev, ok := r.route(k, nil)
	q := cg.Request{Major: cg.ProtocolMajor, Operation: cg.ReadCached, GroupID: r.Group, Key: k, Range: span, Deadline: deadline, SeenRevision: rev}
	st := cg.Miss
	if ok {
		var data []byte
		data, st = r.attemptInto(ctx, m, q, dst)
		if st == cg.Denied {
			return nil, cg.Denied
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if st == cg.Data {
			return data, nil
		}
		if st == cg.Busy && r.Direct == nil && r.ColdReadPolicy == ColdReadOwnerPull {
			waited, err := waitBackoff(ctx, deadline, cacheBusyBackoffMin, cacheBusyBackoffMax)
			if err != nil {
				return nil, err
			}
			if !waited {
				return nil, cg.Busy
			}
			data, st = r.attemptInto(ctx, m, q, dst)
			if st == cg.Denied {
				return nil, cg.Denied
			}
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if st == cg.Data {
				return data, nil
			}
			if st != cg.Miss && st != cg.Corrupt {
				return nil, st
			}
		} else if cg.AfterCacheRead(st, r.Direct != nil, false) == cg.ReselectNode {
			c, stop := context.WithTimeout(ctx, min(r.Attempt, time.Until(deadline)/2))
			err := r.Topology.Refresh(c)
			stop()
			if errors.Is(err, cg.Denied) {
				return nil, cg.Denied
			}
			// A transient refresh failure leaves Current at the last valid ring.
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			if monitor, ok := r.RPC.(interface{ Reselect() }); ok {
				monitor.Reselect()
			}
			m, q.SeenRevision, ok = r.route(k, &m)
			if ok {
				data, st = r.attemptInto(ctx, m, q, dst)
				if st == cg.Denied {
					return nil, cg.Denied
				}
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				if st == cg.Data {
					return data, nil
				}
				// Only a responsive cache miss or corrupt block can use this node as backup.
				ok = st == cg.Miss || st == cg.Corrupt
			}
		}
	}
	if st == cg.Denied {
		return nil, cg.Denied
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if r.ColdReadPolicy == ColdReadOwnerPull {
		return r.readOwnerPull(ctx, m, q, ok, st, deadline, dst)
	}
	action := cg.AfterCacheRead(st, r.Direct != nil, true)
	if action == cg.ReadSource {
		// Keep the original deadline on q for ReadThrough.
		directCtx := ctx
		req := q
		if ok {
			var stop context.CancelFunc
			directCtx, stop = context.WithTimeout(ctx, min(r.Attempt, time.Until(deadline)/2))
			defer stop()
			req.Deadline, _ = directCtx.Deadline()
		}
		data, err := r.Direct.ReadDirect(directCtx, req)
		if err == nil {
			if _, status := q.Result(cg.Reply{Status: cg.Data, Bytes: data}); status != cg.Data {
				return nil, status
			}
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			if r.Loads != nil {
				r.Loads.TrySubmit(k)
			}
			return data, nil
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		// Only the direct attempt timed out. A parent timeout is terminal.
		if directCtx.Err() == context.DeadlineExceeded &&
			(errors.Is(err, context.DeadlineExceeded) || errors.Is(err, cg.Deadline)) {
			err = cg.Unavailable
		}
		var sourceStatus cg.Status
		if !errors.As(err, &sourceStatus) || cg.AfterSourceRead(sourceStatus) != cg.UseReadThrough {
			return nil, err
		}
		action = cg.UseReadThrough
	}
	if action != cg.UseReadThrough {
		return nil, st
	}
	if !ok {
		return nil, cg.Unavailable
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	q.Operation = cg.ReadThrough
	data, status := q.Result(r.callRPC(ctx, m, q, dst))
	if status != cg.Data {
		return nil, status
	}
	return data, nil
}

// readOwnerPull sends cold misses to the healthy owner via ReadThrough so
// sequential range reads coalesce into a single source GET. With Direct, non-Denied
// owner failures fall back to Direct (without submitting background Loads).
// Without Direct, a transient Busy retries the same owner once after a bounded
// cancelable backoff within the original deadline.
func (r *Reader) readOwnerPull(ctx context.Context, m cg.RoutingMember, q cg.Request, ok bool, cacheStatus cg.Status, deadline time.Time, dst []byte) ([]byte, error) {
	if cacheStatus == cg.Denied {
		return nil, cg.Denied
	}
	fallbackStatus := cacheStatus
	if !ok {
		fallbackStatus = cg.Unavailable
	} else if r.Direct != nil && cacheStatus == cg.Busy {
		// Owner just rejected ReadCached as Busy; go straight to Direct instead
		// of piling a ReadThrough onto the saturated owner.
		fallbackStatus = cg.Busy
	} else {
		rtReq := q
		rtReq.Operation = cg.ReadThrough
		var data []byte
		var rtStatus cg.Status
		if r.Direct != nil {
			data, rtStatus = r.attemptInto(ctx, m, rtReq, dst)
		} else {
			rtReq.Deadline = deadline
			data, rtStatus = rtReq.Result(r.callRPC(ctx, m, rtReq, dst))
		}
		if rtStatus == cg.Denied {
			return nil, cg.Denied
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if rtStatus == cg.Data {
			return data, nil
		}
		if r.Direct == nil && rtStatus == cg.Busy {
			waited, err := waitBackoff(ctx, deadline, busyBackoffMin, busyBackoffMax)
			if err != nil {
				return nil, err
			}
			if !waited {
				return nil, cg.Busy
			}
			rtReq.Deadline = deadline
			data, rtStatus = rtReq.Result(r.callRPC(ctx, m, rtReq, dst))
			if rtStatus == cg.Denied {
				return nil, cg.Denied
			}
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if rtStatus == cg.Data {
				return data, nil
			}
			return nil, rtStatus
		}
		if rtStatus != cg.Unavailable && rtStatus != cg.Busy && rtStatus != cg.StaleRoute {
			return nil, rtStatus
		}
		fallbackStatus = rtStatus
	}
	if r.Direct == nil {
		return nil, fallbackStatus
	}
	// auth.Policy.ReadDirect requires Operation == ReadCached.
	directReq := q
	directReq.Operation = cg.ReadCached
	directReq.Deadline = deadline
	data, err := r.Direct.ReadDirect(ctx, directReq)
	if err != nil {
		return nil, err
	}
	if _, status := directReq.Result(cg.Reply{Status: cg.Data, Bytes: data}); status != cg.Data {
		return nil, status
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return data, nil
}
