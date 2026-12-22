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
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"time"

	"github.com/google/uuid"
	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
	"github.com/wsq2333/jcellar/pkg/cachegroup/auth"
	"github.com/wsq2333/jcellar/pkg/cachegroup/mds"
	"github.com/wsq2333/jcellar/pkg/cachegroup/node"
)

type LifecycleConfig struct {
	Probe        cg.BlockKey
	GraceSeconds int
}

type memberState struct {
	Generation, Seq, Revision uint64
	State                     cg.MemberState
}

type drainMarker struct {
	Group, ID string
	Request   heartbeat
}

type adminCommand struct {
	Action     string
	Generation uint64
}

type adminCall struct {
	adminCommand
	reply chan AdminStatus
}

type AdminStatus struct {
	Generation   uint64
	Phase, Error string
}

func socketPath(root string) string { return filepath.Join(root, ".cachegroup-admin", "control.sock") }
func markerPath(root string) string { return filepath.Join(root, "juicefs-cachegroup-drain") }

func (c Config) NodeCommand(ctx context.Context, action string, generation uint64) (AdminStatus, error) {
	var result AdminStatus
	d := net.Dialer{Timeout: time.Second}
	conn, err := d.DialContext(ctx, "unix", socketPath(c.nodeStateDir()))
	if err != nil {
		return result, err
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(8 * time.Second))
	if err = json.NewEncoder(conn).Encode(adminCommand{action, generation}); err == nil {
		err = json.NewDecoder(io.LimitReader(conn, 4096)).Decode(&result)
	}
	if err == nil && result.Error != "" {
		err = errors.New(result.Error)
	}
	return result, err
}

func localAdmin(ctx context.Context, root string, commands chan<- adminCall) error {
	path := socketPath(root)
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	if st, e := os.Lstat(dir); e != nil || !st.IsDir() || st.Mode().Perm()&0077 != 0 {
		return cg.Denied
	}
	// The caller holds the exclusive disk lock. Only remove a stale socket.
	if st, e := os.Lstat(path); e == nil {
		if st.Mode()&os.ModeSocket == 0 {
			return cg.Invalid
		}
		if err := os.Remove(path); err != nil {
			return err
		}
	}
	l, err := net.Listen("unix", path)
	if err != nil {
		return err
	}
	defer l.Close()
	stop := context.AfterFunc(ctx, func() { _ = l.Close() })
	defer stop()
	for {
		conn, err := l.Accept()
		if err != nil {
			return err
		}
		_ = conn.SetDeadline(time.Now().Add(6 * time.Second))
		call := adminCall{reply: make(chan AdminStatus, 1)}
		if json.NewDecoder(io.LimitReader(conn, 1024)).Decode(&call.adminCommand) == nil {
			select {
			case commands <- call:
				select {
				case reply := <-call.reply:
					_ = json.NewEncoder(conn).Encode(reply)
				case <-ctx.Done():
				}
			case <-ctx.Done():
			}
		}
		_ = conn.Close()
	}
}

func (c *controlClient) own(ctx context.Context, mutation *heartbeat) (memberState, error) {
	var out memberState
	attempt, cancel := context.WithTimeout(ctx, nodeRequestTimeout)
	defer cancel()
	path, method := "/v1/member/self?group="+url.QueryEscape(c.group), "GET"
	var body io.Reader
	if mutation != nil {
		data, err := json.Marshal(mutation)
		if err != nil {
			return out, err
		}
		body = bytes.NewReader(data)
		path, method = "/v1/member/lifecycle", "POST"
	}
	req, err := http.NewRequestWithContext(attempt, method, c.url+path, body)
	if err != nil {
		return out, err
	}
	res, err := c.http.Do(req)
	if err != nil {
		return out, err
	}
	defer res.Body.Close()
	switch res.StatusCode {
	case 200:
	case 403:
		return out, cg.Denied
	case 409:
		return out, mds.ErrConflict
	case 410:
		return out, mds.ErrExpired
	case 404, 400:
		return out, cg.Unsupported
	default:
		return out, cg.Unavailable
	}
	err = json.NewDecoder(io.LimitReader(res.Body, 4096)).Decode(&out)
	if err == nil && out.Revision == 0 {
		err = cg.Invalid
	}
	if mutation != nil {
		out.Generation = mutation.Generation
	}
	return out, err
}

func (c Config) diskCheck() error {
	f, err := os.CreateTemp(c.nodeStateDir(), ".preflight-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	defer f.Close()
	nonce := uuid.NewString()
	if _, err = f.WriteString(nonce); err != nil {
		return err
	}
	if err = f.Sync(); err != nil {
		return err
	}
	data, err := os.ReadFile(f.Name())
	if err != nil {
		return err
	}
	if string(data) != nonce {
		return cg.Corrupt
	}
	return nil
}

func (c Config) persistDrain(h heartbeat) error {
	dir := c.nodeStateDir()
	f, err := os.CreateTemp(dir, ".drain-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	err = json.NewEncoder(f).Encode(drainMarker{c.Group, c.ID, h})
	if err == nil {
		err = f.Sync()
	}
	if e := f.Close(); err == nil {
		err = e
	}
	if err != nil {
		return err
	}
	if err = os.Rename(f.Name(), markerPath(dir)); err != nil {
		return err
	}
	return syncRoot(dir)
}

func syncRoot(root string) error {
	d, err := os.Open(root)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func (c Config) runLifecycle(ctx context.Context, ctl *controlClient, p *auth.Policy, n *node.Node, gen uint64, resume *heartbeat, commands <-chan adminCall) error {
	grace := c.Lifecycle.GraceSeconds
	if grace == 0 {
		grace = 30
	}
	if grace < 27 || grace > 3600 {
		return cg.Invalid
	}
	if resume == nil {
		if err := c.diskCheck(); err != nil {
			return err
		}
		probe, cancel := context.WithTimeout(ctx, 10*time.Second)
		err := p.ProbeBlock(probe, c.Group, c.Lifecycle.Probe)
		cancel()
		if err != nil {
			return err
		}
	}
	status := AdminStatus{Generation: gen, Phase: "registering"}
	request := func(op mds.Operation) heartbeat {
		return heartbeat{Group: c.Group, Generation: gen, Operation: op, RequestID: uuid.NewString(), Deadline: time.Now().Add(nodeOperationWindow)}
	}
	h := request(mds.Register)
	var seq uint64
	var graceEnd, renewAt, readyBy time.Time
	var drained chan struct{}
	if resume != nil {
		h = *resume
		status.Phase = "recovering"
	}
	// A single owner orders mutations, local commands and renewals.
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case command := <-commands:
			result := status
			switch {
			case command.Action == "status":
			case command.Generation != gen:
				result.Error = "generation mismatch"
			case command.Action == "ready" && status.Phase == "joining":
				h = request(mds.MarkReady)
				status.Phase = "publishing"
				result = status
			case command.Action == "ready" && (status.Phase == "ready" || status.Phase == "publishing"):
			case command.Action == "drain" && status.Phase == "ready":
				h = request(mds.Drain)
				if err := c.persistDrain(h); err != nil {
					return err
				}
				status.Phase = "draining"
				result = status
			case command.Action == "drain" && (status.Phase == "draining" || status.Phase == "grace" || status.Phase == "waiting" || status.Phase == "removing" || status.Phase == "removed"):
			case command.Action == "reset" && status.Phase == "removed":
				state, e := ctl.own(ctx, nil)
				if e != nil || state.Generation != gen || state.State != cg.Removed {
					result.Error = "removal not confirmed"
					break
				}
				if e = os.Remove(markerPath(c.nodeStateDir())); e != nil {
					return e
				}
				if e = syncRoot(c.nodeStateDir()); e != nil {
					return e
				}
				status.Phase = "restart-required"
				result = status
			default:
				result.Error = "action not allowed in current phase"
			}
			command.reply <- result
			continue
		case <-tick.C:
		}
		if status.Phase == "removed" || status.Phase == "restart-required" {
			continue
		}
		if status.Phase == "recovering" {
			current, e := ctl.own(ctx, nil)
			if e != nil {
				status.Error = e.Error()
				continue
			}
			if current.Generation != gen {
				return mds.ErrConflict
			}
			seq = current.Seq
			status.Error = ""
			switch current.State {
			case cg.Removed:
				n.WaitDrained()
				status.Phase = "removed"
				continue
			case cg.Draining:
				status.Phase = "grace"
				graceEnd = time.Now().Add(time.Duration(grace) * time.Second)
			case cg.Ready:
				if h.Operation != mds.Drain {
					return mds.ErrConflict
				}
				status.Phase = "draining"
			default:
				return mds.ErrConflict
			}
		}
		if status.Phase == "registering" || status.Phase == "publishing" {
			if !time.Now().Before(h.Deadline) {
				return cg.Deadline
			}
			a, cancel := context.WithTimeout(ctx, nodeRequestTimeout)
			err := ctl.send(a, h)
			cancel()
			if errors.Is(err, cg.Denied) || errors.Is(err, mds.ErrConflict) {
				return err
			}
			if err == nil {
				if h.Operation == mds.Register {
					status.Phase = "joining"
					readyBy = time.Now().Add(2 * time.Minute)
				} else {
					status.Phase = "ready"
				}
			}
			if status.Phase == "registering" {
				continue
			}
		}
		if status.Phase == "joining" && time.Now().After(readyBy) {
			return cg.Deadline
		}
		if status.Phase == "grace" && !time.Now().Before(graceEnd) {
			drained = make(chan struct{})
			go func() { n.WaitDrained(); close(drained) }()
			status.Phase = "waiting"
		}
		if status.Phase == "waiting" {
			select {
			case <-drained:
				if h.Operation != mds.Remove {
					h = request(mds.Remove)
					if err := c.persistDrain(h); err != nil {
						return err
					}
				}
				status.Phase = "removing"
			default:
				if time.Since(graceEnd) > 15*time.Second {
					status.Error = "outstanding RPC or disk operation"
				}
			}
		}
		if status.Phase == "draining" || status.Phase == "removing" {
			if !time.Now().Before(h.Deadline) {
				current, e := ctl.own(ctx, nil)
				if e != nil {
					status.Error = e.Error()
					continue
				}
				if current.Generation != gen {
					return mds.ErrConflict
				}
				if current.State == cg.Removed {
					n.WaitDrained()
					status.Phase = "removed"
					status.Error = ""
					continue
				}
				h = request(h.Operation)
				if err := c.persistDrain(h); err != nil {
					return err
				}
			}
			state, e := ctl.own(ctx, &h)
			if e != nil {
				status.Error = e.Error()
				if errors.Is(e, cg.Denied) || errors.Is(e, cg.Unsupported) || errors.Is(e, mds.ErrConflict) {
					return fmt.Errorf("lifecycle: %w", e)
				}
			} else {
				status.Error = ""
				switch {
				case h.Operation == mds.Drain && state.State == cg.Draining:
					status.Phase = "grace"
					graceEnd = time.Now().Add(time.Duration(grace) * time.Second)
				case h.Operation == mds.Remove && state.State == cg.Removed:
					status.Phase = "removed"
					continue
				default:
					return cg.Invalid
				}
			}
		}
		if status.Phase != "removing" && time.Now().After(renewAt) {
			seq++
			a, stop := context.WithTimeout(ctx, nodeRequestTimeout)
			e := ctl.send(a, heartbeat{Group: c.Group, Generation: gen, Seq: seq, Operation: "renew"})
			stop()
			if errors.Is(e, cg.Denied) || errors.Is(e, mds.ErrConflict) {
				return e
			}
			renewAt = time.Now().Add(nodeHeartbeatInterval)
		}
	}
}
