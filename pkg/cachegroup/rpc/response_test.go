/*
 * Copyright 2026 jcellar contributors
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

package rpc

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
	"github.com/wsq2333/jcellar/pkg/cachegroup/auth"
	"github.com/wsq2333/jcellar/pkg/cachegroup/client"
)

func TestResponseValidation(t *testing.T) {
	type part struct {
		op     Op
		status uint16
		body   string
	}
	data := part{OpReadCached, WireData, "ab"}
	for _, tc := range []struct {
		name  string
		parts []part
		want  cg.Status
	}{
		{"op", []part{{OpReadThrough, WireData, "abcd"}}, cg.Invalid},
		{"mixed", []part{{OpReadCached, WireMiss, ""}, {OpReadCached, WireData, "abcd"}}, cg.Invalid},
		{"denied", []part{{OpReadCached, WireDenied, ""}, {OpReadCached, WireData, "abcd"}}, cg.Denied},
		{"denied-op", []part{{OpReadThrough, WireDenied, ""}}, cg.Denied},
		{"denied-after-data", []part{data, {OpReadCached, WireDenied, ""}}, cg.Denied},
		{"short", []part{data}, cg.Corrupt},
		{"overflow", []part{data, {OpReadCached, WireData, "cde"}}, cg.Corrupt},
		{"unexpected", []part{{OpReadCached, WireMiss, "data"}}, cg.Invalid},
		{"valid", []part{data, data}, cg.Data},
	} {
		for _, into := range []bool{false, true} {
			name := "Call/"
			if into {
				name = "CallInto/"
			}
			t.Run(name+tc.name, func(t *testing.T) {
				a, b := net.Pipe()
				defer b.Close()
				_ = b.SetDeadline(time.Now().Add(time.Second))
				p := &MuxPool{cfg: MuxPoolConfig{}.withDefaults()}
				c := newMuxConn(p, connKey{}, a, auth.Peer{})
				defer func() { c.fail(cg.Canceled); <-c.done }()
				ps := &pendingStream{op: OpReadCached, expected: 4, done: make(chan struct{})}
				if into {
					ps.dst = make([]byte, 4)
				}
				c.mu.Lock()
				c.pending[1] = ps
				c.inFlight.Add(1)
				c.mu.Unlock()
				for i, f := range tc.parts {
					h := FrameHeader{Op: f.op, Status: f.status, StreamID: 1, BodyLen: uint32(len(f.body))}
					if i == len(tc.parts)-1 {
						h.Flags = FlagEndStream
					}
					var buf [HeaderSize]byte
					h.Encode(&buf)
					if _, err := b.Write(append(buf[:], f.body...)); err != nil {
						break
					}
				}
				select {
				case <-ps.done:
				case <-time.After(time.Second):
					t.Fatal("stream did not finish")
				}
				if ps.status != tc.want || c.inFlight.Load() != 0 {
					t.Fatalf("got %v, inFlight=%d", ps.status, c.inFlight.Load())
				}
				if tc.want != cg.Data {
					select {
					case <-c.done:
					case <-time.After(time.Second):
						t.Fatal("bad connection retained")
					}
				}
			})
		}
	}
}

func TestDeniedWinsBeforeRegistrationAndDuringSend(t *testing.T) {
	a, b := net.Pipe()
	defer b.Close()
	p := &MuxPool{cfg: MuxPoolConfig{}.withDefaults()}
	c := newMuxConn(p, connKey{}, a, auth.Peer{})
	ps := &pendingStream{op: OpReadCached, done: make(chan struct{})}
	if st := c.register(1, ps); st != cg.OK {
		t.Fatal(st)
	}
	// Read just the header. The writer cannot complete its payload until
	// the TLS rejection path closes the connection.
	sent := make(chan error, 1)
	go func() {
		sent <- c.writer.sendFrame(t.Context(), FrameHeader{Op: ps.op, StreamID: 1, Flags: FlagEndStream}, []byte("request"), false)
	}()
	var header [HeaderSize]byte
	_ = b.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := io.ReadFull(b, header[:]); err != nil {
		t.Fatal(err)
	}
	c.fail(cg.Denied)
	if err := <-sent; err == nil {
		t.Fatal("expected write failure")
	}
	c.abort(1, cg.Unavailable, true)
	<-ps.done
	if ps.status != cg.Denied || c.inFlight.Load() != 0 {
		t.Fatalf("lost denial: %v", ps.status)
	}
	before := c.register(3, &pendingStream{})
	if before != cg.Denied {
		t.Fatal(before)
	}
	<-c.done
	for _, st := range []cg.Status{before, ps.status} {
		assertDeniedPath(t, st)
	}
}
func assertDeniedPath(t *testing.T, st cg.Status) {
	t.Helper()
	snap := cg.TopologySnapshot{Major: 1, GroupID: "g", Revision: 1, RingSpec: cg.RingSpecV1, Members: []cg.RoutingMember{
		{NodeID: "a", Address: "a:80", Generation: 1, Weight: 1},
		{NodeID: "b", Address: "b:80", Generation: 1, Weight: 1},
	}}
	view, ok := (cg.SnapshotView{}).Update(snap, "g", cg.RingSpecV1)
	if ok != cg.OK {
		t.Fatal(ok)
	}
	ring, status := cg.BuildRing(view)
	if status != cg.OK {
		t.Fatal(status)
	}
	path := &deniedPath{ring: ring, status: st}
	reader := client.Reader{Group: "g", Layout: cg.VolumeLayout{UUID: [16]byte{1}, BlockSize: 4, MaxSliceSize: 64}, Topology: path, RPC: path, Direct: path, Loads: path, Timeout: time.Second, Attempt: 100 * time.Millisecond}
	n, err := reader.ReadMapping(t.Context(), cg.SliceMapping{ID: 1, Size: 3, Length: 2, Offset: 1}, 0, make([]byte, 2))
	if !errors.Is(err, cg.Denied) || n != 0 || path.calls != 1 || path.fallback != 0 {
		t.Fatal(n, err, path)
	}
}

type deniedPath struct {
	ring            *cg.RingView
	status          cg.Status
	calls, fallback int
}

func (d *deniedPath) Current() *cg.RingView         { return d.ring }
func (d *deniedPath) Refresh(context.Context) error { d.fallback++; return nil }
func (d *deniedPath) TrySubmit(cg.BlockKey) bool    { d.fallback++; return false }
func (d *deniedPath) ReadDirect(context.Context, cg.Request) ([]byte, error) {
	d.fallback++
	return nil, cg.Unavailable
}

func (d *deniedPath) Call(context.Context, cg.RoutingMember, cg.Request) cg.Reply {
	d.calls++
	return cg.Reply{Status: d.status}
}

func TestDeniedHeaderWithoutBody(t *testing.T) {
	for _, into := range []bool{false, true} {
		for _, truncated := range []bool{false, true} {
			a, b := net.Pipe()
			c := newMuxConn(&MuxPool{cfg: MuxPoolConfig{}.withDefaults()}, connKey{}, a, auth.Peer{})
			ps := &pendingStream{op: OpReadCached, done: make(chan struct{})}
			if into {
				ps.dst = []byte("xxxx")
			}
			other := &pendingStream{done: make(chan struct{})}
			if c.register(1, ps) != cg.OK || c.register(3, other) != cg.OK {
				t.Fatal("registration")
			}
			var buf [HeaderSize]byte
			h := FrameHeader{StreamID: 1, Op: ps.op, Flags: FlagEndStream, Status: WireDenied, BodyLen: 4}
			h.Encode(&buf)
			if _, err := b.Write(buf[:]); err != nil {
				t.Fatal(err)
			}
			if truncated {
				_, _ = b.Write([]byte("x"))
				_ = b.Close()
			}
			select {
			case <-c.done:
			case <-time.After(time.Second):
				b.Close()
				t.Fatal("waiting for denied body")
			}
			b.Close()
			if ps.status != cg.Denied || ps.pos != 0 || ps.buf != nil || into && string(ps.dst) != "xxxx" || other.status != cg.Unavailable || c.inFlight.Load() != 0 {
				t.Fatal(ps, other)
			}
			assertDeniedPath(t, ps.status)
		}
	}
}

func TestDeniedHeaderOnlyTerminatesItsStream(t *testing.T) {
	a, b := net.Pipe()
	defer b.Close()
	c := newMuxConn(&MuxPool{cfg: MuxPoolConfig{}.withDefaults()}, connKey{}, a, auth.Peer{})
	defer func() { c.fail(cg.Canceled); <-c.done }()
	_ = b.SetDeadline(time.Now().Add(time.Second))
	var buf [HeaderSize]byte
	for i, st := range []uint16{WireDenied, WireMiss} {
		id := uint64(i*2 + 1)
		ps := &pendingStream{op: OpReadCached, done: make(chan struct{})}
		if status := c.register(id, ps); status != cg.OK {
			t.Fatal(status)
		}
		h := FrameHeader{Op: ps.op, Status: st, StreamID: id, Flags: FlagEndStream}
		h.Encode(&buf)
		if _, err := b.Write(buf[:]); err != nil {
			t.Fatal(err)
		}
		select {
		case <-ps.done:
		case <-time.After(time.Second):
			t.Fatal("stuck stream")
		}
		expected, _ := DecodeStatus(st)
		if ps.status != expected || c.isClosed() {
			t.Fatal(ps.status)
		}
	}
}
