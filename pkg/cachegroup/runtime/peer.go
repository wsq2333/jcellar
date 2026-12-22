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
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
	"github.com/wsq2333/jcellar/pkg/cachegroup/mds"
)

// Separate credentials and a fixed address book keep forwarding off the
// public control endpoint. Instance identifies a process, ID identifies a pod.
type HAConfig struct {
	ID, Listen, CertFile, KeyFile, CAFile string
	Peers                                 map[string]string
	Bootstrap                             bool
}

type peerIdentity struct {
	ID, Instance string
	Term         uint64
	Digest       [32]byte
}

type forwarded struct {
	Target  peerIdentity
	Caller  string
	Request heartbeat
}

type peerNetwork struct {
	cfg     Config
	tls     *tls.Config
	clients map[string]*http.Client
	digest  [32]byte
	target  atomic.Pointer[peerIdentity]
}

var peerName = regexp.MustCompile("^[a-zA-Z0-9][a-zA-Z0-9._-]*$")

func newPeerNetwork(c Config) (*peerNetwork, error) {
	h := c.HA
	if h == nil || len(h.Peers) < 1 || h.Peers[h.ID] == "" || h.Listen == "" || !peerName.MatchString(c.Group) || !peerName.MatchString(c.Domain) {
		return nil, cg.Invalid
	}
	k, err := (Config{CertFile: h.CertFile, KeyFile: h.KeyFile, CAFile: h.CAFile}).credentials()
	if err != nil {
		return nil, err
	}
	prefix := "spiffe://" + c.Domain + "/mds-peer/" + c.Group + "/"
	valid := func(leaf *x509.Certificate, id string) bool {
		return len(leaf.URIs) == 1 && leaf.URIs[0].String() == prefix+id && time.Now().Before(leaf.NotAfter)
	}
	leaf, err := x509.ParseCertificate(k.pair.Certificate[0])
	if err != nil || !valid(leaf, h.ID) {
		return nil, cg.Denied
	}
	sorted := func(ids []string) []string {
		result := slices.Clone(ids)
		slices.Sort(result)
		return result
	}
	timing, _, _, err := c.mdsTiming()
	if err != nil {
		return nil, err
	}
	digestParts := []any{c.Domain, c.Group, c.Nodes, sorted(c.Mounts), sorted(c.ProbeMounts), sorted(c.PDEndpoints), h.Peers}
	digestParts = append(digestParts, c.NodeMeta, timing.RingSpec, c.TiKVSharded, timing.TimingDigest())
	data, err := json.Marshal(digestParts)
	if err != nil {
		return nil, err
	}
	p := &peerNetwork{cfg: c, digest: sha256.Sum256(data), clients: map[string]*http.Client{}}
	p.tls = &tls.Config{Certificates: []tls.Certificate{k.pair}, ClientCAs: k.roots, ClientAuth: tls.RequireAndVerifyClientCert, MinVersion: tls.VersionTLS13}
	used := map[string]bool{}
	for id, address := range h.Peers {
		if !peerName.MatchString(id) || !cg.ValidNodeAddress(address) || used[address] {
			return nil, cg.Invalid
		}
		used[address] = true
		if id == h.ID {
			continue
		}
		tr := &http.Transport{IdleConnTimeout: 15 * time.Second, MaxConnsPerHost: 32, TLSClientConfig: &tls.Config{
			Certificates: []tls.Certificate{k.pair}, RootCAs: k.roots, MinVersion: tls.VersionTLS13,
			VerifyConnection: func(cs tls.ConnectionState) error {
				if !valid(cs.PeerCertificates[0], id) {
					return cg.Denied
				}
				return nil
			},
		}}
		p.clients[id] = &http.Client{Transport: tr, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	}
	return p, nil
}

func (p *peerNetwork) trusted(r *http.Request) bool {
	if r.TLS == nil || len(r.TLS.VerifiedChains) == 0 {
		return false
	}
	chain := r.TLS.VerifiedChains[0]
	for _, cert := range chain {
		if !time.Now().Before(cert.NotAfter) {
			return false
		}
	}
	if len(chain[0].URIs) != 1 {
		return false
	}
	uri := chain[0].URIs[0].String()
	for id := range p.clients {
		if uri == "spiffe://"+p.cfg.Domain+"/mds-peer/"+p.cfg.Group+"/"+id {
			return true
		}
	}
	return false
}

func (p *peerNetwork) call(ctx context.Context, id string, msg *forwarded, out any) error {
	client := p.clients[id]
	if client == nil {
		return cg.Denied
	}
	var body io.Reader
	method, path := "GET", "/identity"
	if msg != nil {
		data, err := json.Marshal(msg)
		if err != nil {
			return err
		}
		method, path, body = "POST", "/commit", bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, "https://"+p.cfg.HA.Peers[id]+path, body)
	if err != nil {
		return err
	}
	res, err := client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	switch res.StatusCode {
	case 200:
		return json.NewDecoder(io.LimitReader(res.Body, 8192)).Decode(out)
	case 409:
		return mds.ErrConflict
	case 410:
		return mds.ErrExpired
	default:
		return cg.Unavailable
	}
}

func (p *peerNetwork) discover(ctx context.Context, leader mds.LeaderRecord) (peerIdentity, error) {
	if t := p.target.Load(); t != nil && t.Term == leader.Term && t.Instance == leader.InstanceID {
		return *t, nil
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	replies := make(chan peerIdentity, len(p.clients))
	for id := range p.clients {
		go func() {
			var found peerIdentity
			if err := p.call(ctx, id, nil, &found); err != nil || found.ID != id {
				found = peerIdentity{}
			}
			replies <- found
		}()
	}
	for range p.clients {
		select {
		case <-ctx.Done():
			return peerIdentity{}, ctx.Err()
		case found := <-replies:
			if found.Term == leader.Term && found.Instance == leader.InstanceID && found.Digest == p.digest {
				p.target.Store(&found)
				return found, nil
			}
		}
	}
	return peerIdentity{}, cg.Unavailable
}

func (p *peerNetwork) serve(ctx context.Context, identity func() peerIdentity, write func(context.Context, forwarded) (mds.MutationReceipt, error)) error {
	defer func() {
		for _, client := range p.clients {
			client.CloseIdleConnections()
		}
	}()
	l, err := net.Listen("tcp", p.cfg.HA.Listen)
	if err != nil {
		return err
	}
	defer l.Close()
	server := &http.Server{ReadTimeout: 2 * time.Second, WriteTimeout: 3 * time.Second, IdleTimeout: 15 * time.Second, BaseContext: func(net.Listener) context.Context { return ctx }}
	server.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !p.trusted(r) {
			w.WriteHeader(403)
			return
		}
		if r.Method == "GET" && r.URL.Path == "/identity" {
			_ = json.NewEncoder(w).Encode(identity())
			return
		}
		if r.Method != "POST" || r.URL.Path != "/commit" {
			w.WriteHeader(404)
			return
		}
		var f forwarded
		d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8192))
		d.DisallowUnknownFields()
		if d.Decode(&f) != nil || d.Decode(new(any)) != io.EOF || f.Request.Group != p.cfg.Group {
			w.WriteHeader(400)
			return
		}
		if f.Target != identity() || f.Target.Term == 0 {
			w.WriteHeader(503)
			return
		}
		current, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		receipt, e := write(current, f)
		switch {
		case errors.Is(e, mds.ErrConflict):
			w.WriteHeader(409)
		case errors.Is(e, mds.ErrExpired):
			w.WriteHeader(410)
		case e != nil:
			w.WriteHeader(503)
		default:
			_ = json.NewEncoder(w).Encode(receipt)
		}
	})
	stop := context.AfterFunc(ctx, func() { _ = server.Close() })
	defer stop()
	return server.Serve(tls.NewListener(l, p.tls))
}

func (c Config) memberMutation(caller string, h heartbeat) (mds.Mutation, error) {
	prefix := "spiffe://" + c.Domain + "/node/"
	id, ok := strings.CutPrefix(caller, prefix)
	spec, allowed := c.resolveNode(id)
	if !ok || !allowed || !peerName.MatchString(id) || h.Group != c.Group || h.Generation == 0 {
		return mds.Mutation{}, cg.Denied
	}
	switch h.Operation {
	case "renew":
		if h.Seq == 0 {
			return mds.Mutation{}, cg.Invalid
		}
	case mds.Register, mds.MarkReady, mds.Drain, mds.Remove:
		if h.RequestID == "" || h.Deadline.IsZero() {
			return mds.Mutation{}, cg.Invalid
		}
	default:
		return mds.Mutation{}, cg.Invalid
	}
	return mds.Mutation{
		Operation:   h.Operation,
		NodeID:      id,
		Address:     spec.Address,
		Weight:      spec.Weight,
		FaultDomain: spec.FaultDomain,
		Generation:  h.Generation,
		RequestID:   h.RequestID,
		Deadline:    h.Deadline,
	}, nil
}

func auditWrite(stage string, id peerIdentity, f forwarded, receipt mds.MutationReceipt, err error) {
	if f.Request.Operation == "renew" && err == nil {
		return
	}
	raw, _ := json.Marshal([]any{f.Caller, f.Request})
	log.Printf("cachegroup stage=%s replica=%q instance=%q term=%d op=%q request=%q digest=%x revision=%d success=%t", stage, id.ID, id.Instance, id.Term, f.Request.Operation, f.Request.RequestID, sha256.Sum256(raw), receipt.Revision, err == nil)
}
