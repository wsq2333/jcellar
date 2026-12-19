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
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
)

const DirectRead cg.Operation = "DirectRead"

type Grant struct {
	Subject   PeerIdentity
	Group     string
	Volume    [16]byte
	Operation cg.Operation
}

type Config struct {
	Self            PeerIdentity
	CertPEM, KeyPEM []byte
	Roots           *x509.CertPool
	Volumes         []VolumeBinding
	Grants          []Grant
}

type state struct {
	self    PeerIdentity
	cert    tls.Certificate
	roots   *x509.CertPool
	expiry  time.Time
	epoch   *generation
	grants  map[Grant]bool
	volumes map[[16]byte]VolumeBinding
}

type Policy struct {
	self    PeerIdentity
	reload  sync.Mutex
	current atomic.Pointer[state]
	now     func() time.Time
}

func New(cfg Config) (*Policy, error) {
	p := &Policy{now: time.Now, self: cfg.Self}
	if err := p.Reload(cfg); err != nil {
		return nil, err
	}
	return p, nil
}

// Reload publishes an entire credential and grant set. The next RPC on an
// old session requires a new handshake, including after a trust-root change.
func (p *Policy) Reload(cfg Config) error {
	p.reload.Lock()
	defer p.reload.Unlock()
	if cfg.Self != p.self || !cfg.Self.valid() || cfg.Roots == nil {
		return cg.Invalid
	}

	cert, err := tls.X509KeyPair(cfg.CertPEM, cfg.KeyPEM)
	if err != nil {
		return fmt.Errorf("local key pair: %w", cg.Invalid)
	}
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		return cg.Invalid
	}
	cert.Leaf = leaf
	self, err := identity(leaf)
	if err != nil || self != cfg.Self {
		return cg.Denied
	}
	usage := x509.ExtKeyUsageClientAuth
	if self.Role == Node {
		usage = x509.ExtKeyUsageServerAuth
	}
	roots := cfg.Roots.Clone()
	opts := x509.VerifyOptions{Roots: roots, Intermediates: x509.NewCertPool(), KeyUsages: []x509.ExtKeyUsage{usage}, CurrentTime: p.now()}
	for _, der := range cert.Certificate[1:] {
		c, err := x509.ParseCertificate(der)
		if err != nil {
			return cg.Invalid
		}
		opts.Intermediates.AddCert(c)
	}
	chains, err := cert.Leaf.Verify(opts)
	if err != nil {
		return cg.Denied
	}
	s := &state{self: self, cert: cert, roots: roots, expiry: expires(chains[0]), epoch: new(generation), grants: make(map[Grant]bool), volumes: make(map[[16]byte]VolumeBinding)}
	names := make(map[[2]string]bool)
	for _, b := range cfg.Volumes {
		if !b.valid(self, opts.CurrentTime) {
			return cg.Invalid
		}
		ns := [2]string{b.Bucket, b.Name}
		if _, dup := s.volumes[b.Layout.UUID]; dup || names[ns] {
			return cg.Invalid
		}
		names[ns] = true
		if b.Source != nil {
			copySource := *b.Source
			b.Source = &copySource
		}
		s.volumes[b.Layout.UUID] = b
	}
	for _, g := range cfg.Grants {
		_, ok := s.volumes[g.Volume]
		if !ok || !g.Subject.valid() || g.Subject.Role != Mount || g.Subject.Domain != self.Domain || g.Group == "" {
			return cg.Invalid
		}
		switch g.Operation {
		case DirectRead:
			if g.Subject != self {
				return cg.Invalid
			}
		case cg.ReadCached, cg.ReadThrough, cg.SubmitLoad:
			if self.Role != Node {
				return cg.Invalid
			}
		default:
			return cg.Invalid
		}
		s.grants[g] = true
	}
	p.current.Store(s)
	return nil
}

// Revoke stops admission when the previous configuration is explicitly withdrawn,
// even if its replacement cannot yet be loaded.
func (p *Policy) Revoke() {
	p.reload.Lock()
	defer p.reload.Unlock()
	p.current.Store(nil)
}

// CheckNode must precede reuse of a client's existing connection.
func (p *Policy) CheckNode(peer Peer, expectedID string) error {
	s := p.current.Load()
	if !s.validPeer(peer, p.now()) || peer.id.Role != Node || peer.id.ID != expectedID {
		return cg.Denied
	}
	return nil
}

func (s *state) authorize(subject PeerIdentity, op cg.Operation, r cg.Request, now time.Time) (VolumeBinding, error) {
	if !s.grants[Grant{subject, r.GroupID, r.Key.VolumeUUID, op}] {
		return VolumeBinding{}, cg.Denied
	}
	b := s.volumes[r.Key.VolumeUUID]
	if status := r.Validate(r.GroupID, b.Layout, now); status != cg.OK {
		return VolumeBinding{}, status
	}
	return b, nil
}

// Authorize is the server gate for every dispatch, including cache hits.
func (p *Policy) Authorize(peer Peer, r cg.Request) error {
	s := p.current.Load()
	now := p.now()
	if !s.validPeer(peer, now) || peer.id.Role != Mount {
		return cg.Denied
	}
	_, err := s.authorize(peer.id, r.Operation, r, now)
	return err
}
