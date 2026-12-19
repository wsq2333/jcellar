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

// Package auth authenticates cache RPC peers and scopes block reads to a volume.
package auth

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"net/url"
	"regexp"
	"strings"
	"syscall"
	"time"

	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
)

type Role string

const (
	Mount Role = "mount"
	Node  Role = "node"
)

type PeerIdentity struct {
	Domain string
	Role   Role
	ID     string
}

var label = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]*$`)

func (id PeerIdentity) valid() bool {
	return label.MatchString(id.Domain) && label.MatchString(id.ID) && (id.Role == Mount || id.Role == Node)
}

// Identity uses exactly one URI SAN, spiffe://<domain>/<role>/<id>.
func identity(cert *x509.Certificate) (PeerIdentity, error) {
	if len(cert.URIs) != 1 {
		return PeerIdentity{}, cg.Denied
	}
	u := cert.URIs[0]
	role, name, ok := strings.Cut(strings.TrimPrefix(u.Path, "/"), "/")
	id := PeerIdentity{u.Host, Role(role), name}
	canonical := url.URL{Scheme: "spiffe", Host: id.Domain, Path: "/" + role + "/" + name}
	if !ok || !id.valid() || u.String() != canonical.String() {
		return PeerIdentity{}, cg.Denied
	}
	return id, nil
}

func expires(chain []*x509.Certificate) time.Time {
	end := chain[0].NotAfter
	for _, cert := range chain[1:] {
		if cert.NotAfter.Before(end) {
			end = cert.NotAfter
		}
	}
	return end
}

// Peer is proof of a completed handshake in one published configuration.
type Peer struct {
	id      PeerIdentity
	epoch   *generation
	expires time.Time
}

type generation struct{ tag byte }

// Accept authenticates the mount before the RPC server dispatches a request.
func (p *Policy) Accept(ctx context.Context, raw net.Conn) (*tls.Conn, Peer, error) {
	return p.handshake(ctx, raw, "", "", true)
}

// Connect verifies both the endpoint DNS/IP SAN and the ring's expected node ID.
func (p *Policy) Connect(ctx context.Context, raw net.Conn, serverName, nodeID string) (*tls.Conn, Peer, error) {
	return p.handshake(ctx, raw, serverName, nodeID, false)
}

func (p *Policy) handshake(ctx context.Context, raw net.Conn, dns, nodeID string, server bool) (*tls.Conn, Peer, error) {
	s := p.current.Load()
	if s == nil || !p.now().Before(s.expiry) || server != (s.self.Role == Node) || (!server && (dns == "" || !label.MatchString(nodeID))) {
		if server {
			// Reject ClientHello with a TLS alert. Closing with unread data can
			// instead reset TCP, making revoked credentials look like an outage.
			reject := tls.Server(raw, &tls.Config{MinVersion: tls.VersionTLS13, GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
				return nil, cg.Denied
			}})
			_ = reject.HandshakeContext(ctx)
		}
		return nil, Peer{}, cg.Denied
	}
	var peer Peer
	cfg := &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{s.cert}, Time: p.now, SessionTicketsDisabled: true}
	cfg.VerifyConnection = func(cs tls.ConnectionState) error {
		if len(cs.VerifiedChains) == 0 {
			return cg.Denied
		}
		id, err := identity(cs.VerifiedChains[0][0])
		if err != nil || id.Domain != s.self.Domain || (server && id.Role != Mount) || (!server && (id.Role != Node || id.ID != nodeID)) {
			return cg.Denied
		}
		peer = Peer{id, s.epoch, expires(cs.VerifiedChains[0])}
		return nil
	}
	var conn *tls.Conn
	if server {
		cfg.ClientCAs = s.roots
		cfg.ClientAuth = tls.RequireAndVerifyClientCert
		conn = tls.Server(raw, cfg)
	} else {
		cfg.RootCAs = s.roots
		cfg.ServerName = dns
		conn = tls.Client(raw, cfg)
	}
	if err := conn.HandshakeContext(ctx); err != nil {
		if ctx.Err() != nil {
			return nil, Peer{}, ctx.Err()
		}
		// A socket failure can trigger reselection. TLS alerts and unclassified
		// handshake errors must never open an alternate identity path.
		var op *net.OpError
		if errors.As(err, &op) && (errors.Is(op, syscall.ECONNRESET) || errors.Is(op, syscall.EPIPE) || op.Timeout()) {
			return nil, Peer{}, cg.Unavailable
		}
		return nil, Peer{}, errors.Join(cg.Denied, err)
	}
	if !s.validPeer(peer, p.now()) || p.current.Load() != s {
		return nil, Peer{}, cg.Denied
	}
	return conn, peer, nil
}

func (s *state) validPeer(peer Peer, now time.Time) bool {
	return s != nil && peer.epoch == s.epoch && now.Before(s.expiry) && now.Before(peer.expires)
}
