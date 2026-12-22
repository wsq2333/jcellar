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

// Package runtime wires the cache group roles to a read-only mount.
package runtime

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"slices"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	meta "github.com/wsq2333/jcellar/pkg/adapter/juicefs"
	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
	"github.com/wsq2333/jcellar/pkg/cachegroup/auth"
	"github.com/wsq2333/jcellar/pkg/cachegroup/auth/volumeconfig"
	"github.com/wsq2333/jcellar/pkg/cachegroup/client"
	"github.com/wsq2333/jcellar/pkg/cachegroup/mds"
	"github.com/wsq2333/jcellar/pkg/cachegroup/node"
)

// NodeSpec describes a trusted cache node's advertised address and routing metadata.
type NodeSpec struct {
	Address     string `json:"Address"`
	Weight      uint32 `json:"Weight,omitempty"`      // 0 defaults to 1
	FaultDomain string `json:"FaultDomain,omitempty"` // e.g. "az-a"
}

// TimingConfig overrides control-plane lease, takeover, retry, and election timeouts.
type TimingConfig struct {
	LeaseSeconds           int `json:"LeaseSeconds,omitempty"`           // default 15
	TakeoverWindowSeconds  int `json:"TakeoverWindowSeconds,omitempty"`  // default 6
	RetryWindowSeconds     int `json:"RetryWindowSeconds,omitempty"`     // default 30
	RenewIntervalSeconds   int `json:"RenewIntervalSeconds,omitempty"`   // default 2
	ElectionTimeoutSeconds int `json:"ElectionTimeoutSeconds,omitempty"` // default Takeover+5
}

type Config struct {
	Lifecycle                         *LifecycleConfig
	HA                                *HAConfig
	SourceLimits                      *auth.SourceLimits
	MetricsListen                     string
	ProbeMounts, TraceKeys            []string
	PDEndpoints                       []string
	Group, Domain, ID, VolumeUUID     string
	CertFile, KeyFile, CAFile         string
	ControlURL, Listen                string
	RedisURLFile, FormatFile, OSSFile string
	Mounts                            []string
	Nodes                             map[string]string   // trusted node ID -> advertised host:port
	NodeMeta                          map[string]NodeSpec `json:"NodeMeta,omitempty"` // optional; takes precedence over Nodes
	RingSpec                          string              `json:"RingSpec,omitempty"` // "" defaults to cg.RingSpecV1
	TiKVSharded                       bool                `json:"TiKVSharded,omitempty"`
	Timing                            TimingConfig        `json:"Timing,omitempty"`
	Directory                         string
	DiskBytes                         int64
}

func (c Config) resolveNode(id string) (NodeSpec, bool) {
	if c.NodeMeta != nil {
		if spec, ok := c.NodeMeta[id]; ok && spec.Address != "" {
			if spec.Weight == 0 {
				spec.Weight = 1
			}
			return spec, true
		}
	}
	if addr, ok := c.Nodes[id]; ok && addr != "" {
		return NodeSpec{Address: addr, Weight: 1}, true
	}
	return NodeSpec{}, false
}

func (c Config) ringSpec() (string, error) {
	switch c.RingSpec {
	case "":
		return cg.RingSpecV1, nil
	case cg.RingSpecV1, cg.RingSpecV2:
		return c.RingSpec, nil
	default:
		return "", cg.Unsupported
	}
}

const (
	nodeHeartbeatInterval = 3 * time.Second
	nodeRequestTimeout    = 2 * time.Second
	nodeOperationWindow   = 20 * time.Second
	minNodeLease          = 2*nodeHeartbeatInterval + 2*nodeRequestTimeout + 2*time.Second
	minRetryWindow        = nodeOperationWindow + 2*time.Second
)

func (c Config) mdsTiming() (mds.Config, time.Duration, time.Duration, error) {
	spec, err := c.ringSpec()
	if err != nil {
		return mds.Config{}, 0, 0, err
	}
	t := c.Timing
	for _, seconds := range []int{t.LeaseSeconds, t.TakeoverWindowSeconds, t.RetryWindowSeconds, t.RenewIntervalSeconds, t.ElectionTimeoutSeconds} {
		if seconds < 0 || int64(seconds) > math.MaxInt64/int64(time.Second) {
			return mds.Config{}, 0, 0, cg.Invalid
		}
	}
	lease := 15 * time.Second
	if t.LeaseSeconds > 0 {
		lease = time.Duration(t.LeaseSeconds) * time.Second
	}
	takeover := 6 * time.Second
	if t.TakeoverWindowSeconds > 0 {
		takeover = time.Duration(t.TakeoverWindowSeconds) * time.Second
	}
	retry := 30 * time.Second
	if t.RetryWindowSeconds > 0 {
		retry = time.Duration(t.RetryWindowSeconds) * time.Second
	}
	renew := 2 * time.Second
	if t.RenewIntervalSeconds > 0 {
		renew = time.Duration(t.RenewIntervalSeconds) * time.Second
	}
	election := time.Duration(t.ElectionTimeoutSeconds) * time.Second
	if election == 0 {
		if takeover > math.MaxInt64-5*time.Second {
			return mds.Config{}, 0, 0, cg.Invalid
		}
		election = takeover + 5*time.Second
	}
	if lease < minNodeLease || retry < minRetryWindow || renew <= 0 || renew >= lease || renew > takeover/2 || election <= takeover {
		return mds.Config{}, 0, 0, cg.Invalid
	}
	return mds.Config{
		GroupID:         c.Group,
		RenewInterval:   renew,
		ElectionTimeout: election,
		RingSpec:        spec,
		Lease:           lease,
		TakeoverWindow:  takeover,
		RetryWindow:     retry,
	}, renew, election, nil
}

func readConfig(path string, dst any) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	if d.Decode(dst) != nil || d.Decode(new(any)) != io.EOF {
		return fmt.Errorf("invalid JSON configuration in %s", path)
	}
	return nil
}
func Load(path string) (Config, error) {
	var c Config
	err := readConfig(path, &c)
	if err == nil && (c.Group == "" || c.Domain == "") {
		err = cg.Invalid
	}
	return c, err
}

type credentials struct {
	cert, key []byte
	roots     *x509.CertPool
	pair      tls.Certificate
}

func (c Config) credentials() (credentials, error) {
	var k credentials
	var err error
	if k.cert, err = os.ReadFile(c.CertFile); err != nil {
		return k, err
	}
	if k.key, err = os.ReadFile(c.KeyFile); err != nil {
		return k, err
	}
	roots, err := os.ReadFile(c.CAFile)
	if err != nil {
		return k, err
	}
	k.roots = x509.NewCertPool()
	if !k.roots.AppendCertsFromPEM(roots) {
		return k, cg.Invalid
	}
	k.pair, err = tls.X509KeyPair(k.cert, k.key)
	return k, err
}
func (c Config) control(k credentials) (*controlClient, error) {
	u, err := url.Parse(c.ControlURL)
	if err != nil || u.Scheme != "https" || u.Host == "" || u.Path != "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil, cg.Invalid
	}
	tr := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: k.roots, Certificates: []tls.Certificate{k.pair}, MinVersion: tls.VersionTLS13,
		VerifyConnection: func(cs tls.ConnectionState) error {
			uris := cs.PeerCertificates[0].URIs
			if len(uris) != 1 || uris[0].String() != "spiffe://"+c.Domain+"/mds/"+c.Group {
				return cg.Denied
			}
			return nil
		}}, IdleConnTimeout: 30 * time.Second}
	return &controlClient{c.ControlURL, c.Group, &http.Client{Transport: tr, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}, nil
}
func (c Config) policy(k credentials, role auth.Role, f *meta.Format, reg prometheus.Registerer) (*auth.Policy, cg.VolumeLayout, error) {
	if f == nil || c.VolumeUUID == "" || c.VolumeUUID != f.UUID {
		return nil, cg.VolumeLayout{}, cg.Denied
	}
	subject := auth.PeerIdentity{Domain: c.Domain, Role: role, ID: c.ID}
	var source *auth.ReadOnlySource
	if c.OSSFile != "" {
		var cfg auth.OSSConfig
		if e := readConfig(c.OSSFile, &cfg); e != nil {
			return nil, cg.VolumeLayout{}, e
		}
		cfg.Identity = subject
		var err error
		source, err = auth.OSSSource(cfg)
		if err != nil {
			return nil, cg.VolumeLayout{}, err
		}
	}
	if source != nil {
		if err := source.BindSource(c.SourceLimits, reg); err != nil {
			return nil, cg.VolumeLayout{}, err
		}
	} else if c.SourceLimits != nil {
		return nil, cg.VolumeLayout{}, cg.Invalid
	}
	b, err := volumeconfig.FromFormat(f, source, source == nil && role == auth.Mount)
	if err != nil {
		return nil, b.Layout, err
	}
	pc := auth.Config{Self: subject, CertPEM: k.cert, KeyPEM: k.key, Roots: k.roots, Volumes: []auth.VolumeBinding{b}}
	if role == auth.Mount {
		pc.Grants = []auth.Grant{{Subject: subject, Group: c.Group, Volume: b.Layout.UUID, Operation: auth.DirectRead}}
	} else {
		for _, id := range c.ProbeMounts {
			if slices.Contains(c.Mounts, id) {
				return nil, b.Layout, cg.Invalid
			}
			pc.Grants = append(pc.Grants, auth.Grant{Subject: auth.PeerIdentity{Domain: c.Domain, Role: auth.Mount, ID: id}, Group: c.Group, Volume: b.Layout.UUID, Operation: cg.ReadCached})
		}
		for _, id := range c.Mounts {
			for _, op := range []cg.Operation{cg.ReadCached, cg.ReadThrough, cg.SubmitLoad} {
				pc.Grants = append(pc.Grants, auth.Grant{Subject: auth.PeerIdentity{Domain: c.Domain, Role: auth.Mount, ID: id}, Group: c.Group, Volume: b.Layout.UUID, Operation: op})
			}
		}
	}
	p, err := auth.New(pc)
	return p, b.Layout, err
}

func StartMount(ctx context.Context, path string, f *meta.Format) (*client.Reader, func(), error) {
	return StartMountWithMetrics(ctx, path, f, nil)
}
func StartMountWithMetrics(ctx context.Context, path string, f *meta.Format, parent prometheus.Registerer) (*client.Reader, func(), error) {
	c, err := Load(path)
	if err != nil {
		return nil, nil, err
	}
	k, err := c.credentials()
	if err != nil {
		return nil, nil, err
	}
	spec, err := c.ringSpec()
	if err != nil {
		return nil, nil, err
	}
	if len(c.TraceKeys) > 1024 {
		return nil, nil, cg.Invalid
	}
	for _, key := range c.TraceKeys {
		if d, e := hex.DecodeString(key); e != nil || len(d) != 32 {
			return nil, nil, cg.Invalid
		}
	}
	registry, reg := newMetrics()
	p, layout, err := c.policy(k, auth.Mount, f, reg)
	if err != nil {
		return nil, nil, err
	}
	ctl, err := c.control(k)
	if err != nil {
		return nil, nil, err
	}
	t, err := cg.StartTopology(ctx, ctl, cg.TopologyConfig{GroupID: c.Group, RingSpec: spec, StartupTimeout: 12 * time.Second, FetchTimeout: 2 * time.Second, RecheckInterval: 15 * time.Second, MinBackoff: 100 * time.Millisecond, MaxBackoff: 2 * time.Second})
	if err != nil {
		ctl.http.CloseIdleConnections()
		return nil, nil, err
	}
	pool, err := node.NewPool(p, 32)
	if err != nil {
		t.Close()
		ctl.http.CloseIdleConnections()
		return nil, nil, err
	}
	obsCtx, stop := context.WithCancel(ctx)
	observed := observe(obsCtx, reg, pool, p, c.TraceKeys)
	q, err := client.NewQueue(ctx, c.Group, t, observed, client.QueueConfig{Capacity: 256, Workers: 4, Attempts: 3, TTL: 15 * time.Second, Attempt: 2 * time.Second, Backoff: 100 * time.Millisecond})
	if err != nil {
		stop()
		pool.Close()
		t.Close()
		ctl.http.CloseIdleConnections()
		return nil, nil, err
	}
	mountMetrics(reg, q, t)
	cleanup := func() {
		p.Revoke()
		stop()
		q.Close()
		t.Close()
		pool.Close()
		ctl.http.CloseIdleConnections()
	}
	if parent != nil {
		if e := parent.Register(registry); e != nil {
			cleanup()
			return nil, nil, e
		}
	}
	return &client.Reader{Group: c.Group, Layout: layout, Topology: t, RPC: observed, Direct: observed, Loads: q, Timeout: 10 * time.Second, Attempt: 2 * time.Second}, sync.OnceFunc(func() {
		cleanup()
		if parent != nil {
			parent.Unregister(registry)
		}
	}), nil
}
