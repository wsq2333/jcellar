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
	"github.com/wsq2333/jcellar/pkg/cachegroup/rpc"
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
	NodeRuntime                       *NodeRuntimeConfig   `json:"NodeRuntime,omitempty"`
	ClientRuntime                     *ClientRuntimeConfig `json:"ClientRuntime,omitempty"`
}

// NodeRuntimeConfig overrides jcellar-node engine limits, cache mode, L1 DRAM,
// multi-disk paths, and binary/HTTP RPC listeners.
type NodeRuntimeConfig struct {
	Mode              node.Mode `json:"Mode,omitempty"`        // "" -> "fs_cache"
	Eviction          string    `json:"Eviction,omitempty"`    // "" -> mode default (sieve/lru)
	Directories       []string  `json:"Directories,omitempty"` // overrides Config.Directory
	DRAMBytes         int64     `json:"DRAMBytes,omitempty"`   // 0 disables L1
	MaxDRAMEntryBytes int64     `json:"MaxDRAMEntryBytes,omitempty"`
	WorkBytes         int64     `json:"WorkBytes,omitempty"`         // default 256<<20
	BackgroundBytes   int64     `json:"BackgroundBytes,omitempty"`   // default 128<<20
	MaxJobs           int       `json:"MaxJobs,omitempty"`           // default 16
	BackgroundJobs    int       `json:"BackgroundJobs,omitempty"`    // default 8
	BackgroundWorkers int       `json:"BackgroundWorkers,omitempty"` // default 4
	MaxWaiters        int       `json:"MaxWaiters,omitempty"`        // default 128
	MaxRequests       int       `json:"MaxRequests,omitempty"`       // default 512
	MaxConns          int       `json:"MaxConns,omitempty"`          // default MaxRequests (HTTP listener)
	WorkTimeoutSecs   int       `json:"WorkTimeoutSecs,omitempty"`   // default 10
	RPCMode           string    `json:"RPCMode,omitempty"`           // "http" (default) | "binary" | "both"
	BinaryListen      string    `json:"BinaryListen,omitempty"`      // required when RPCMode is binary/both
	BinaryMaxStreams  int       `json:"BinaryMaxStreams,omitempty"`  // per-conn stream cap
	BinaryMaxConns    int       `json:"BinaryMaxConns,omitempty"`    // server conn cap
}

// ClientRuntimeConfig overrides mount RPC transport, cold-read policy, pool,
// background load queue, and topology timeouts.
type ClientRuntimeConfig struct {
	RPCMode             string `json:"RPCMode,omitempty"`             // "http" (default) | "binary"
	ColdReadPolicy      string `json:"ColdReadPolicy,omitempty"`      // "direct_first" (default) | "owner_pull"
	MaxConnsPerNode     int    `json:"MaxConnsPerNode,omitempty"`     // http: default 32; binary: default 8
	MaxStreamsPerConn   int    `json:"MaxStreamsPerConn,omitempty"`   // binary only
	ReaderTimeoutSecs   int    `json:"ReaderTimeoutSecs,omitempty"`   // default 10
	ReaderAttemptSecs   int    `json:"ReaderAttemptSecs,omitempty"`   // default 2
	QueueCapacity       int    `json:"QueueCapacity,omitempty"`       // default 256
	QueueWorkers        int    `json:"QueueWorkers,omitempty"`        // default 4
	QueueAttempts       int    `json:"QueueAttempts,omitempty"`       // default 3
	QueueTTLSecs        int    `json:"QueueTTLSecs,omitempty"`        // default 15
	QueueAttemptSecs    int    `json:"QueueAttemptSecs,omitempty"`    // default 2
	QueueBackoffMs      int    `json:"QueueBackoffMs,omitempty"`      // default 100
	TopologyStartupSecs int    `json:"TopologyStartupSecs,omitempty"` // default 12
	TopologyFetchSecs   int    `json:"TopologyFetchSecs,omitempty"`   // default 2
	TopologyRecheckSecs int    `json:"TopologyRecheckSecs,omitempty"` // default 15
}

func durationFromUnit(val, def int, unit time.Duration) (time.Duration, error) {
	if val < 0 || int64(val) > math.MaxInt64/int64(unit) {
		return 0, cg.Invalid
	}
	if val == 0 {
		val = def
	}
	return time.Duration(val) * unit, nil
}

func (c Config) nodeStateDir() string {
	if c.NodeRuntime != nil && len(c.NodeRuntime.Directories) > 0 {
		return c.NodeRuntime.Directories[0]
	}
	return c.Directory
}

func (c Config) nodeRuntime() (node.Config, string, string, rpc.ServerConfig, error) {
	nr := NodeRuntimeConfig{}
	if c.NodeRuntime != nil {
		nr = *c.NodeRuntime
	}
	if nr.DRAMBytes < 0 || nr.MaxDRAMEntryBytes < 0 || nr.WorkBytes < 0 || nr.BackgroundBytes < 0 ||
		nr.MaxJobs < 0 || nr.BackgroundJobs < 0 || nr.BackgroundWorkers < 0 || nr.MaxWaiters < 0 ||
		nr.MaxRequests < 0 || nr.MaxConns < 0 || nr.BinaryMaxStreams < 0 || nr.BinaryMaxConns < 0 {
		return node.Config{}, "", "", rpc.ServerConfig{}, cg.Invalid
	}
	workTimeout, err := durationFromUnit(nr.WorkTimeoutSecs, 10, time.Second)
	if err != nil {
		return node.Config{}, "", "", rpc.ServerConfig{}, err
	}
	rpcMode := nr.RPCMode
	if rpcMode == "" {
		rpcMode = "http"
	}
	switch rpcMode {
	case "http":
		if nr.BinaryListen != "" || c.Listen == "" {
			return node.Config{}, "", "", rpc.ServerConfig{}, cg.Invalid
		}
	case "binary":
		if nr.BinaryListen == "" {
			return node.Config{}, "", "", rpc.ServerConfig{}, cg.Invalid
		}
	case "both":
		if c.Listen == "" || nr.BinaryListen == "" || nr.BinaryListen == c.Listen {
			return node.Config{}, "", "", rpc.ServerConfig{}, cg.Invalid
		}
	default:
		return node.Config{}, "", "", rpc.ServerConfig{}, cg.Invalid
	}
	mode := nr.Mode
	if mode != "" && !mode.Valid() {
		return node.Config{}, "", "", rpc.ServerConfig{}, cg.Invalid
	}
	workBytes := nr.WorkBytes
	if workBytes == 0 {
		workBytes = 256 << 20
	}
	bgBytes := nr.BackgroundBytes
	if bgBytes == 0 {
		bgBytes = 128 << 20
	}
	maxJobs := nr.MaxJobs
	if maxJobs == 0 {
		maxJobs = 16
	}
	bgJobs := nr.BackgroundJobs
	if bgJobs == 0 {
		bgJobs = 8
	}
	bgWorkers := nr.BackgroundWorkers
	if bgWorkers == 0 {
		bgWorkers = 4
	}
	maxWaiters := nr.MaxWaiters
	if maxWaiters == 0 {
		maxWaiters = 128
	}
	maxRequests := nr.MaxRequests
	if maxRequests == 0 {
		maxRequests = 512
	}
	if maxJobs <= bgJobs || bgJobs < 1 || bgWorkers < 1 || bgWorkers > bgJobs || workBytes <= bgBytes || bgBytes < 1 {
		return node.Config{}, "", "", rpc.ServerConfig{}, cg.Invalid
	}
	nodeCfg := node.Config{
		Mode:              mode,
		Eviction:          nr.Eviction,
		Directory:         c.Directory,
		Directories:       nr.Directories,
		DRAMBytes:         nr.DRAMBytes,
		MaxDRAMEntryBytes: nr.MaxDRAMEntryBytes,
		DiskBytes:         c.DiskBytes,
		WorkBytes:         workBytes,
		BackgroundBytes:   bgBytes,
		MaxJobs:           maxJobs,
		BackgroundJobs:    bgJobs,
		BackgroundWorkers: bgWorkers,
		MaxWaiters:        maxWaiters,
		MaxRequests:       maxRequests,
		WorkTimeout:       workTimeout,
		MaxConns:          nr.MaxConns,
	}
	srvCfg := rpc.ServerConfig{
		MaxConns:          nr.BinaryMaxConns,
		MaxInFlight:       maxRequests,
		MaxStreamsPerConn: nr.BinaryMaxStreams,
		WriteTimeout:      workTimeout,
		IdleTimeout:       workTimeout,
	}
	return nodeCfg, rpcMode, nr.BinaryListen, srvCfg, nil
}

type resolvedClientRuntime struct {
	rpcMode           string
	coldReadPolicy    string
	maxConnsPerNode   int
	maxStreamsPerConn int
	readerTimeout     time.Duration
	readerAttempt     time.Duration
	queue             client.QueueConfig
	topo              cg.TopologyConfig
}

func (c Config) clientRuntime(ringSpec string) (resolvedClientRuntime, error) {
	cr := ClientRuntimeConfig{}
	if c.ClientRuntime != nil {
		cr = *c.ClientRuntime
	}
	if cr.MaxConnsPerNode < 0 || cr.MaxStreamsPerConn < 0 || cr.QueueCapacity < 0 || cr.QueueWorkers < 0 || cr.QueueAttempts < 0 {
		return resolvedClientRuntime{}, cg.Invalid
	}
	rpcMode := cr.RPCMode
	if rpcMode == "" {
		rpcMode = "http"
	}
	if rpcMode != "http" && rpcMode != "binary" {
		return resolvedClientRuntime{}, cg.Invalid
	}
	policy := cr.ColdReadPolicy
	if policy == "" {
		policy = client.ColdReadDirectFirst
	}
	if policy != client.ColdReadDirectFirst && policy != client.ColdReadOwnerPull {
		return resolvedClientRuntime{}, cg.Invalid
	}
	maxConns := cr.MaxConnsPerNode
	if maxConns == 0 {
		if rpcMode == "binary" {
			maxConns = 8
		} else {
			maxConns = 32
		}
	}
	readerTimeout, err := durationFromUnit(cr.ReaderTimeoutSecs, 10, time.Second)
	if err != nil {
		return resolvedClientRuntime{}, err
	}
	readerAttempt, err := durationFromUnit(cr.ReaderAttemptSecs, 2, time.Second)
	if err != nil || readerAttempt >= readerTimeout {
		return resolvedClientRuntime{}, cg.Invalid
	}
	queueTTL, err := durationFromUnit(cr.QueueTTLSecs, 15, time.Second)
	if err != nil {
		return resolvedClientRuntime{}, err
	}
	queueAttempt, err := durationFromUnit(cr.QueueAttemptSecs, 2, time.Second)
	if err != nil {
		return resolvedClientRuntime{}, err
	}
	queueBackoff, err := durationFromUnit(cr.QueueBackoffMs, 100, time.Millisecond)
	if err != nil {
		return resolvedClientRuntime{}, err
	}
	topoStartup, err := durationFromUnit(cr.TopologyStartupSecs, 12, time.Second)
	if err != nil {
		return resolvedClientRuntime{}, err
	}
	topoFetch, err := durationFromUnit(cr.TopologyFetchSecs, 2, time.Second)
	if err != nil {
		return resolvedClientRuntime{}, err
	}
	topoRecheck, err := durationFromUnit(cr.TopologyRecheckSecs, 15, time.Second)
	if err != nil {
		return resolvedClientRuntime{}, err
	}
	qCap := cr.QueueCapacity
	if qCap == 0 {
		qCap = 256
	}
	qWorkers := cr.QueueWorkers
	if qWorkers == 0 {
		qWorkers = 4
	}
	qAttempts := cr.QueueAttempts
	if qAttempts == 0 {
		qAttempts = 3
	}
	if qWorkers > qCap {
		return resolvedClientRuntime{}, cg.Invalid
	}
	return resolvedClientRuntime{
		rpcMode:           rpcMode,
		coldReadPolicy:    policy,
		maxConnsPerNode:   maxConns,
		maxStreamsPerConn: cr.MaxStreamsPerConn,
		readerTimeout:     readerTimeout,
		readerAttempt:     readerAttempt,
		queue: client.QueueConfig{
			Capacity: qCap,
			Workers:  qWorkers,
			Attempts: qAttempts,
			TTL:      queueTTL,
			Attempt:  queueAttempt,
			Backoff:  queueBackoff,
		},
		topo: cg.TopologyConfig{
			GroupID:         c.Group,
			RingSpec:        ringSpec,
			StartupTimeout:  topoStartup,
			FetchTimeout:    topoFetch,
			RecheckInterval: topoRecheck,
			MinBackoff:      100 * time.Millisecond,
			MaxBackoff:      2 * time.Second,
		},
	}, nil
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
func (c Config) policy(k credentials, role auth.Role, f *meta.Format, reg prometheus.Registerer) (*auth.Policy, cg.VolumeLayout, bool, error) {
	if f == nil || c.VolumeUUID == "" || c.VolumeUUID != f.UUID {
		return nil, cg.VolumeLayout{}, false, cg.Denied
	}
	subject := auth.PeerIdentity{Domain: c.Domain, Role: role, ID: c.ID}
	var source *auth.ReadOnlySource
	if c.OSSFile != "" {
		var cfg auth.OSSConfig
		if e := readConfig(c.OSSFile, &cfg); e != nil {
			return nil, cg.VolumeLayout{}, false, e
		}
		cfg.Identity = subject
		var err error
		source, err = auth.OSSSource(cfg)
		if err != nil {
			return nil, cg.VolumeLayout{}, false, err
		}
	}
	if source != nil {
		if err := source.BindSource(c.SourceLimits, reg); err != nil {
			return nil, cg.VolumeLayout{}, false, err
		}
	} else if c.SourceLimits != nil {
		return nil, cg.VolumeLayout{}, false, cg.Invalid
	}
	b, err := volumeconfig.FromFormat(f, source, source == nil && role == auth.Mount)
	if err != nil {
		return nil, b.Layout, false, err
	}
	pc := auth.Config{Self: subject, CertPEM: k.cert, KeyPEM: k.key, Roots: k.roots, Volumes: []auth.VolumeBinding{b}}
	if role == auth.Mount {
		pc.Grants = []auth.Grant{{Subject: subject, Group: c.Group, Volume: b.Layout.UUID, Operation: auth.DirectRead}}
	} else {
		for _, id := range c.ProbeMounts {
			if slices.Contains(c.Mounts, id) {
				return nil, b.Layout, false, cg.Invalid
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
	return p, b.Layout, source != nil, err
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
	rt, err := c.clientRuntime(spec)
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
	p, layout, hasDirect, err := c.policy(k, auth.Mount, f, reg)
	if err != nil {
		return nil, nil, err
	}
	ctl, err := c.control(k)
	if err != nil {
		return nil, nil, err
	}
	t, err := cg.StartTopology(ctx, ctl, rt.topo)
	if err != nil {
		ctl.http.CloseIdleConnections()
		return nil, nil, err
	}
	var rpcClient client.RPC
	var closePool func()
	var muxPool *rpc.MuxPool
	if rt.rpcMode == "binary" {
		mp, mpErr := rpc.NewMuxPool(p, rpc.MuxPoolConfig{
			ConnsPerNode:      rt.maxConnsPerNode,
			MaxStreamsPerConn: rt.maxStreamsPerConn,
		})
		if mpErr != nil {
			t.Close()
			ctl.http.CloseIdleConnections()
			return nil, nil, mpErr
		}
		muxPool = mp
		rpcClient = mp
		closePool = mp.Close
	} else {
		hp, hpErr := node.NewPool(p, rt.maxConnsPerNode)
		if hpErr != nil {
			t.Close()
			ctl.http.CloseIdleConnections()
			return nil, nil, hpErr
		}
		rpcClient = hp
		closePool = hp.Close
	}
	obsCtx, stop := context.WithCancel(ctx)
	observed := observe(obsCtx, reg, rpcClient, p, c.TraceKeys)
	var loads client.Submitter
	closeQueue := func() {}
	var q *client.Queue
	if rt.coldReadPolicy == client.ColdReadDirectFirst {
		var qErr error
		q, qErr = client.NewQueue(ctx, c.Group, t, observed, rt.queue)
		if qErr != nil {
			stop()
			closePool()
			t.Close()
			ctl.http.CloseIdleConnections()
			return nil, nil, qErr
		}
		loads = q
		closeQueue = q.Close
	}
	mountMetrics(reg, q, t, muxPool)
	cleanup := func() {
		p.Revoke()
		stop()
		closeQueue()
		t.Close()
		closePool()
		ctl.http.CloseIdleConnections()
	}
	if parent != nil {
		if e := parent.Register(registry); e != nil {
			cleanup()
			return nil, nil, e
		}
	}
	// Only expose Direct when the mount actually bound an independent source
	// identity; otherwise Reader would reserve budget for an unavailable path.
	var direct client.Direct
	if hasDirect {
		direct = observed
	}
	return &client.Reader{
			Group:          c.Group,
			Layout:         layout,
			Topology:       t,
			RPC:            observed,
			Direct:         direct,
			Loads:          loads,
			Timeout:        rt.readerTimeout,
			Attempt:        rt.readerAttempt,
			ColdReadPolicy: rt.coldReadPolicy,
		}, sync.OnceFunc(func() {
			cleanup()
			if parent != nil {
				parent.Unregister(registry)
			}
		}), nil
}
