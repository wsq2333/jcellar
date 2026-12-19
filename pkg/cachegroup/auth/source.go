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
	"context"
	"errors"
	"io"
	"regexp"
	"strings"
	"time"

	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
	chunkkey "github.com/wsq2333/jcellar/pkg/adapter/juicefs"
	"github.com/wsq2333/jcellar/pkg/compress"
)

var bucketName = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$`)

// ReadOnlySource holds the explicit, role-scoped capability. Consumers use
// ReadDirect or ReadForPeer; only this package can issue a raw object GET.
type ReadOnlySource struct {
	paths                        map[string]*sourcePath
	getRange                     func(context.Context, string, cg.BlockRange, uint32) ([]byte, error)
	identity                     PeerIdentity
	bucket, prefix, endpointHost string
	expires                      time.Time
	get                          func(context.Context, string) (io.ReadCloser, error)
}

// Matches checks the physical scope without exposing the underlying credential.
func (s *ReadOnlySource) Matches(bucket, prefix string) bool {
	return s != nil && s.bucket == bucket && s.prefix == prefix
}

// MatchesEndpoint binds an explicitly qualified format to its configured OSS service.
func (s *ReadOnlySource) MatchesEndpoint(host string) bool {
	return s != nil && strings.EqualFold(s.endpointHost, host)
}

// VolumeBinding describes one physical bucket and the JuiceFS volume prefix.
// The adapter supplies this resolved, single-bucket layout at initialization.
type VolumeBinding struct {
	Layout                    cg.VolumeLayout
	Bucket, Name, Compression string
	HashPrefix                bool
	NoDirectIdentity          bool
	Source                    *ReadOnlySource
}

func (b VolumeBinding) valid(self PeerIdentity, now time.Time) bool {
	if b.Layout.UUID == ([16]byte{}) || b.Layout.BlockSize > 16<<20 || b.Layout.BlockSize == 0 || b.Layout.MaxSliceSize < b.Layout.BlockSize || !label.MatchString(b.Name) || !bucketName.MatchString(b.Bucket) || compress.NewCompressor(b.Compression) == nil {
		return false
	}
	if b.NoDirectIdentity {
		return self.Role == Mount && b.Source == nil
	}
	s := b.Source
	return s != nil && s.identity == self && s.Matches(b.Bucket, b.Name+"/chunks/") && s.get != nil && (s.expires.IsZero() || now.Before(s.expires))
}

// ReadDirect reads the authorized file mapping with the mount's own identity.
// The caller supplies a ReadCached request for the original key and range.
func (p *Policy) ReadDirect(ctx context.Context, r cg.Request) ([]byte, error) {
	s := p.current.Load()
	now := p.now()
	if s == nil || s.self.Role != Mount || !now.Before(s.expiry) {
		return nil, cg.Denied
	}
	if r.Operation != cg.ReadCached {
		return nil, cg.Invalid
	}
	b, err := s.authorize(s.self, DirectRead, r, now)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if b.NoDirectIdentity {
		return nil, cg.Unavailable
	}
	return p.withSource(ctx, s, b, "direct", r, nil, nil)
}

func (b VolumeBinding) direct(ctx context.Context, r cg.Request, now time.Time) ([]byte, error) {
	if b.Source.getRange != nil && (b.Compression == "" || strings.EqualFold(b.Compression, "none")) && r.Range.Length < r.Key.BlockLength {
		if !b.Source.expires.IsZero() && !now.Before(b.Source.expires) {
			return nil, cg.Denied
		}
		ctx, cancel := context.WithDeadline(ctx, r.Deadline)
		defer cancel()
		key := r.Key
		name := b.Name + "/" + chunkkey.Key(key.SliceID, int(key.BlockIndex), int(key.BlockLength), b.HashPrefix)
		return b.Source.getRange(ctx, name, r.Range, key.BlockLength)
	}
	data, err := b.readBlock(ctx, r, now, nil)
	if err != nil {
		return nil, err
	}
	end := r.Range.Offset + r.Range.Length
	return data[r.Range.Offset:end:end], nil
}

// ReadForPeer rechecks the current policy at the start of a load or read-through.
// A queued job must retain the original authenticated peer and block identity.
func (p *Policy) ReadForPeer(ctx context.Context, peer Peer, r cg.Request) ([]byte, error) {
	data, err := p.ReadBlockForPeer(ctx, peer, r, nil)
	if err != nil || r.Operation == cg.SubmitLoad {
		return data, err
	}
	end := r.Range.Offset + r.Range.Length
	return data[r.Range.Offset:end:end], nil
}

// ReadBlockForPeer returns the entire verified block under the original
// operation grant so one node fill can serve independently authorized ranges.
func (p *Policy) ReadBlockForPeer(ctx context.Context, peer Peer, r cg.Request, meter *SourceRead) ([]byte, error) {
	s := p.current.Load()
	now := p.now()
	if !s.validPeer(peer, now) || peer.id.Role != Mount {
		return nil, cg.Denied
	}
	if r.Operation != cg.ReadThrough && r.Operation != cg.SubmitLoad {
		return nil, cg.Denied
	}
	b, err := s.authorize(peer.id, r.Operation, r, now)
	if err != nil {
		return nil, err
	}
	path := "through"
	if r.Operation == cg.SubmitLoad {
		path = "load"
	}
	return p.withSource(ctx, s, b, path, r, func(t time.Time) bool { return s.validPeer(peer, t) }, meter)
}

// SourceRead measures the object call and encoded bytes consumed by one read.
type SourceRead struct{ Gets, Bytes uint64 }

func (b VolumeBinding) readBlock(ctx context.Context, r cg.Request, now time.Time, meter *SourceRead) ([]byte, error) {
	if !b.Source.expires.IsZero() && !now.Before(b.Source.expires) {
		return nil, cg.Denied
	}
	ctx, cancel := context.WithDeadline(ctx, r.Deadline)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	k := r.Key
	name := b.Name + "/" + chunkkey.Key(k.SliceID, int(k.BlockIndex), int(k.BlockLength), b.HashPrefix)
	if meter != nil {
		meter.Gets++
	}
	body, err := b.Source.get(ctx, name)
	if err != nil {
		return nil, sourceError(err)
	}
	defer body.Close()
	codec := compress.NewCompressor(b.Compression)
	bound := int64(codec.CompressBound(int(k.BlockLength)))
	raw, err := io.ReadAll(io.LimitReader(body, bound+1))
	if meter != nil {
		meter.Bytes += uint64(len(raw))
	}
	if err != nil {
		return nil, sourceError(err)
	}
	if int64(len(raw)) > bound {
		return nil, cg.Corrupt
	}
	data := make([]byte, k.BlockLength)
	n, err := codec.Decompress(data, raw)
	if err != nil || n != len(data) {
		return nil, cg.Corrupt
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return data, nil
}

func sourceError(err error) error {
	switch {
	case errors.Is(err, cg.Denied):
		return cg.Denied
	case errors.Is(err, context.Canceled):
		return cg.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		return cg.Deadline
	case errors.Is(err, cg.Unavailable), sourceTransportFailure(err):
		return cg.Unavailable
	default:
		return errors.Join(cg.SourceError, err)
	}
}
