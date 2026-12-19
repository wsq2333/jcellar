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

// Package volumeconfig resolves the physical namespace from a trusted JuiceFS
// format before a cache-group policy is published.
package volumeconfig

import (
	"net/url"
	"strings"

	"github.com/google/uuid"
	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
	"github.com/wsq2333/jcellar/pkg/cachegroup/auth"
	meta "github.com/wsq2333/jcellar/pkg/adapter/juicefs"
)

// FromFormat supports a single unencrypted OSS bucket. Credential fields in
// the filesystem format are never used to initialize the read-only source.
func FromFormat(f *meta.Format, source *auth.ReadOnlySource, noDirectIdentity bool) (auth.VolumeBinding, error) {
	if f == nil || !strings.EqualFold(f.Storage, "oss") || f.Shards > 1 || len(f.Tiers) > 1 || f.EncryptKey != "" || f.BlockSize <= 0 || f.BlockSize > 16<<10 {
		return auth.VolumeBinding{}, cg.Unsupported
	}
	for id, tier := range f.Tiers {
		if id != 0 || tier.ID != 0 {
			return auth.VolumeBinding{}, cg.Unsupported
		}
	}
	id, err := uuid.Parse(f.UUID)
	if err != nil || id == uuid.Nil {
		return auth.VolumeBinding{}, cg.Invalid
	}
	endpoint := f.Bucket
	if !strings.Contains(endpoint, "://") {
		endpoint = "https://" + endpoint
	}
	u, err := url.Parse(endpoint)
	if err != nil || u.Scheme != "https" || u.Host == "" || u.User != nil || u.Port() != "" || (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" {
		return auth.VolumeBinding{}, cg.Invalid
	}
	bucket, host, qualified := strings.Cut(u.Hostname(), ".")
	if source != nil && (!source.Matches(bucket, f.Name+"/chunks/") || (qualified && !source.MatchesEndpoint(host))) {
		return auth.VolumeBinding{}, cg.Denied
	}
	return auth.VolumeBinding{Layout: cg.VolumeLayout{UUID: id, BlockSize: uint32(f.BlockSize) << 10, MaxSliceSize: meta.ChunkSize}, Bucket: bucket, Name: f.Name, Compression: f.Compression, HashPrefix: f.HashPrefix, Source: source, NoDirectIdentity: noDirectIdentity}, nil
}
