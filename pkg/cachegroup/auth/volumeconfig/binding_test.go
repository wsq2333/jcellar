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

package volumeconfig

import (
	"testing"

	"github.com/wsq2333/jcellar/pkg/cachegroup/auth"
	meta "github.com/wsq2333/jcellar/pkg/adapter/juicefs"
)

func TestTrustedFormat(t *testing.T) {
	f := meta.Format{UUID: "00000000-0000-4000-8000-000000000001", Name: "clips", Storage: "oss", Bucket: "https://infra.oss-cn-test.aliyuncs.com/", BlockSize: 4096, HashPrefix: true}
	source, err := auth.OSSSource(auth.OSSConfig{Identity: auth.PeerIdentity{Domain: "train", Role: auth.Mount, ID: "client"}, Bucket: "infra", Volume: "clips", Endpoint: "https://oss-cn-test.aliyuncs.com", Region: "region", AccessKey: "id", SecretKey: "test"})
	if err != nil {
		t.Fatal(err)
	}
	b, err := FromFormat(&f, source, false)
	if err != nil || b.Layout.UUID[15] != 1 || b.Layout.BlockSize != 4<<20 || b.Layout.MaxSliceSize != 64<<20 || !b.HashPrefix || b.Bucket != "infra" {
		t.Fatal(b.Layout, err)
	}
	for _, change := range []func(*meta.Format){func(f *meta.Format) { f.Shards = 2 }, func(f *meta.Format) { f.EncryptKey = "configured" }, func(f *meta.Format) { f.UUID = "" }, func(f *meta.Format) { f.Bucket = "https://infra.example/other" }, func(f *meta.Format) { f.Bucket = "infra.different.example" }, func(f *meta.Format) { f.Name = "another" }} {
		other := f
		change(&other)
		if _, err := FromFormat(&other, source, false); err == nil {
			t.Fatal("accepted mismatched or unsupported format")
		}
	}
}
