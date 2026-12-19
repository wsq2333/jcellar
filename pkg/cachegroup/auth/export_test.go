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
	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
	"testing"
)

// NodeRPCPolicies provides the real two-volume T05 fixture to the external
// integration test. Only the first client can enqueue, only the second can
// read through; both may read resident blocks in the first volume.
func NodeRPCPolicies(t *testing.T) (server, producer, consumer *Policy) {
	t.Helper()
	f := newFixture(t)
	second := f.config(t, PeerIdentity{"train", Mount, "mount-B"})
	volume := f.node.Volumes[0].Layout.UUID
	f.node.Grants = []Grant{
		{f.mount.Self, "g", volume, cg.SubmitLoad}, {f.mount.Self, "g", volume, cg.ReadCached},
		{second.Self, "g", volume, cg.ReadThrough}, {second.Self, "g", volume, cg.ReadCached},
	}
	return policy(t, f.node), policy(t, f.mount), policy(t, second)
}
