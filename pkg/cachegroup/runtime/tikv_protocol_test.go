//go:build !notikv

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
	"os"
	"strings"
	"testing"

	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
)

func TestTiKVMountProbe(t *testing.T) {
	endpoints := os.Getenv("JUICEFS_T09_PD")
	if endpoints == "" {
		t.Skip("requires JUICEFS_T09_PD for disposable TiKV")
	}
	pd := strings.Split(endpoints, ",")
	t.Run("single-v1", func(t *testing.T) { testMountProbe(t, pd, false, cg.RingSpecV1) })
	t.Run("sharded-v1", func(t *testing.T) { testMountProbe(t, pd, true, cg.RingSpecV1) })
	t.Run("sharded-v2", func(t *testing.T) { testMountProbe(t, pd, true, cg.RingSpecV2) })
}
