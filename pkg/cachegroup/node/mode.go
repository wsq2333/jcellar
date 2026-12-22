/*
 * Copyright 2026 jcellar contributors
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

package node

import (
	"errors"
	"os"
	"path/filepath"
	"strings"

	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
)

// Mode selects the single workload served by a jcellar-node process.
// The distinction lives strictly at the top layer; L1 DRAM and L2 NVMe engines
// are completely mode-agnostic and dedicate 100% of resources to this mode.
type Mode string

const (
	ModeFSCache Mode = "fs_cache"
	ModeKVCache Mode = "kv_cache"
)

const modeFileName = "node.mode"

func (m Mode) Valid() bool {
	return m == ModeFSCache || m == ModeKVCache
}

func (m Mode) DefaultEviction() string {
	if m == ModeKVCache {
		return "lru"
	}
	return "sieve"
}

func normalizeMode(m Mode) (Mode, error) {
	if m == "" {
		return ModeFSCache, nil
	}
	if !m.Valid() {
		return "", cg.Invalid
	}
	return m, nil
}

// verifyOrCreateModeFile guards against accidentally mounting a disk populated
// by the opposite mode (I7 fail-closed). Legacy non-empty directories without
// node.mode are treated as fs_cache.
func verifyOrCreateModeFile(dir string, want Mode, hasExistingData bool) error {
	path := filepath.Join(dir, modeFileName)
	raw, err := os.ReadFile(path)
	if err == nil {
		got := Mode(strings.TrimSpace(string(raw)))
		if got != want {
			return cg.Invalid
		}
		return nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if hasExistingData && want != ModeFSCache {
		return cg.Invalid
	}
	tmp, err := os.CreateTemp(dir, ".mode-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if _, err = tmp.WriteString(string(want) + "\n"); err != nil {
		_ = tmp.Close()
		return err
	}
	if err = tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmpName, path)
}
