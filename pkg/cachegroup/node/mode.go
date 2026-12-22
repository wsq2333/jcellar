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

// Check all accessible roots before cleaning any of them. A markerless
// legacy root is FS-only even if none of its data files are canonical.
func checkModeFile(dir string, want Mode) (bool, error) {
	raw, err := os.ReadFile(filepath.Join(dir, modeFileName))
	if err == nil {
		if Mode(strings.TrimSpace(string(raw))) != want {
			return false, cg.Invalid
		}
		return false, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return false, err
	}
	if want != ModeFSCache {
		entries, err := os.ReadDir(dir)
		if err != nil {
			return false, err
		}
		for _, e := range entries {
			if e.Name() != "node.lock" && e.Name() != ".tmp" {
				return false, cg.Invalid
			}
		}
	}
	return true, nil
}

func createModeFile(dir string, want Mode) error {
	path := filepath.Join(dir, modeFileName)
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
