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

package juicefs

// ChunkSize matches the logical JuiceFS chunk size (64 MiB).
const ChunkSize = 1 << 26

// Tier mirrors the minimal subset of JuiceFS object.Tier used for binding validation.
type Tier struct {
	ID uint8  `json:"id,omitempty"`
	Sc string `json:"sc,omitempty"`
}

// Tiers mirrors JuiceFS object.Tiers keyed by tier ID.
type Tiers map[uint8]Tier

// NewTiers builds a default single-tier map for tier 0.
func NewTiers(defaultSc string) Tiers {
	return Tiers{0: {ID: 0, Sc: defaultSc}}
}

// Format mirrors the JSON-compatible subset of JuiceFS meta.Format needed by
// jcellar volume bindings.
type Format struct {
	Name        string
	UUID        string
	Storage     string
	Tiers       Tiers
	Bucket      string
	BlockSize   int
	Compression string `json:",omitempty"`
	Shards      int    `json:",omitempty"`
	HashPrefix  bool   `json:",omitempty"`
	EncryptKey  string `json:",omitempty"`
}
