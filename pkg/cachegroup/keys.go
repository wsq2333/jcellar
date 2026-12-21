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

package cachegroup

import (
	"crypto/sha256"
	"encoding/binary"
)

// Namespace isolates cache workloads sharing the same storage pool.
type Namespace uint8

const (
	NsPOSIX   Namespace = 1 // Read-only POSIX block cache (JuiceFS-compatible 32B key)
	NsKVCache Namespace = 2 // Metadata-free LLM KV cache (48B key)
)

func (ns Namespace) Valid() bool {
	return ns == NsPOSIX || ns == NsKVCache
}

func (ns Namespace) String() string {
	switch ns {
	case NsPOSIX:
		return "posix"
	case NsKVCache:
		return "kvcache"
	default:
		return "unknown"
	}
}

// POSIXKey aliases BlockKey to preserve the exact v1 32-byte encoding.
type POSIXKey = BlockKey

// KVKeySize is the fixed canonical wire size of KVKey.
const KVKeySize = 48

// KVFlagParity marks Reed-Solomon parity shards (reserved for Phase 2 EC).
const KVFlagParity uint8 = 1 << 0

// KVKey identifies an immutable KV cache block without directory metadata.
// Layout (48 bytes, big-endian):
//   [0:8]   PoolID
//   [8:24]  ModelSig
//   [24:40] ChunkHash (chained prefix hash)
//   [40:44] SubID (layer group; 0 for page_first)
//   [44]    ShardIndex (0 for R=1; 0..1 for R=2; 0..K+M-1 for Phase 2 EC)
//   [45]    Flags (bit0 = parity)
//   [46:48] Reserved (must be 0)
type KVKey struct {
	PoolID     [8]byte
	ModelSig   [16]byte
	ChunkHash  [16]byte
	SubID      uint32
	ShardIndex uint8
	Flags      uint8
	Reserved   uint16
}

// Bytes returns the fixed 48-byte big-endian encoding of k.
func (k KVKey) Bytes() [KVKeySize]byte {
	var b [KVKeySize]byte
	copy(b[0:8], k.PoolID[:])
	copy(b[8:24], k.ModelSig[:])
	copy(b[24:40], k.ChunkHash[:])
	binary.BigEndian.PutUint32(b[40:44], k.SubID)
	b[44] = k.ShardIndex
	b[45] = k.Flags
	binary.BigEndian.PutUint16(b[46:48], k.Reserved)
	return b
}

// DecodeKVKey parses a 48-byte canonical KVKey and validates its invariants.
func DecodeKVKey(raw []byte) (KVKey, Status) {
	if len(raw) != KVKeySize {
		return KVKey{}, Invalid
	}
	var k KVKey
	copy(k.PoolID[:], raw[0:8])
	copy(k.ModelSig[:], raw[8:24])
	copy(k.ChunkHash[:], raw[24:40])
	k.SubID = binary.BigEndian.Uint32(raw[40:44])
	k.ShardIndex = raw[44]
	k.Flags = raw[45]
	k.Reserved = binary.BigEndian.Uint16(raw[46:48])
	if s := k.Validate(); s != OK {
		return KVKey{}, s
	}
	return k, OK
}

// Validate checks structural invariants required for safe isolation (I8).
func (k KVKey) Validate() Status {
	if k.PoolID == ([8]byte{}) || k.ModelSig == ([16]byte{}) || k.Reserved != 0 {
		return Invalid
	}
	if k.Flags&^KVFlagParity != 0 {
		return Invalid
	}
	return OK
}

// StripeKey zeroes ShardIndex and Flags so all replicas/shards of the same
// logical KV block share a single base ring coordinate.
func (k KVKey) StripeKey() KVKey {
	k.ShardIndex = 0
	k.Flags = 0
	return k
}

// WithShard returns a copy of k stamped with the given shard index and flags.
func (k KVKey) WithShard(index, flags uint8) KVKey {
	k.ShardIndex = index
	k.Flags = flags
	return k
}

// PoolIDFromName deterministically derives an 8-byte PoolID from a pool name.
func PoolIDFromName(name string) [8]byte {
	sum := sha256.Sum256([]byte("jcellar-pool\x00" + name))
	var out [8]byte
	copy(out[:], sum[:8])
	return out
}

// ModelSpec defines the compatibility signature bound into every KVKey (I8).
// Any change to model identity, weights, dtype, parallelism, or block tokens
// produces a distinct ModelSig.
type ModelSpec struct {
	ModelName      string
	WeightVersion  string
	DType          string
	TPLayout       string
	PPLayout       string
	KVBlockTokens  uint32
}

// Signature computes a deterministic 16-byte SHA-256 prefix over length-prefixed
// fields to prevent ambiguity across field boundaries.
func (m ModelSpec) Signature() [16]byte {
	h := sha256.New()
	writeLenStr := func(s string) {
		var lenBuf [4]byte
		binary.BigEndian.PutUint32(lenBuf[:], uint32(len(s)))
		h.Write(lenBuf[:])
		h.Write([]byte(s))
	}
	h.Write([]byte("jcellar-model-sig-v1"))
	writeLenStr(m.ModelName)
	writeLenStr(m.WeightVersion)
	writeLenStr(m.DType)
	writeLenStr(m.TPLayout)
	writeLenStr(m.PPLayout)
	var tokBuf [4]byte
	binary.BigEndian.PutUint32(tokBuf[:], m.KVBlockTokens)
	h.Write(tokBuf[:])
	var out [16]byte
	copy(out[:], h.Sum(nil)[:16])
	return out
}

// ChainChunkHash derives the next prefix-chained chunk hash from the previous
// chunk's hash (zero for chunk 0) and the token IDs in the current block.
func ChainChunkHash(prev [16]byte, tokens []uint32) [16]byte {
	h := sha256.New()
	h.Write([]byte("jcellar-kv-chunk-v1"))
	h.Write(prev[:])
	var buf [4]byte
	binary.BigEndian.PutUint32(buf[:], uint32(len(tokens)))
	h.Write(buf[:])
	for _, tok := range tokens {
		binary.BigEndian.PutUint32(buf[:], tok)
		h.Write(buf[:])
	}
	var out [16]byte
	copy(out[:], h.Sum(nil)[:16])
	return out
}

// CanonicalKey wraps either a POSIXKey (v1 32B) or KVKey (48B) for routing.
type CanonicalKey struct {
	Namespace Namespace
	POSIX     POSIXKey
	KV        KVKey
}

// NewPOSIXKey wraps a v1 BlockKey as a CanonicalKey.
func NewPOSIXKey(k POSIXKey) CanonicalKey {
	return CanonicalKey{Namespace: NsPOSIX, POSIX: k}
}

// NewKVKey wraps a KVKey as a CanonicalKey.
func NewKVKey(k KVKey) CanonicalKey {
	return CanonicalKey{Namespace: NsKVCache, KV: k}
}

// Validate checks namespace tagging and inner key invariants.
func (c CanonicalKey) Validate() Status {
	switch c.Namespace {
	case NsPOSIX:
		return OK
	case NsKVCache:
		return c.KV.Validate()
	default:
		return Invalid
	}
}

// HashInput returns the domain-separated coordinate input for consistent hashing.
// Domain 0 is POSIX (byte-identical to v1 blockCoordinate).
// Domain 1 is reserved for node virtual-point coordinates in ring.go.
// Domain 2 is KV Cache (routed by StripeKey so shards share a base coordinate).
func (c CanonicalKey) HashInput() ([]byte, Status) {
	switch c.Namespace {
	case NsPOSIX:
		raw := c.POSIX.Bytes()
		out := make([]byte, 1+len(raw))
		out[0] = 0
		copy(out[1:], raw[:])
		return out, OK
	case NsKVCache:
		if s := c.KV.Validate(); s != OK {
			return nil, s
		}
		raw := c.KV.StripeKey().Bytes()
		out := make([]byte, 1+len(raw))
		out[0] = 2
		copy(out[1:], raw[:])
		return out, OK
	default:
		return nil, Invalid
	}
}
