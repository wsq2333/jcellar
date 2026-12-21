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
	"bytes"
	"testing"
)

func TestPOSIXKeyMatchesV1Coordinate(t *testing.T) {
	k := BlockKey{VolumeUUID: [16]byte{1, 2, 3}, SliceID: 42, BlockIndex: 1, BlockLength: 4096}
	in, st := NewPOSIXKey(k).HashInput()
	if st != OK {
		t.Fatalf("unexpected status: %s", st)
	}
	if len(in) != 33 || in[0] != 0 {
		t.Fatalf("unexpected posix hash input: len=%d domain=%d", len(in), in[0])
	}
	if got := coordinate(in); got != blockCoordinate(k) {
		t.Fatalf("coordinate mismatch: got %016x want %016x", got, blockCoordinate(k))
	}
}

func TestKVKeyEncodeDecodeAndValidation(t *testing.T) {
	pool := PoolIDFromName("prod-llm")
	sig := ModelSpec{
		ModelName:     "model-a",
		WeightVersion: "v1",
		DType:         "bf16",
		TPLayout:      "tp4",
		PPLayout:      "pp1",
		KVBlockTokens: 16,
	}.Signature()
	chunk := ChainChunkHash([16]byte{}, []uint32{1, 2, 3, 4})

	k := KVKey{
		PoolID:     pool,
		ModelSig:   sig,
		ChunkHash:  chunk,
		SubID:      7,
		ShardIndex: 1,
		Flags:      KVFlagParity,
	}
	encoded := k.Bytes()
	if len(encoded) != KVKeySize {
		t.Fatalf("expected 48 bytes, got %d", len(encoded))
	}
	decoded, st := DecodeKVKey(encoded[:])
	if st != OK || decoded != k {
		t.Fatalf("round-trip failed: status=%s decoded=%+v", st, decoded)
	}

	// StripeKey makes replicas/shards share the same routing coordinate.
	in0, st0 := NewKVKey(k.WithShard(0, 0)).HashInput()
	in1, st1 := NewKVKey(k.WithShard(1, KVFlagParity)).HashInput()
	if st0 != OK || st1 != OK || !bytes.Equal(in0, in1) || in0[0] != 2 {
		t.Fatalf("stripe hash inputs differ or wrong domain: st0=%s st1=%s dom=%d", st0, st1, in0[0])
	}

	// Validation rejects broken invariants.
	badCases := []struct {
		name string
		key  KVKey
	}{
		{"zero pool", KVKey{ModelSig: sig}},
		{"zero model sig", KVKey{PoolID: pool}},
		{"nonzero reserved", KVKey{PoolID: pool, ModelSig: sig, Reserved: 1}},
		{"unknown flag", KVKey{PoolID: pool, ModelSig: sig, Flags: 0x02}},
	}
	for _, tc := range badCases {
		if got := tc.key.Validate(); got != Invalid {
			t.Errorf("%s: got %s, want Invalid", tc.name, got)
		}
	}
	if _, st := DecodeKVKey(encoded[:47]); st != Invalid {
		t.Fatalf("short decode: got %s, want Invalid", st)
	}
	if _, st := (CanonicalKey{Namespace: 99}).HashInput(); st != Invalid {
		t.Fatalf("unknown namespace: got %s, want Invalid", st)
	}
}

func TestModelSigAndChainedChunkHash(t *testing.T) {
	base := ModelSpec{
		ModelName:     "llm-70b",
		WeightVersion: "2026-12",
		DType:         "fp8",
		TPLayout:      "tp8",
		PPLayout:      "pp1",
		KVBlockTokens: 64,
	}
	baseSig := base.Signature()

	mutations := []ModelSpec{
		func(m ModelSpec) ModelSpec { m.ModelName = "llm-70b-chat"; return m }(base),
		func(m ModelSpec) ModelSpec { m.WeightVersion = "2026-12-r2"; return m }(base),
		func(m ModelSpec) ModelSpec { m.DType = "bf16"; return m }(base),
		func(m ModelSpec) ModelSpec { m.TPLayout = "tp4"; return m }(base),
		func(m ModelSpec) ModelSpec { m.PPLayout = "pp2"; return m }(base),
		func(m ModelSpec) ModelSpec { m.KVBlockTokens = 32; return m }(base),
	}
	for i, m := range mutations {
		if m.Signature() == baseSig {
			t.Fatalf("mutation %d produced identical ModelSig", i)
		}
	}

	// Boundary framing prevents ("ab", "c") == ("a", "bc").
	a := ModelSpec{ModelName: "ab", WeightVersion: "c"}.Signature()
	b := ModelSpec{ModelName: "a", WeightVersion: "bc"}.Signature()
	if a == b {
		t.Fatal("ModelSpec framing collision detected")
	}

	// Chained hash matches on identical prefixes and diverges after fork.
	h0 := ChainChunkHash([16]byte{}, []uint32{10, 20, 30})
	h1Same := ChainChunkHash(h0, []uint32{40, 50})
	h1Same2 := ChainChunkHash(ChainChunkHash([16]byte{}, []uint32{10, 20, 30}), []uint32{40, 50})
	h1Fork := ChainChunkHash(h0, []uint32{40, 51})
	h1Reorder := ChainChunkHash(ChainChunkHash([16]byte{}, []uint32{10, 30, 20}), []uint32{40, 50})
	if h1Same != h1Same2 {
		t.Fatal("identical prefix produced different ChunkHash")
	}
	if h1Same == h1Fork || h1Same == h1Reorder {
		t.Fatal("divergent or reordered prefix collided")
	}
}
