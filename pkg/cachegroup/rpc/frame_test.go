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

package rpc

import (
	"bytes"
	"testing"
	"time"

	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
)

func TestFrameHeaderRoundTripAndRejection(t *testing.T) {
	in := FrameHeader{
		Op:             OpReadCached,
		Flags:          FlagEndStream,
		Status:         WireData,
		StreamID:       42,
		BodyLen:        MaxFramePayload,
		DeadlineUnixMs: time.Now().Add(time.Second).UnixMilli(),
	}
	var raw [HeaderSize]byte
	in.Encode(&raw)

	got, st := DecodeHeader(&raw)
	if st != cg.OK || got != in {
		t.Fatalf("round-trip failed: st=%s got=%+v want=%+v", st, got, in)
	}

	// Bad magic.
	bad := raw
	bad[0] = 'X'
	if _, st = DecodeHeader(&bad); st != cg.Corrupt {
		t.Fatalf("bad magic: got %s, want Corrupt", st)
	}
	// Bad version.
	bad = raw
	bad[2] = 99
	if _, st = DecodeHeader(&bad); st != cg.Unsupported {
		t.Fatalf("bad version: got %s, want Unsupported", st)
	}
	// Flip payload length byte without updating CRC -> Corrupt.
	bad = raw
	bad[19] ^= 1
	if _, st = DecodeHeader(&bad); st != cg.Corrupt {
		t.Fatalf("corrupt CRC: got %s, want Corrupt", st)
	}
	// Valid CRC but oversized BodyLen -> Invalid (OOM protection, I11-a).
	over := in
	over.BodyLen = MaxFramePayload + 1
	over.Encode(&bad)
	if _, st = DecodeHeader(&bad); st != cg.Invalid {
		t.Fatalf("oversized bodyLen: got %s, want Invalid", st)
	}
	// Unknown flag bit -> Invalid.
	unk := in
	unk.Flags = 1 << 15
	unk.Encode(&bad)
	if _, st = DecodeHeader(&bad); st != cg.Invalid {
		t.Fatalf("unknown flag: got %s, want Invalid", st)
	}
	// Reserved compressed flag -> Unsupported.
	comp := in
	comp.Flags = FlagCompressed
	comp.Encode(&bad)
	if _, st = DecodeHeader(&bad); st != cg.Unsupported {
		t.Fatalf("compressed flag: got %s, want Unsupported", st)
	}
}

func TestPOSIXAndKVCodecsRoundTrip(t *testing.T) {
	deadline := time.UnixMilli(time.Now().Add(5 * time.Second).UnixMilli())
	pr := cg.Request{
		Major:     cg.ProtocolMajor,
		Operation: cg.ReadCached,
		GroupID:   "train-group-a",
		Key: cg.BlockKey{
			VolumeUUID:  [16]byte{1, 2, 3, 4, 5},
			SliceID:     99,
			BlockIndex:  2,
			BlockLength: 4096,
		},
		Range:        cg.BlockRange{Offset: 128, Length: 512},
		Deadline:     deadline,
		SeenRevision: 7,
	}
	raw, st := EncodePOSIXRequest(pr)
	if st != cg.OK {
		t.Fatalf("encode posix: %s", st)
	}
	gotPR, st := DecodePOSIXRequest(OpReadCached, deadline.UnixMilli(), raw)
	if st != cg.OK || gotPR != pr {
		t.Fatalf("decode posix mismatch: st=%s got=%+v want=%+v", st, gotPR, pr)
	}
	// Trailing byte rejected.
	if _, st = DecodePOSIXRequest(OpReadCached, deadline.UnixMilli(), append(raw, 0)); st != cg.Invalid {
		t.Fatalf("trailing byte accepted: %s", st)
	}

	pool := cg.PoolIDFromName("kv-pool")
	sig := cg.ModelSpec{ModelName: "m", WeightVersion: "1", KVBlockTokens: 16}.Signature()
	kvKey := cg.KVKey{PoolID: pool, ModelSig: sig, ChunkHash: cg.ChainChunkHash([16]byte{}, []uint32{1, 2})}

	// KVExists
	enc, st := EncodeKVExistsRequest("g", kvKey)
	if st != cg.OK {
		t.Fatal(st)
	}
	g, k, st := DecodeKVExistsRequest(enc)
	if st != cg.OK || g != "g" || k != kvKey {
		t.Fatalf("KVExists round-trip: %s %s %+v", st, g, k)
	}

	// KVBatchExists
	keys := []cg.KVKey{kvKey, kvKey.WithShard(1, cg.KVFlagParity)}
	enc, st = EncodeKVBatchExistsRequest("g", keys)
	if st != cg.OK {
		t.Fatal(st)
	}
	g, gotKeys, st := DecodeKVBatchExistsRequest(enc)
	if st != cg.OK || g != "g" || len(gotKeys) != 2 || gotKeys[0] != keys[0] || gotKeys[1] != keys[1] {
		t.Fatalf("KVBatchExists round-trip failed: %s", st)
	}

	// KVGet
	enc, st = EncodeKVGetRequest("g", kvKey, cg.BlockRange{Offset: 4, Length: 64})
	if st != cg.OK {
		t.Fatal(st)
	}
	g, k, rng, st := DecodeKVGetRequest(enc)
	if st != cg.OK || g != "g" || k != kvKey || rng != (cg.BlockRange{Offset: 4, Length: 64}) {
		t.Fatalf("KVGet round-trip failed: %s", st)
	}

	// KVPut
	payload := []byte("hello-kv-cache")
	enc, st = EncodeKVPutRequest("g", kvKey, payload)
	if st != cg.OK {
		t.Fatal(st)
	}
	g, k, gotPayload, st := DecodeKVPutRequest(enc)
	if st != cg.OK || g != "g" || k != kvKey || !bytes.Equal(gotPayload, payload) {
		t.Fatalf("KVPut round-trip failed: %s", st)
	}

	// Status list
	inSt := []cg.Status{cg.Resident, cg.Miss, cg.Denied, StatusConflict}
	enc, st = EncodeStatusList(inSt)
	if st != cg.OK {
		t.Fatal(st)
	}
	outSt, st := DecodeStatusList(enc)
	if st != cg.OK || len(outSt) != len(inSt) {
		t.Fatalf("StatusList round-trip failed: %s", st)
	}
	for i := range inSt {
		if outSt[i] != inSt[i] {
			t.Fatalf("status[%d]: got %s want %s", i, outSt[i], inSt[i])
		}
	}
}

func TestBufRefIdempotentRelease(t *testing.T) {
	b := AcquireBuf(1024)
	if len(b.Bytes) != 1024 {
		t.Fatalf("unexpected len %d", len(b.Bytes))
	}
	b.Release()
	b.Release() // must not panic or double-put
}
