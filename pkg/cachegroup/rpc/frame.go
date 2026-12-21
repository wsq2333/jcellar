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

// Package rpc implements the 32-byte binary multiplexed mTLS transport for jcellar.
package rpc

import (
	"encoding/binary"
	"hash/crc32"
	"time"

	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
)

const (
	Magic0          byte = 'J'
	Magic1          byte = 'C'
	Version         byte = 1
	HeaderSize           = 32
	MaxFramePayload      = 256 << 10 // 256 KiB per frame to mitigate HOL blocking
	MaxMessageBytes      = 16 << 20  // 16 MiB total message/block cap
	MaxGroupIDLen        = 255
	MaxBatchCount        = 1024
)

// Op identifies the RPC operation encoded in a frame header.
type Op uint8

const (
	OpControl       Op = 0x00 // Ping / connection-level control frames
	OpReadCached    Op = 0x01
	OpReadThrough   Op = 0x02
	OpSubmitLoad    Op = 0x03
	OpKVExists      Op = 0x10
	OpKVBatchExists Op = 0x11
	OpKVGet         Op = 0x12
	OpKVBatchGet    Op = 0x13
	OpKVPut         Op = 0x14
	OpKVBatchPut    Op = 0x15
	OpKVRepair      Op = 0x16 // Reserved for Phase 2 EC best-effort repair
)

// Frame header flags (big-endian uint16).
const (
	FlagEndStream  uint16 = 1 << 0
	FlagReset      uint16 = 1 << 1
	FlagCompressed uint16 = 1 << 2 // Reserved; rejected with Unsupported in v1
	FlagPing       uint16 = 1 << 3
	knownFlagMask  uint16 = FlagEndStream | FlagReset | FlagCompressed | FlagPing
)

// StatusConflict indicates an immutable KV key was written with differing bytes.
const StatusConflict cg.Status = "Conflict"

const (
	WireOK          uint16 = 0
	WireData        uint16 = 1
	WireMiss        uint16 = 2
	WireAccepted    uint16 = 3
	WireResident    uint16 = 4
	WireCorrupt     uint16 = 5
	WireDenied      uint16 = 6
	WireInvalid     uint16 = 7
	WireUnsupported uint16 = 8
	WireUnavailable uint16 = 9
	WireBusy        uint16 = 10
	WireStaleRoute  uint16 = 11
	WireSourceError uint16 = 12
	WireDeadline    uint16 = 13
	WireCanceled    uint16 = 14
	WireConflict    uint16 = 15
)

var crc32cTable = crc32.MakeTable(crc32.Castagnoli)

func EncodeStatus(s cg.Status) uint16 {
	switch s {
	case cg.OK:
		return WireOK
	case cg.Data:
		return WireData
	case cg.Miss:
		return WireMiss
	case cg.Accepted:
		return WireAccepted
	case cg.Resident:
		return WireResident
	case cg.Corrupt:
		return WireCorrupt
	case cg.Denied:
		return WireDenied
	case cg.Invalid:
		return WireInvalid
	case cg.Unsupported:
		return WireUnsupported
	case cg.Unavailable:
		return WireUnavailable
	case cg.Busy:
		return WireBusy
	case cg.StaleRoute:
		return WireStaleRoute
	case cg.SourceError:
		return WireSourceError
	case cg.Deadline:
		return WireDeadline
	case cg.Canceled:
		return WireCanceled
	case StatusConflict:
		return WireConflict
	default:
		return WireInvalid
	}
}

func DecodeStatus(code uint16) (cg.Status, bool) {
	switch code {
	case WireOK:
		return cg.OK, true
	case WireData:
		return cg.Data, true
	case WireMiss:
		return cg.Miss, true
	case WireAccepted:
		return cg.Accepted, true
	case WireResident:
		return cg.Resident, true
	case WireCorrupt:
		return cg.Corrupt, true
	case WireDenied:
		return cg.Denied, true
	case WireInvalid:
		return cg.Invalid, true
	case WireUnsupported:
		return cg.Unsupported, true
	case WireUnavailable:
		return cg.Unavailable, true
	case WireBusy:
		return cg.Busy, true
	case WireStaleRoute:
		return cg.StaleRoute, true
	case WireSourceError:
		return cg.SourceError, true
	case WireDeadline:
		return cg.Deadline, true
	case WireCanceled:
		return cg.Canceled, true
	case WireConflict:
		return StatusConflict, true
	default:
		return cg.Unsupported, false
	}
}

func OpFromPOSIX(op cg.Operation) (Op, bool) {
	switch op {
	case cg.ReadCached:
		return OpReadCached, true
	case cg.ReadThrough:
		return OpReadThrough, true
	case cg.SubmitLoad:
		return OpSubmitLoad, true
	default:
		return 0, false
	}
}

func (op Op) ToPOSIX() (cg.Operation, bool) {
	switch op {
	case OpReadCached:
		return cg.ReadCached, true
	case OpReadThrough:
		return cg.ReadThrough, true
	case OpSubmitLoad:
		return cg.SubmitLoad, true
	default:
		return "", false
	}
}

// IsKnownRequestOp reports whether op is a recognized client request opcode.
func IsKnownRequestOp(op Op) bool {
	switch op {
	case OpReadCached, OpReadThrough, OpSubmitLoad,
		OpKVExists, OpKVBatchExists, OpKVGet, OpKVBatchGet,
		OpKVPut, OpKVBatchPut, OpKVRepair:
		return true
	default:
		return false
	}
}

// Priority classifies frames for the multiplexed connection writer.
// Higher numeric value is drained first to protect small probes from bulk data.
func (op Op) priority(flags uint16) int {
	if flags&(FlagPing|FlagReset) != 0 || op == OpControl {
		return 2
	}
	switch op {
	case OpKVExists, OpKVBatchExists:
		return 2
	case OpReadCached, OpReadThrough, OpKVGet, OpKVBatchGet:
		return 1
	default:
		return 0
	}
}

// FrameHeader is the fixed 32-byte big-endian wire header:
//   [0:2]   Magic ("JC")
//   [2]     Ver (1)
//   [3]     Op
//   [4:6]   Flags
//   [6:8]   Status
//   [8:16]  StreamID
//   [16:20] BodyLen (<= MaxFramePayload)
//   [20:24] HeaderCRC32C over [0:20] || [24:32]
//   [24:32] DeadlineUnixMs
type FrameHeader struct {
	Op             Op
	Flags          uint16
	Status         uint16
	StreamID       uint64
	BodyLen        uint32
	DeadlineUnixMs int64
}

func headerCRC(hdr *[HeaderSize]byte) uint32 {
	c := crc32.Update(0, crc32cTable, hdr[0:20])
	return crc32.Update(c, crc32cTable, hdr[24:32])
}

func (h FrameHeader) Encode(dst *[HeaderSize]byte) {
	dst[0] = Magic0
	dst[1] = Magic1
	dst[2] = Version
	dst[3] = byte(h.Op)
	binary.BigEndian.PutUint16(dst[4:6], h.Flags)
	binary.BigEndian.PutUint16(dst[6:8], h.Status)
	binary.BigEndian.PutUint64(dst[8:16], h.StreamID)
	binary.BigEndian.PutUint32(dst[16:20], h.BodyLen)
	binary.BigEndian.PutUint64(dst[24:32], uint64(h.DeadlineUnixMs))
	binary.BigEndian.PutUint32(dst[20:24], headerCRC(dst))
}

func DecodeHeader(src *[HeaderSize]byte) (FrameHeader, cg.Status) {
	if src[0] != Magic0 || src[1] != Magic1 {
		return FrameHeader{}, cg.Corrupt
	}
	if src[2] != Version {
		return FrameHeader{}, cg.Unsupported
	}
	wantCRC := binary.BigEndian.Uint32(src[20:24])
	if headerCRC(src) != wantCRC {
		return FrameHeader{}, cg.Corrupt
	}
	flags := binary.BigEndian.Uint16(src[4:6])
	if flags&^knownFlagMask != 0 {
		return FrameHeader{}, cg.Invalid
	}
	if flags&FlagCompressed != 0 {
		return FrameHeader{}, cg.Unsupported
	}
	bodyLen := binary.BigEndian.Uint32(src[16:20])
	if bodyLen > MaxFramePayload {
		return FrameHeader{}, cg.Invalid
	}
	return FrameHeader{
		Op:             Op(src[3]),
		Flags:          flags,
		Status:         binary.BigEndian.Uint16(src[6:8]),
		StreamID:       binary.BigEndian.Uint64(src[8:16]),
		BodyLen:        bodyLen,
		DeadlineUnixMs: int64(binary.BigEndian.Uint64(src[24:32])),
	}, cg.OK
}

// EncodePOSIXRequest encodes: [1B GroupLen][GroupID][32B POSIXKey][4B Off][4B Len][8B SeenRev].
func EncodePOSIXRequest(r cg.Request) ([]byte, cg.Status) {
	if len(r.GroupID) == 0 || len(r.GroupID) > MaxGroupIDLen {
		return nil, cg.Invalid
	}
	if _, ok := OpFromPOSIX(r.Operation); !ok {
		return nil, cg.Unsupported
	}
	n := 1 + len(r.GroupID) + 32 + 4 + 4 + 8
	buf := make([]byte, n)
	buf[0] = byte(len(r.GroupID))
	pos := 1 + copy(buf[1:], r.GroupID)
	kb := r.Key.Bytes()
	pos += copy(buf[pos:], kb[:])
	binary.BigEndian.PutUint32(buf[pos:pos+4], r.Range.Offset)
	binary.BigEndian.PutUint32(buf[pos+4:pos+8], r.Range.Length)
	binary.BigEndian.PutUint64(buf[pos+8:pos+16], r.SeenRevision)
	return buf, cg.OK
}

func DecodePOSIXRequest(op Op, deadlineMs int64, body []byte) (cg.Request, cg.Status) {
	cgOp, ok := op.ToPOSIX()
	if !ok {
		return cg.Request{}, cg.Unsupported
	}
	if len(body) < 1 {
		return cg.Request{}, cg.Invalid
	}
	gLen := int(body[0])
	const fixedTail = 32 + 4 + 4 + 8
	if gLen == 0 || len(body) != 1+gLen+fixedTail {
		return cg.Request{}, cg.Invalid
	}
	group := string(body[1 : 1+gLen])
	pos := 1 + gLen
	var k cg.BlockKey
	copy(k.VolumeUUID[:], body[pos:pos+16])
	k.SliceID = binary.BigEndian.Uint64(body[pos+16 : pos+24])
	k.BlockIndex = binary.BigEndian.Uint32(body[pos+24 : pos+28])
	k.BlockLength = binary.BigEndian.Uint32(body[pos+28 : pos+32])
	pos += 32
	rng := cg.BlockRange{
		Offset: binary.BigEndian.Uint32(body[pos : pos+4]),
		Length: binary.BigEndian.Uint32(body[pos+4 : pos+8]),
	}
	seen := binary.BigEndian.Uint64(body[pos+8 : pos+16])
	var dl time.Time
	if deadlineMs > 0 {
		dl = time.UnixMilli(deadlineMs)
	}
	return cg.Request{
		Operation:    cgOp,
		Major:        cg.ProtocolMajor,
		GroupID:      group,
		Key:          k,
		Range:        rng,
		Deadline:     dl,
		SeenRevision: seen,
	}, cg.OK
}

func appendGroup(dst []byte, group string) ([]byte, cg.Status) {
	if len(group) == 0 || len(group) > MaxGroupIDLen {
		return nil, cg.Invalid
	}
	dst = append(dst, byte(len(group)))
	dst = append(dst, group...)
	return dst, cg.OK
}

func readGroup(body []byte) (string, []byte, cg.Status) {
	if len(body) < 1 {
		return "", nil, cg.Invalid
	}
	gLen := int(body[0])
	if gLen == 0 || len(body) < 1+gLen {
		return "", nil, cg.Invalid
	}
	return string(body[1 : 1+gLen]), body[1+gLen:], cg.OK
}

// KVExists: [1B GroupLen][GroupID][48B KVKey]
func EncodeKVExistsRequest(group string, key cg.KVKey) ([]byte, cg.Status) {
	if s := key.Validate(); s != cg.OK {
		return nil, s
	}
	out, s := appendGroup(make([]byte, 0, 1+len(group)+cg.KVKeySize), group)
	if s != cg.OK {
		return nil, s
	}
	kb := key.Bytes()
	return append(out, kb[:]...), cg.OK
}

func DecodeKVExistsRequest(body []byte) (string, cg.KVKey, cg.Status) {
	group, tail, s := readGroup(body)
	if s != cg.OK {
		return "", cg.KVKey{}, s
	}
	k, s := cg.DecodeKVKey(tail)
	return group, k, s
}

// KVBatchExists: [1B GroupLen][GroupID][2B Count][Count*48B KVKey]
func EncodeKVBatchExistsRequest(group string, keys []cg.KVKey) ([]byte, cg.Status) {
	if len(keys) == 0 || len(keys) > MaxBatchCount {
		return nil, cg.Invalid
	}
	out, s := appendGroup(make([]byte, 0, 1+len(group)+2+len(keys)*cg.KVKeySize), group)
	if s != cg.OK {
		return nil, s
	}
	out = binary.BigEndian.AppendUint16(out, uint16(len(keys)))
	for _, k := range keys {
		if s = k.Validate(); s != cg.OK {
			return nil, s
		}
		kb := k.Bytes()
		out = append(out, kb[:]...)
	}
	return out, cg.OK
}

func DecodeKVBatchExistsRequest(body []byte) (string, []cg.KVKey, cg.Status) {
	group, tail, s := readGroup(body)
	if s != cg.OK || len(tail) < 2 {
		return "", nil, cg.Invalid
	}
	count := int(binary.BigEndian.Uint16(tail[:2]))
	tail = tail[2:]
	if count == 0 || count > MaxBatchCount || len(tail) != count*cg.KVKeySize {
		return "", nil, cg.Invalid
	}
	keys := make([]cg.KVKey, count)
	for i := range count {
		k, st := cg.DecodeKVKey(tail[i*cg.KVKeySize : (i+1)*cg.KVKeySize])
		if st != cg.OK {
			return "", nil, st
		}
		keys[i] = k
	}
	return group, keys, cg.OK
}

// KVGet: [1B GroupLen][GroupID][48B KVKey][4B Offset][4B Length]
func EncodeKVGetRequest(group string, key cg.KVKey, rng cg.BlockRange) ([]byte, cg.Status) {
	if s := key.Validate(); s != cg.OK {
		return nil, s
	}
	out, s := appendGroup(make([]byte, 0, 1+len(group)+cg.KVKeySize+8), group)
	if s != cg.OK {
		return nil, s
	}
	kb := key.Bytes()
	out = append(out, kb[:]...)
	out = binary.BigEndian.AppendUint32(out, rng.Offset)
	out = binary.BigEndian.AppendUint32(out, rng.Length)
	return out, cg.OK
}

func DecodeKVGetRequest(body []byte) (string, cg.KVKey, cg.BlockRange, cg.Status) {
	group, tail, s := readGroup(body)
	if s != cg.OK || len(tail) != cg.KVKeySize+8 {
		return "", cg.KVKey{}, cg.BlockRange{}, cg.Invalid
	}
	k, s := cg.DecodeKVKey(tail[:cg.KVKeySize])
	if s != cg.OK {
		return "", cg.KVKey{}, cg.BlockRange{}, s
	}
	rng := cg.BlockRange{
		Offset: binary.BigEndian.Uint32(tail[cg.KVKeySize : cg.KVKeySize+4]),
		Length: binary.BigEndian.Uint32(tail[cg.KVKeySize+4 : cg.KVKeySize+8]),
	}
	return group, k, rng, cg.OK
}

// KVPut: [1B GroupLen][GroupID][48B KVKey][4B DataLen][Bytes]
func EncodeKVPutRequest(group string, key cg.KVKey, data []byte) ([]byte, cg.Status) {
	if s := key.Validate(); s != cg.OK {
		return nil, s
	}
	if len(data) == 0 || len(data) > MaxMessageBytes {
		return nil, cg.Invalid
	}
	out, s := appendGroup(make([]byte, 0, 1+len(group)+cg.KVKeySize+4+len(data)), group)
	if s != cg.OK {
		return nil, s
	}
	kb := key.Bytes()
	out = append(out, kb[:]...)
	out = binary.BigEndian.AppendUint32(out, uint32(len(data)))
	return append(out, data...), cg.OK
}

func DecodeKVPutRequest(body []byte) (string, cg.KVKey, []byte, cg.Status) {
	group, tail, s := readGroup(body)
	if s != cg.OK || len(tail) < cg.KVKeySize+4 {
		return "", cg.KVKey{}, nil, cg.Invalid
	}
	k, s := cg.DecodeKVKey(tail[:cg.KVKeySize])
	if s != cg.OK {
		return "", cg.KVKey{}, nil, s
	}
	dataLen := int(binary.BigEndian.Uint32(tail[cg.KVKeySize : cg.KVKeySize+4]))
	payload := tail[cg.KVKeySize+4:]
	if dataLen == 0 || dataLen > MaxMessageBytes || len(payload) != dataLen {
		return "", cg.KVKey{}, nil, cg.Invalid
	}
	return group, k, payload, cg.OK
}

// EncodeStatusList / DecodeStatusList encode compact per-item batch status codes (1 byte each).
func EncodeStatusList(statuses []cg.Status) ([]byte, cg.Status) {
	out := make([]byte, len(statuses))
	for i, s := range statuses {
		code := EncodeStatus(s)
		if code > 255 {
			return nil, cg.Invalid
		}
		out[i] = byte(code)
	}
	return out, cg.OK
}

func DecodeStatusList(body []byte) ([]cg.Status, cg.Status) {
	out := make([]cg.Status, len(body))
	for i, b := range body {
		s, ok := DecodeStatus(uint16(b))
		if !ok {
			return nil, cg.Unsupported
		}
		out[i] = s
	}
	return out, cg.OK
}
