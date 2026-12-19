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

// Package cachegroup defines the v1 remote block cache contracts shared by
// JuiceFS clients, cache servers and the topology service.
package cachegroup

import "encoding/binary"

// BlockKey identifies the uncompressed block within a volume.
type BlockKey struct {
	VolumeUUID  [16]byte
	SliceID     uint64
	BlockIndex  uint32
	BlockLength uint32
}

// Bytes returns the canonical v1 routing input, independent of group membership.
func (k BlockKey) Bytes() [32]byte {
	var b [32]byte
	copy(b[:16], k.VolumeUUID[:])
	binary.BigEndian.PutUint64(b[16:24], k.SliceID)
	binary.BigEndian.PutUint32(b[24:28], k.BlockIndex)
	binary.BigEndian.PutUint32(b[28:], k.BlockLength)
	return b
}

// VolumeLayout is supplied by the receiver from its configured volume.
// MaxSliceSize is the logical JuiceFS chunk size.
type VolumeLayout struct {
	UUID         [16]byte
	BlockSize    uint32
	MaxSliceSize uint32
}

func (v VolumeLayout) validateKey(k BlockKey) Status {
	if k.VolumeUUID != v.UUID {
		return Denied
	}
	start := uint64(k.BlockIndex) * uint64(v.BlockSize)
	if k.SliceID == 0 || k.BlockLength == 0 || k.BlockLength > v.BlockSize ||
		start+uint64(k.BlockLength) > uint64(v.MaxSliceSize) {
		return Invalid
	}
	return OK
}

type BlockRange struct {
	Offset uint32
	Length uint32
}

func (r BlockRange) valid(size uint32) bool {
	return r.Offset < size && r.Length > 0 && r.Length <= size-r.Offset
}

// SliceMapping describes one visible extent after the file layer resolved it.
// Size describes the underlying slice, Length the visible part starting at Offset.
type SliceMapping struct {
	ID                   uint64
	Size, Offset, Length uint32
}

// Next returns the first span of a read relative to this mapping. A zero
// length ends the read. A nonempty span with SliceID zero is a local zero fill.
func (m SliceMapping) Next(v VolumeLayout, off, want uint32) (BlockKey, BlockRange, error) {
	if want == 0 || off >= m.Length {
		return BlockKey{}, BlockRange{}, nil
	}
	length := min(want, m.Length-off)
	if m.ID == 0 {
		return BlockKey{}, BlockRange{Length: length}, nil
	}
	if v.BlockSize == 0 || m.Size > v.MaxSliceSize || m.Offset > m.Size || m.Length > m.Size-m.Offset {
		return BlockKey{}, BlockRange{}, Invalid
	}
	pos := m.Offset + off
	index := pos / v.BlockSize
	blockLen := min(v.BlockSize, m.Size-index*v.BlockSize)
	within := pos % v.BlockSize
	return BlockKey{v.UUID, m.ID, index, blockLen}, BlockRange{within, min(length, blockLen-within)}, nil
}
