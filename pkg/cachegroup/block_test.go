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

package cachegroup

import (
	"encoding/hex"
	"math"
	"testing"
)

var layout = VolumeLayout{UUID: [16]byte{6: 0x40, 8: 0x80, 15: 1}, BlockSize: 4, MaxSliceSize: 64}
var mapped = SliceMapping{ID: 42, Size: 6, Offset: 1, Length: 5}

func TestBlockVectors(t *testing.T) {
	first := BlockKey{layout.UUID, 42, 0, 4}
	tail := BlockKey{layout.UUID, 42, 1, 2}
	b := tail.Bytes()
	if hex.EncodeToString(b[:]) != "00000000000040008000000000000001000000000000002a0000000100000002" {
		t.Fatal(b)
	}
	source := map[BlockKey]string{first: "ABCD", tail: "EF"}
	for _, tc := range []struct {
		m         SliceMapping
		off, want uint32
		expected  string
	}{{mapped, 2, 3, "DEF"}, {mapped, 4, 3, "F"}, {mapped, 5, 3, ""}, {mapped, 1, 0, ""},
		{SliceMapping{}, 0, 1, ""}, {SliceMapping{Length: 3}, 1, 2, "\x00\x00"},
	} {
		var got []byte
		for used := uint32(0); used < tc.want; {
			k, r, err := tc.m.Next(layout, tc.off+used, tc.want-used)
			if err != nil {
				t.Fatal(err)
			}
			if r.Length == 0 {
				break
			}
			if k.SliceID == 0 {
				got = append(got, make([]byte, r.Length)...)
			} else {
				got = append(got, source[k][r.Offset:r.Offset+r.Length]...)
			}
			used += r.Length
		}
		if string(got) != tc.expected {
			t.Fatalf("offset %d: got %q, want %q", tc.off, got, tc.expected)
		}
	}
	for _, id := range []uint64{43, 44} {
		m := mapped
		m.ID = id
		k, _, err := m.Next(layout, 3, 1)
		if err != nil || k.Bytes() == b || k.SliceID != id {
			t.Fatal(k, err)
		}
	}
	v := layout
	v.UUID[15] = 2
	k, _, err := mapped.Next(v, 3, 1)
	if err != nil || k.Bytes() == b {
		t.Fatal(k, err)
	}
	m := mapped
	m.Offset = math.MaxUint32
	if _, _, err = m.Next(layout, 0, 1); err != Invalid {
		t.Fatal(err)
	}
}
