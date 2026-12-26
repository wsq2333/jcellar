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

import "time"

const ProtocolMajor = 1

type Status string

const (
	OK          Status = "OK" // validation only
	Data        Status = "Data"
	Miss        Status = "Miss"
	Accepted    Status = "Accepted"
	Resident    Status = "Resident"
	Corrupt     Status = "Corrupt"
	Denied      Status = "Denied"
	Invalid     Status = "Invalid"
	Unsupported Status = "Unsupported"
	Unavailable Status = "Unavailable"
	Busy        Status = "Busy"
	StaleRoute  Status = "StaleRoute"
	SourceError Status = "SourceError"
	Deadline    Status = "Deadline"
	Canceled    Status = "Canceled"
)

func (s Status) Error() string { return string(s) }

type Operation string

const (
	ReadCached  Operation = "ReadCached"
	ReadThrough Operation = "ReadThrough"
	SubmitLoad  Operation = "SubmitLoad"
)

// Request is a tagged union. Only read operations have a nonzero Range.
// Authorization of the peer precedes validation, including for a cache hit.
type Request struct {
	Operation    Operation
	Major        uint32
	GroupID      string
	Key          BlockKey
	Range        BlockRange
	Deadline     time.Time
	SeenRevision uint64 // optional, diagnostic only
}

func (r Request) Validate(group string, volume VolumeLayout, now time.Time) Status {
	if r.Major != ProtocolMajor {
		return Unsupported
	}
	if group == "" || r.GroupID != group {
		return Denied
	}
	if s := volume.validateKey(r.Key); s != OK {
		return s
	}
	if r.Deadline.IsZero() {
		return Invalid
	}
	if !now.Before(r.Deadline) {
		return Deadline
	}
	switch r.Operation {
	case ReadCached, ReadThrough:
		if !r.Range.valid(r.Key.BlockLength) {
			return Invalid
		}
	case SubmitLoad:
		if r.Range != (BlockRange{}) {
			return Invalid
		}
	default:
		return Unsupported
	}
	return OK
}

type Reply struct {
	Status Status
	Bytes  []byte
}

// Result validates a peer reply before exposing bytes. Unknown or malformed
// replies fail closed, even when they carry a plausible payload.
func (r Request) Result(reply Reply) ([]byte, Status) {
	switch r.Operation {
	case ReadCached, ReadThrough, SubmitLoad:
	default:
		return nil, Unsupported
	}
	if reply.Status == Data {
		if r.Operation == SubmitLoad || !r.Range.valid(r.Key.BlockLength) {
			return nil, Invalid
		}
		if uint64(len(reply.Bytes)) != uint64(r.Range.Length) {
			return nil, Corrupt
		}
		return reply.Bytes, Data
	}
	// Discard all bytes on non-data outcomes, preserving definitive denials.
	switch reply.Status {
	case Denied, Invalid, Unsupported, Deadline, Canceled, Unavailable, Busy, StaleRoute, Corrupt:
		return nil, reply.Status
	case SourceError:
		if r.Operation == ReadThrough {
			return nil, SourceError
		}
	case Accepted, Resident:
		if r.Operation == SubmitLoad {
			return nil, reply.Status
		}
	case Miss:
		if r.Operation == ReadCached {
			return nil, Miss
		}
	default:
		return nil, Unsupported
	}
	return nil, Invalid
}

// ReadAction describes the next step in a single logical read, without
// executing an RPC or sharing a deadline with asynchronous load work.
type ReadAction uint8

const (
	Stop ReadAction = iota
	ReturnData
	ReadSource
	UseReadThrough
	ReturnAndQueueLoad
	ReselectNode
)

// AfterCacheRead applies the bounded failure ladder. Unavailable and StaleRoute
// first consume the single reselection budget of this logical read; Busy keeps
// the block's owner (a non-owner sibling does not hold the block under R=1) and
// content outcomes (Miss, Corrupt) go directly to the source paths. ReselectNode
// means refresh topology at most once, pick one healthy node and retry the cache read.
func AfterCacheRead(s Status, directIdentity, reselected bool) ReadAction {
	switch s {
	case Data:
		return ReturnData
	case Miss, Corrupt, Busy:
		if directIdentity {
			return ReadSource
		}
		return UseReadThrough
	case Unavailable, StaleRoute:
		if !reselected {
			return ReselectNode
		}
		if directIdentity {
			return ReadSource
		}
		return UseReadThrough
	default:
		return Stop
	}
}

// AfterSourceRead applies only to the foreground direct read. Unavailable
// here means a transport failure, never an object authorization error.
func AfterSourceRead(s Status) ReadAction {
	switch s {
	case Data:
		return ReturnAndQueueLoad
	case Unavailable:
		return UseReadThrough
	default:
		return Stop
	}
}
