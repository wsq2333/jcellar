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
	"container/list"
	"sync/atomic"
	"time"

	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
)

// evictor tracks recency/retention order for a cache shard. Callers serialize
// structural mutations (insert/remove/evict) under their own mutex.
type evictor interface {
	insert(id string, size int64, nowUnixNano int64)
	touch(id string)
	remove(id string)
	evict() (id string, size int64, ok bool)
	oldestAge(nowUnixNano int64) time.Duration
	len() int
}

func newEvictor(policy string) (evictor, error) {
	switch policy {
	case "", "lru":
		return &lruEvictor{entries: make(map[string]*list.Element)}, nil
	case "sieve":
		return &sieveEvictor{entries: make(map[string]*list.Element)}, nil
	default:
		return nil, cg.Invalid
	}
}

type evictNode struct {
	id        string
	size      int64
	createdAt int64
	visited   atomic.Bool
}

type lruEvictor struct {
	entries map[string]*list.Element
	list    list.List
}

func (l *lruEvictor) insert(id string, size int64, nowUnixNano int64) {
	if e := l.entries[id]; e != nil {
		l.list.Remove(e)
	}
	l.entries[id] = l.list.PushBack(&evictNode{id: id, size: size, createdAt: nowUnixNano})
}

func (l *lruEvictor) touch(id string) {
	if e := l.entries[id]; e != nil {
		l.list.MoveToBack(e)
	}
}

func (l *lruEvictor) remove(id string) {
	if e := l.entries[id]; e != nil {
		delete(l.entries, id)
		l.list.Remove(e)
	}
}

func (l *lruEvictor) evict() (string, int64, bool) {
	e := l.list.Front()
	if e == nil {
		return "", 0, false
	}
	n := e.Value.(*evictNode)
	delete(l.entries, n.id)
	l.list.Remove(e)
	return n.id, n.size, true
}

func (l *lruEvictor) oldestAge(nowUnixNano int64) time.Duration {
	e := l.list.Front()
	if e == nil {
		return 0
	}
	age := nowUnixNano - e.Value.(*evictNode).createdAt
	if age <= 0 {
		return 0
	}
	return time.Duration(age)
}

func (l *lruEvictor) len() int { return len(l.entries) }

// sieveEvictor implements NSDI'24 SIEVE: hits only flip an atomic visited bit
// without moving list pointers, resisting sequential one-hit cold scans.
type sieveEvictor struct {
	entries map[string]*list.Element
	list    list.List
	hand    *list.Element
}

func (s *sieveEvictor) insert(id string, size int64, nowUnixNano int64) {
	if e := s.entries[id]; e != nil {
		s.removeElem(e)
	}
	s.entries[id] = s.list.PushFront(&evictNode{id: id, size: size, createdAt: nowUnixNano})
}

func (s *sieveEvictor) touch(id string) {
	if e := s.entries[id]; e != nil {
		e.Value.(*evictNode).visited.Store(true)
	}
}

func (s *sieveEvictor) remove(id string) {
	if e := s.entries[id]; e != nil {
		s.removeElem(e)
	}
}

func (s *sieveEvictor) removeElem(e *list.Element) {
	if s.hand == e {
		s.hand = e.Prev()
	}
	n := e.Value.(*evictNode)
	delete(s.entries, n.id)
	s.list.Remove(e)
}

func (s *sieveEvictor) evict() (string, int64, bool) {
	if s.list.Len() == 0 {
		return "", 0, false
	}
	cur := s.hand
	if cur == nil {
		cur = s.list.Back()
	}
	for {
		if cur == nil {
			cur = s.list.Back()
		}
		n := cur.Value.(*evictNode)
		if n.visited.Load() {
			n.visited.Store(false)
			cur = cur.Prev()
			continue
		}
		s.hand = cur.Prev()
		delete(s.entries, n.id)
		s.list.Remove(cur)
		return n.id, n.size, true
	}
}

func (s *sieveEvictor) oldestAge(nowUnixNano int64) time.Duration {
	e := s.list.Back()
	if e == nil {
		return 0
	}
	age := nowUnixNano - e.Value.(*evictNode).createdAt
	if age <= 0 {
		return 0
	}
	return time.Duration(age)
}

func (s *sieveEvictor) len() int { return len(s.entries) }
