package bigcache

import (
	"fmt"
	"sync/atomic"
)

// NewBigCacheWithReadProtection enables bounded second chances for a
// capacity-limited cache. Two successful Gets since insertion
// make an entry eligible for a move. A new read is required for another.
// After repeated unused moves a shard suspends protection for four
// turnovers. No expired entry is rescued. The original insertion
// timestamp is retained for cleanup. Use NewBigCache for FIFO eviction.
//
// The byte queue budget is unchanged. In addition to the usual index,
// each shard needs a two-bit counter per 16 bytes of possible queue
// storage and a timestamp index for live entries that were moved.
func NewBigCacheWithReadProtection(config Config) (*BigCache, error) {
	return newProtectedCache(config, &systemClock{})
}
func newProtectedCache(config Config, clock clock) (*BigCache, error) {
	if config.Shards <= 0 || !isPowerOfTwo(config.Shards) ||
		config.HardMaxCacheSize <= 0 || config.HardMaxCacheSize > int(^uint(0)>>1)/(1024*1024) ||
		config.maximumShardSize() <= 0 || uint64(config.maximumShardSize()) > 1<<32-1 {
		return nil, fmt.Errorf("read protection requires power-of-two shards with a bounded queue per shard")
	}
	return createCache(config, clock, true)
}

const maxMoves = 8

type readProtection struct {
	words         []uint32
	moved         map[uint64]uint64
	earliest      uint64
	stale, paused int
}

// Entry headers alone occupy more than 16 bytes. Two live start offsets
// therefore cannot share a counter. Readers share the shard read lock;
// writers clear the counter for a reused position under the write lock.
func (p *readProtection) read(index uint32) {
	word := &p.words[index>>8]
	shift := (index >> 4 & 15) * 2
	for {
		v := atomic.LoadUint32(word)
		// 0 and 1 are probation, 2 is eligible and 3 means moved
		// but not yet read. A read of a moved key restores eligibility.
		n := (v >> shift) & 3
		if n == 2 {
			return
		}
		next := v + (1 << shift)
		if n == 3 {
			next = v - (1 << shift)
		}
		if atomic.CompareAndSwapUint32(word, v, next) {
			return
		}
	}
}
func (p *readProtection) clear(index uint32) {
	p.words[index>>8] &^= 3 << ((index >> 4 & 15) * 2)
}
func (p *readProtection) eligible(index uint32, live int) bool {
	switch (p.words[index>>8] >> ((index >> 4 & 15) * 2)) & 3 {
	case 3:
		p.stale++
		if p.stale >= 3 {
			p.paused = 4 * live
			p.stale = 0
		}
	case 2:
		p.stale = 0
		return true
	}
	return false
}

// A deleted or replaced record can remain in the queue. Checking the
// actual storage also disambiguates the tombstone marker and hash zero.
func (s *cacheShard) liveIndex(entry []byte, hash uint64) uint32 {
	idx := s.hashmap[hash]
	if hash != 0 {
		return idx
	}
	if idx != 0 {
		cur, err := s.entries.Get(int(idx))
		if err == nil && len(cur) != 0 && &cur[0] == &entry[0] {
			return idx
		}
	}
	return 0
}

// rescue consumes a hot head, either moving it or completing its
// eviction if the ring cannot fit the same record after wrapping.
// The caller limits these attempts, guaranteeing progress on full rings.
func (s *cacheShard) rescue(now uint64) bool {
	if s.hot.paused > 0 {
		s.hot.paused--
		return false
	}
	head, err := s.entries.Peek()
	if err != nil {
		return false
	}
	hash := readHashFromEntry(head)
	idx := s.liveIndex(head, hash)
	if idx == 0 || !s.hot.eligible(idx, len(s.hashmap)) {
		return false
	}
	ts := readTimestampFromEntry(head)
	if now < ts || now-ts > s.lifeWindow {
		return false
	}
	old, err := s.entries.Pop()
	if err != nil {
		return false
	}
	next, err := s.entries.Push(old)
	if err != nil {
		delete(s.hot.moved, hash)
		delete(s.hashmap, hash)
		s.onRemove(old, NoSpace)
		return true
	}
	s.hashmap[hash] = uint32(next)
	s.hot.clear(uint32(next))
	// One more read is required before this key can move again.
	s.hot.words[uint32(next)>>8] |= 3 << ((uint32(next) >> 4 & 15) * 2)
	// Moving a record with the current timestamp cannot hide an
	// earlier deadline behind a younger (ordinary) insertion.
	if ts == now {
		return true
	}
	p := s.hot
	if p.moved == nil {
		p.moved = make(map[uint64]uint64)
	}
	if len(p.moved) == 0 || ts < p.earliest {
		p.earliest = ts
	}
	p.moved[hash] = ts
	return true
}

// A moved key can expire behind a younger head. Inspect only the moved
// subset when the earliest outstanding timestamp becomes due. The
// tombstone is reclaimed by the normal queue traversal, without a second
// callback. Deleting an early key can cause one extra scan.
func (s *cacheShard) expireMoved(now uint64) {
	p := s.hot
	if len(p.moved) == 0 || now < p.earliest || now-p.earliest <= s.lifeWindow {
		return
	}
	oldest := ^uint64(0)
	for h, ts := range p.moved {
		if now < ts || now-ts <= s.lifeWindow {
			if ts < oldest {
				oldest = ts
			}
			continue
		}
		delete(p.moved, h)
		idx := s.hashmap[h]
		if idx == 0 {
			continue
		}
		e, err := s.entries.Get(int(idx))
		if err != nil || readTimestampFromEntry(e) != ts || readHashFromEntry(e) != h {
			continue
		}
		delete(s.hashmap, h)
		s.onRemove(e, Expired)
		resetKeyFromEntry(e)
	}
	p.earliest = oldest
}
