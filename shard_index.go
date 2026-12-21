package bigcache

// A primary slot holds one hash and its queue offset. Colliding hashes stay
// in the map. A zero offset means no hash has ever used this slot since
// initialization or Reset. A deleted slot may still have keys in the map.
const primarySize = 256
const deletedIndex = -1

type primaryIndex [primarySize]primaryEntry

type primaryEntry struct {
	hash  uint64
	index int
}

func primarySlot(hash uint64) uint64 {
	return (hash >> 10) & (primarySize - 1)
}

// A full shard still has empty primary slots because hashes collide.
// Reserve roughly half the estimate plus some headroom for collisions
// until the estimate is large enough to fill most primary slots.
func overflowMapSize(estimate int) int {
	return max(estimate-primarySize, estimate/2+primarySize/16)
}

// Positive map values are direct queue offsets. With per-key stats enabled,
// the map holds negated one-based slot numbers. Zero always means absent.
// The shard lock protects the map and slot lifetimes. Only the request count
// changes under a read lock, using atomic operations.
type entryStats struct {
	slots []entrySlot
	free  int
}

type entrySlot struct {
	index    int // queue offset while live, next free slot after removal
	requests uint32
}

func newEntryStats(enabled bool, capacity int) *entryStats {
	if !enabled {
		return nil
	}
	return &entryStats{slots: make([]entrySlot, 0, capacity)}
}

func (s *cacheShard) lookupIndex(key uint64, primary *primaryIndex) int {
	if primary != nil {
		slot := &primary[primarySlot(key)]
		if slot.hash == key && slot.index > 0 {
			return slot.index
		}
		if slot.index == 0 {
			return 0
		}
	}
	return s.hashmap[key]
}

func (s *cacheShard) itemIndex(key uint64, primary *primaryIndex) int {
	index := s.lookupIndex(key, primary)
	if index < 0 {
		return s.metadata.slots[-index-1].index
	}
	return index
}

func (s *cacheShard) storeIndex(key uint64, index int) {
	m := s.metadata
	if m == nil {
		if s.primary != nil {
			slot := &s.primary[primarySlot(key)]
			switch {
			case slot.index > 0 && slot.hash == key:
				slot.index = index
				return
			case slot.index <= 0:
				if slot.index == deletedIndex {
					// This key may have been stored while the slot was occupied.
					delete(s.hashmap, key)
				}
				*slot = primaryEntry{hash: key, index: index}
				s.primaryCount++
				return
			}
		}
		s.hashmap[key] = index
		return
	}
	if slot := -s.hashmap[key]; slot != 0 {
		// Overwrites and appends keep the key's request count.
		m.slots[slot-1].index = index
		return
	}
	slot := m.free
	if slot == 0 {
		m.slots = append(m.slots, entrySlot{index: index})
		slot = len(m.slots)
	} else {
		m.free = m.slots[slot-1].index
		m.slots[slot-1] = entrySlot{index: index}
	}
	s.hashmap[key] = -slot
}

func (s *cacheShard) forget(key uint64) {
	if m := s.metadata; m != nil {
		if slot := -s.hashmap[key]; slot != 0 {
			m.slots[slot-1].index = m.free
			m.free = slot
		}
	}
	if s.primary != nil {
		slot := &s.primary[primarySlot(key)]
		if slot.hash == key && slot.index > 0 {
			slot.index = deletedIndex
			s.primaryCount--
			return
		}
	}
	delete(s.hashmap, key)
}
