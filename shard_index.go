package bigcache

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

func (s *cacheShard) itemIndex(key uint64) int {
	index := s.hashmap[key]
	if index < 0 {
		return s.metadata.slots[-index-1].index
	}
	return index
}

func (s *cacheShard) storeIndex(key uint64, index int) {
	m := s.metadata
	if m == nil {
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
	delete(s.hashmap, key)
}
