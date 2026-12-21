package bigcache

import (
	"errors"
	"sync"
	"sync/atomic"

	"github.com/allegro/bigcache/v3/queue"
)

type onRemoveCallback func(wrappedEntry []byte, reason RemoveReason)

// Metadata contains information of a specific entry
type Metadata struct {
	RequestCount uint32
}

type cacheShard struct {
	// Group the fields read on a hit before the two fields readers modify.
	primary      *primaryIndex
	hashmap      map[uint64]int
	entries      queue.BytesQueue
	metadata     *entryStats
	cleanEnabled bool
	isVerbose    bool
	primaryCount uint16
	clock        clock
	lifeWindow   uint64

	// On arm64 the lock and counters fit in one 64-byte cache line.
	// A reader updates both on a hit, leaving the queue's lines read-only.
	lock  sync.RWMutex
	stats shardStats

	logger   Logger
	onRemove onRemoveCallback

	// A run of hits on the same key can reuse its buffered key and value.
	lastAppendHash uint64
	appendBuffer   []byte
}

func (s *cacheShard) getWithInfo(key string, hashedKey, currentTime uint64, primary *primaryIndex) (entry []byte, resp Response, err error) {
	s.lock.RLock()
	wrappedEntry, err := s.loadEntry(s.lookupIndex(hashedKey, primary))
	if err != nil {
		s.lock.RUnlock()
		return nil, resp, err
	}
	if !compareKeyFromEntry(wrappedEntry, key) {
		s.unlockAfterCollision(wrappedEntry, key, hashedKey)
		return nil, resp, ErrEntryNotFound
	}

	entry = readEntryWithKeyLength(wrappedEntry, len(key))
	if s.isExpired(wrappedEntry, currentTime) {
		resp.EntryStatus = Expired
	}
	s.unlockAfterHit(hashedKey)
	return entry, resp, nil
}

func (s *cacheShard) get(key string, hashedKey uint64, primary *primaryIndex) ([]byte, error) {
	s.lock.RLock()
	index := s.lookupIndex(hashedKey, primary)
	var counter *uint32
	if index < 0 {
		slot := &s.metadata.slots[-index-1]
		index = slot.index
		counter = &slot.requests
	}
	if index == 0 {
		s.miss()
		s.lock.RUnlock()
		return nil, ErrEntryNotFound
	}
	wrappedEntry, err := s.entries.Get(index)
	if err != nil {
		s.miss()
		s.lock.RUnlock()
		return nil, err
	}
	if !compareKeyFromEntry(wrappedEntry, key) {
		s.unlockAfterCollision(wrappedEntry, key, hashedKey)
		return nil, ErrEntryNotFound
	}
	entry := readEntryWithKeyLength(wrappedEntry, len(key))
	s.stats.hits.Add(1)
	if counter != nil {
		atomic.AddUint32(counter, 1)
	}
	s.lock.RUnlock()

	return entry, nil
}

// unlockAfterCollision copies the stored key before the queue can change.
func (s *cacheShard) unlockAfterCollision(wrappedEntry []byte, key string, hashedKey uint64) {
	var entryKey string
	if s.isVerbose {
		entryKey = readKeyFromEntry(wrappedEntry)
	}
	s.lock.RUnlock()
	s.collision()
	if s.isVerbose {
		s.logger.Printf("Collision detected. Both %q and %q have the same hash %x", key, entryKey, hashedKey)
	}
}

func (s *cacheShard) loadEntry(itemIndex int) ([]byte, error) {
	// Without per-key stats, a positive index is a direct queue offset.
	if itemIndex <= 0 {
		if itemIndex == 0 {
			s.miss()
			return nil, ErrEntryNotFound
		}
		itemIndex = s.metadata.slots[-itemIndex-1].index
	}

	wrappedEntry, err := s.entries.Get(itemIndex)
	if err != nil {
		s.miss()
		return nil, err
	}

	return wrappedEntry, err
}

func (s *cacheShard) getValidWrapEntry(key string, hashedKey uint64, primary *primaryIndex) ([]byte, error) {
	wrappedEntry, err := s.loadEntry(s.lookupIndex(hashedKey, primary))
	if err != nil {
		return nil, err
	}

	if !compareKeyFromEntry(wrappedEntry, key) {
		s.collision()
		if s.isVerbose {
			s.logger.Printf("Collision detected. Both %q and %q have the same hash %x", key, readKeyFromEntry(wrappedEntry), hashedKey)
		}

		return nil, ErrEntryNotFound
	}
	s.recordHit(hashedKey)

	return wrappedEntry, nil
}

func (s *cacheShard) set(key string, hashedKey uint64, entry []byte, primary *primaryIndex) error {
	if len(key) > maxKeyLength {
		return ErrKeyTooLong
	}
	currentTimestamp := uint64(s.clock.Epoch())

	s.lock.Lock()

	if previousIndex := s.itemIndex(hashedKey, primary); previousIndex != 0 {
		if previousEntry, err := s.entries.Get(previousIndex); err == nil {
			resetHashFromEntry(previousEntry)
		}
	}

	err := s.addNewWithoutLock(currentTimestamp, key, hashedKey, entry)
	if err != nil {
		// The previous entry was invalidated and has no replacement.
		s.forget(hashedKey)
	}
	s.lock.Unlock()
	return err
}

func (s *cacheShard) addNewWithoutLock(currentTimestamp uint64, key string, hashedKey uint64, entry []byte) error {
	s.lastAppendHash = 0
	if !s.cleanEnabled {
		if oldestEntry, err := s.entries.Peek(); err == nil {
			s.onEvict(oldestEntry, currentTimestamp, s.removeOldestEntry)
		}
	}

	size := headersSizeInBytes + len(key) + len(entry)
	index, dst, err := s.entries.Reserve(size)
	if err != nil && s.onRemove != nil {
		// A NoSpace callback can mutate the caller's slice before the retry.
		entry = s.snapshotForCallback(entry)
	}
	for err != nil {
		if s.removeOldestEntry(NoSpace) != nil {
			return errors.New("entry is bigger than max shard size")
		}
		index, dst, err = s.entries.Reserve(size)
	}
	writeEntry(dst, currentTimestamp, hashedKey, key, entry)
	s.storeIndex(hashedKey, index)
	return nil
}

func (s *cacheShard) snapshotForCallback(entry []byte) []byte {
	snapshot := append(s.appendBuffer[:0], entry...)
	// A callback snapshot can use the storage, but is not a buffered cache record.
	s.appendBuffer = snapshot[:0]
	return snapshot
}

func (s *cacheShard) appendToEntryWithoutLock(currentTimestamp, hashedKey uint64, previous, suffix []byte) error {
	prefix := previous
	if hashedKey != 0 && s.lastAppendHash == hashedKey {
		// Consecutive appends can extend the same buffer and copy it once to the ring.
		if len(s.appendBuffer) == 0 {
			s.appendBuffer = append(s.appendBuffer, previous...)
		}
		s.appendBuffer = append(s.appendBuffer, suffix...)
		prefix = s.appendBuffer
		suffix = nil
	} else {
		s.appendBuffer = s.appendBuffer[:0]
		if s.onRemove != nil {
			// An expiry or capacity callback may modify the caller's suffix.
			suffix = s.snapshotForCallback(suffix)
		}
	}
	resetHashFromEntry(previous)
	if !s.cleanEnabled {
		if oldestEntry, err := s.entries.Peek(); err == nil {
			s.onEvict(oldestEntry, currentTimestamp, s.removeOldestEntry)
		}
	}

	size := len(prefix) + len(suffix)
	for {
		if index, dst, err := s.entries.ReserveWithPrefix(size, prefix); err == nil {
			writeTimestampAndHash(dst, currentTimestamp, hashedKey)
			copy(dst[len(prefix):], suffix)
			s.storeIndex(hashedKey, index)
			s.lastAppendHash = hashedKey
			return nil
		}
		if s.removeOldestEntry(NoSpace) != nil {
			s.lastAppendHash = 0
			s.appendBuffer = nil
			s.forget(hashedKey)
			return errors.New("entry is bigger than max shard size")
		}
	}
}

func (s *cacheShard) append(key string, hashedKey uint64, entry []byte, primary *primaryIndex) error {
	if len(key) > maxKeyLength {
		return ErrKeyTooLong
	}
	s.lock.Lock()
	wrappedEntry, err := s.getValidWrapEntry(key, hashedKey, primary)

	if err == ErrEntryNotFound {
		err = s.addNewWithoutLock(uint64(s.clock.Epoch()), key, hashedKey, entry)
		s.lock.Unlock()
		return err
	}
	if err != nil {
		s.lock.Unlock()
		return err
	}

	err = s.appendToEntryWithoutLock(uint64(s.clock.Epoch()), hashedKey, wrappedEntry, entry)
	s.lock.Unlock()

	return err
}

func (s *cacheShard) del(hashedKey uint64, primary *primaryIndex) error {
	// Optimistic pre-check using only readlock
	s.lock.RLock()
	{
		itemIndex := s.itemIndex(hashedKey, primary)

		if itemIndex == 0 {
			s.lock.RUnlock()
			s.delmiss()
			return ErrEntryNotFound
		}

		if err := s.entries.CheckGet(itemIndex); err != nil {
			s.lock.RUnlock()
			s.delmiss()
			return err
		}
	}
	s.lock.RUnlock()

	s.lock.Lock()
	{
		// After obtaining the writelock, we need to read the same again,
		// since the data delivered earlier may be stale now
		itemIndex := s.itemIndex(hashedKey, primary)

		if itemIndex == 0 {
			s.lock.Unlock()
			s.delmiss()
			return ErrEntryNotFound
		}

		wrappedEntry, err := s.entries.Get(itemIndex)
		if err != nil {
			s.lock.Unlock()
			s.delmiss()
			return err
		}

		if s.onRemove != nil {
			s.onRemove(wrappedEntry, Deleted)
		}
		s.forget(hashedKey)
		resetHashFromEntry(wrappedEntry)
	}
	s.lock.Unlock()

	s.delhit()
	return nil
}

func (s *cacheShard) onEvict(oldestEntry []byte, currentTimestamp uint64, evict func(reason RemoveReason) error) bool {
	if s.isExpired(oldestEntry, currentTimestamp) {
		evict(Expired)
		return true
	}
	return false
}

func (s *cacheShard) isExpired(oldestEntry []byte, currentTimestamp uint64) bool {
	oldestTimestamp := readTimestampFromEntry(oldestEntry)
	if currentTimestamp <= oldestTimestamp { // if currentTimestamp < oldestTimestamp, the result will out of uint64 limits;
		return false
	}
	return currentTimestamp-oldestTimestamp >= s.lifeWindow
}

func (s *cacheShard) cleanUp(currentTimestamp uint64) {
	s.lock.Lock()
	for {
		if oldestEntry, err := s.entries.Peek(); err != nil {
			break
		} else if evicted := s.onEvict(oldestEntry, currentTimestamp, s.removeOldestEntry); !evicted {
			break
		}
	}
	s.lock.Unlock()
}

func (s *cacheShard) getEntryInfo(hashedKey uint64) EntryInfo {
	s.lock.RLock()
	defer s.lock.RUnlock()

	entry, err := s.loadEntry(s.lookupIndex(hashedKey, s.primary))
	if err != nil {
		return EntryInfo{err: err}
	}

	// Copy the key and value separately so either can outlive the other and the queue.
	return EntryInfo{
		timestamp: readTimestampFromEntry(entry),
		hash:      readHashFromEntry(entry),
		key:       readKeyFromEntry(entry),
		value:     readEntry(entry),
	}
}

func (s *cacheShard) copyHashedKeys() (keys []uint64, next int) {
	s.lock.RLock()
	keys = make([]uint64, len(s.hashmap)+int(s.primaryCount))
	if s.primaryCount != 0 {
		for i := range s.primary {
			if slot := &s.primary[i]; slot.index > 0 {
				keys[next] = slot.hash
				next++
			}
		}
	}

	for key := range s.hashmap {
		keys[next] = key
		next++
	}

	s.lock.RUnlock()
	return keys, next
}

func (s *cacheShard) removeOldestEntry(reason RemoveReason) error {
	oldest, err := s.entries.Pop()
	if err == nil {
		hash := readHashFromEntry(oldest)
		if hash == 0 {
			// entry has been explicitly deleted with resetHashFromEntry, ignore
			return nil
		}
		if s.onRemove != nil {
			s.onRemove(oldest, reason)
		}
		s.forget(hash)
		return nil
	}
	return err
}

func (s *cacheShard) reset(config Config) {
	mapSize := config.initialMapSize()
	if s.primary != nil {
		mapSize = overflowMapSize(mapSize)
	}
	s.lock.Lock()
	s.hashmap = make(map[uint64]int, mapSize)
	s.metadata = newEntryStats(config.StatsEnabled, mapSize)
	s.appendBuffer = nil
	s.lastAppendHash = 0
	if s.primary != nil {
		clear(s.primary[:])
	}
	s.primaryCount = 0
	s.entries.Reset()
	s.lock.Unlock()
}

func (s *cacheShard) resetStats() {
	s.stats.hits.Store(0)
	s.stats.misses.Store(0)
	s.stats.delHits.Store(0)
	s.stats.delMisses.Store(0)
	s.stats.collisions.Store(0)
}

func (s *cacheShard) len() int {
	s.lock.RLock()
	res := len(s.hashmap) + int(s.primaryCount)
	s.lock.RUnlock()
	return res
}

func (s *cacheShard) capacity() int {
	s.lock.RLock()
	res := s.entries.Capacity()
	s.lock.RUnlock()
	return res
}

func (s *cacheShard) getStats() Stats {
	var stats = Stats{
		Hits:       s.stats.hits.Load(),
		Misses:     s.stats.misses.Load(),
		DelHits:    s.stats.delHits.Load(),
		DelMisses:  s.stats.delMisses.Load(),
		Collisions: s.stats.collisions.Load(),
	}
	return stats
}

func (s *cacheShard) getKeyMetadataWithLock(key uint64) Metadata {
	s.lock.RLock()
	metadata := s.getKeyMetadata(key)
	s.lock.RUnlock()
	return metadata
}

func (s *cacheShard) getKeyMetadata(key uint64) Metadata {
	if s.metadata != nil {
		if slot := -s.hashmap[key]; slot != 0 {
			return Metadata{RequestCount: atomic.LoadUint32(&s.metadata.slots[slot-1].requests)}
		}
	}
	return Metadata{}
}

func (s *cacheShard) unlockAfterHit(key uint64) {
	s.recordHit(key)
	s.lock.RUnlock()
}

// A successful lookup holds at least the read lock until the hit is counted.
// This keeps the slot live across the increment, even during Delete or Reset.
func (s *cacheShard) recordHit(key uint64) {
	s.stats.hits.Add(1)
	if s.metadata != nil {
		slot := -s.hashmap[key]
		atomic.AddUint32(&s.metadata.slots[slot-1].requests, 1)
	}
}

func (s *cacheShard) miss() {
	s.stats.misses.Add(1)
}

func (s *cacheShard) delhit() {
	s.stats.delHits.Add(1)
}

func (s *cacheShard) delmiss() {
	s.stats.delMisses.Add(1)
}

func (s *cacheShard) collision() {
	s.stats.collisions.Add(1)
}

func initNewShard(config Config, callback onRemoveCallback, clock clock, primary *primaryIndex) *cacheShard {
	bytesQueueInitialCapacity := config.initialShardSize() * config.MaxEntrySize
	maximumShardSizeInBytes := config.maximumShardSizeInBytes()
	if maximumShardSizeInBytes > 0 && bytesQueueInitialCapacity > maximumShardSizeInBytes {
		bytesQueueInitialCapacity = maximumShardSizeInBytes
	}
	mapSize := config.initialMapSize()
	if primary != nil {
		mapSize = overflowMapSize(mapSize)
	}
	return &cacheShard{
		primary:  primary,
		hashmap:  make(map[uint64]int, mapSize),
		metadata: newEntryStats(config.StatsEnabled, mapSize),
		entries:  *queue.NewBytesQueue(bytesQueueInitialCapacity, maximumShardSizeInBytes, config.Verbose),
		onRemove: callback,

		isVerbose:    config.Verbose,
		logger:       newLogger(config.Logger),
		clock:        clock,
		lifeWindow:   uint64(config.LifeWindow.Seconds()),
		cleanEnabled: config.CleanWindow > 0,
	}
}
