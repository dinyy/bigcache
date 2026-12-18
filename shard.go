package bigcache

import (
	"errors"
	"sync"

	"github.com/allegro/bigcache/v3/queue"
)

type onRemoveCallback func(wrappedEntry []byte, reason RemoveReason)

// Metadata contains information of a specific entry
type Metadata struct {
	RequestCount uint32
}

type cacheShard struct {
	// Group the fields read on a hit before the two fields readers modify.
	hashmap      map[uint64]uint64
	entries      queue.BytesQueue
	statsEnabled bool
	cleanEnabled bool
	isVerbose    bool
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

	hashmapStats map[uint64]uint32
}

func (s *cacheShard) getWithInfo(key string, hashedKey uint64) (entry []byte, resp Response, err error) {
	if len(key) > maxKeyLength {
		return nil, resp, ErrEntryNotFound
	}
	currentTime := uint64(s.clock.Epoch())
	s.lock.RLock()
	wrappedEntry, err := s.getWrappedEntry(hashedKey)
	if err != nil {
		s.lock.RUnlock()
		return nil, resp, err
	}
	if !compareKeyFromEntry(wrappedEntry, key) {
		var entryKey string
		if s.isVerbose {
			// The logger uses the stored key after the read lock is released.
			entryKey = readKeyFromEntry(wrappedEntry)
		}
		s.lock.RUnlock()
		s.collision()
		if s.isVerbose {
			s.logger.Printf("Collision detected. Both %q and %q have the same hash %x", key, entryKey, hashedKey)
		}
		return nil, resp, ErrEntryNotFound
	}

	entry = readEntry(wrappedEntry)
	if s.isExpired(wrappedEntry, currentTime) {
		resp.EntryStatus = Expired
	}
	s.unlockAfterHit(hashedKey)
	return entry, resp, nil
}

func (s *cacheShard) get(key string, hashedKey uint64) ([]byte, error) {
	if len(key) > maxKeyLength {
		return nil, ErrEntryNotFound
	}
	s.lock.RLock()
	wrappedEntry, err := s.getWrappedEntry(hashedKey)
	if err != nil {
		s.lock.RUnlock()
		return nil, err
	}
	if !compareKeyFromEntry(wrappedEntry, key) {
		var entryKey string
		if s.isVerbose {
			entryKey = readKeyFromEntry(wrappedEntry)
		}
		s.lock.RUnlock()
		s.collision()
		if s.isVerbose {
			s.logger.Printf("Collision detected. Both %q and %q have the same hash %x", key, entryKey, hashedKey)
		}
		return nil, ErrEntryNotFound
	}
	entry := readEntry(wrappedEntry)
	s.unlockAfterHit(hashedKey)

	return entry, nil
}

func (s *cacheShard) getWrappedEntry(hashedKey uint64) ([]byte, error) {
	itemIndex := s.hashmap[hashedKey]

	if itemIndex == 0 {
		s.miss()
		return nil, ErrEntryNotFound
	}

	wrappedEntry, err := s.entries.Get(int(itemIndex))
	if err != nil {
		s.miss()
		return nil, err
	}

	return wrappedEntry, err
}

func (s *cacheShard) getValidWrapEntry(key string, hashedKey uint64) ([]byte, error) {
	wrappedEntry, err := s.getWrappedEntry(hashedKey)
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
	s.hitWithoutLock(hashedKey)

	return wrappedEntry, nil
}

func (s *cacheShard) set(key string, hashedKey uint64, entry []byte) error {
	if len(key) > maxKeyLength {
		return ErrKeyTooLong
	}
	currentTimestamp := uint64(s.clock.Epoch())

	s.lock.Lock()

	if previousIndex := s.hashmap[hashedKey]; previousIndex != 0 {
		if previousEntry, err := s.entries.Get(int(previousIndex)); err == nil {
			resetHashFromEntry(previousEntry)
		}
	}

	err := s.addNewWithoutLock(currentTimestamp, key, hashedKey, entry)
	if err != nil {
		// The previous entry was invalidated and has no replacement.
		delete(s.hashmap, hashedKey)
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
	s.hashmap[hashedKey] = uint64(index)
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
			s.hashmap[hashedKey] = uint64(index)
			s.lastAppendHash = hashedKey
			return nil
		}
		if s.removeOldestEntry(NoSpace) != nil {
			s.lastAppendHash = 0
			s.appendBuffer = nil
			delete(s.hashmap, hashedKey)
			if s.statsEnabled {
				delete(s.hashmapStats, hashedKey)
			}
			return errors.New("entry is bigger than max shard size")
		}
	}
}

func (s *cacheShard) append(key string, hashedKey uint64, entry []byte) error {
	if len(key) > maxKeyLength {
		return ErrKeyTooLong
	}
	s.lock.Lock()
	wrappedEntry, err := s.getValidWrapEntry(key, hashedKey)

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

func (s *cacheShard) del(hashedKey uint64) error {
	// Optimistic pre-check using only readlock
	s.lock.RLock()
	{
		itemIndex := s.hashmap[hashedKey]

		if itemIndex == 0 {
			s.lock.RUnlock()
			s.delmiss()
			return ErrEntryNotFound
		}

		if err := s.entries.CheckGet(int(itemIndex)); err != nil {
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
		itemIndex := s.hashmap[hashedKey]

		if itemIndex == 0 {
			s.lock.Unlock()
			s.delmiss()
			return ErrEntryNotFound
		}

		wrappedEntry, err := s.entries.Get(int(itemIndex))
		if err != nil {
			s.lock.Unlock()
			s.delmiss()
			return err
		}

		delete(s.hashmap, hashedKey)
		if s.onRemove != nil {
			s.onRemove(wrappedEntry, Deleted)
		}
		if s.statsEnabled {
			delete(s.hashmapStats, hashedKey)
		}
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

	entry, err := s.getWrappedEntry(hashedKey)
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
	keys = make([]uint64, len(s.hashmap))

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
		delete(s.hashmap, hash)
		if s.onRemove != nil {
			s.onRemove(oldest, reason)
		}
		if s.statsEnabled {
			delete(s.hashmapStats, hash)
		}
		return nil
	}
	return err
}

func (s *cacheShard) reset(config Config) {
	mapSize := config.initialMapSize()
	var hashmapStatsCapacity int
	if config.StatsEnabled {
		hashmapStatsCapacity = mapSize
	}
	s.lock.Lock()
	s.hashmap = make(map[uint64]uint64, mapSize)
	s.hashmapStats = make(map[uint64]uint32, hashmapStatsCapacity)
	s.appendBuffer = nil
	s.lastAppendHash = 0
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
	res := len(s.hashmap)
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
	c := s.hashmapStats[key]
	s.lock.RUnlock()
	return Metadata{
		RequestCount: c,
	}
}

func (s *cacheShard) getKeyMetadata(key uint64) Metadata {
	return Metadata{
		RequestCount: s.hashmapStats[key],
	}
}

// Count the hit while the reader still owns the lock's cache line.
// Per-key metadata needs the write lock, so update it after releasing the read lock.
func (s *cacheShard) unlockAfterHit(key uint64) {
	s.stats.hits.Add(1)
	s.lock.RUnlock()
	if s.statsEnabled {
		s.lock.Lock()
		s.hashmapStats[key]++
		s.lock.Unlock()
	}
}

func (s *cacheShard) hitWithoutLock(key uint64) {
	s.stats.hits.Add(1)
	if s.statsEnabled {
		s.hashmapStats[key]++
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

func initNewShard(config Config, callback onRemoveCallback, clock clock) *cacheShard {
	bytesQueueInitialCapacity := config.initialShardSize() * config.MaxEntrySize
	maximumShardSizeInBytes := config.maximumShardSizeInBytes()
	if maximumShardSizeInBytes > 0 && bytesQueueInitialCapacity > maximumShardSizeInBytes {
		bytesQueueInitialCapacity = maximumShardSizeInBytes
	}
	mapSize := config.initialMapSize()
	var hashmapStatsCapacity int
	if config.StatsEnabled {
		hashmapStatsCapacity = mapSize
	}
	return &cacheShard{
		hashmap:      make(map[uint64]uint64, mapSize),
		hashmapStats: make(map[uint64]uint32, hashmapStatsCapacity),
		entries:      *queue.NewBytesQueue(bytesQueueInitialCapacity, maximumShardSizeInBytes, config.Verbose),
		onRemove:     callback,

		isVerbose:    config.Verbose,
		logger:       newLogger(config.Logger),
		clock:        clock,
		lifeWindow:   uint64(config.LifeWindow.Seconds()),
		statsEnabled: config.StatsEnabled,
		cleanEnabled: config.CleanWindow > 0,
	}
}
