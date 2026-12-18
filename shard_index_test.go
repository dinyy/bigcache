package bigcache

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestRequestCountSlotReuse(t *testing.T) {
	var removed Metadata
	cache, err := New(context.Background(), Config{
		Shards: 1, LifeWindow: time.Hour, MaxEntrySize: 64, StatsEnabled: true,
		OnRemoveWithMetadata: func(_ string, _ []byte, m Metadata) { removed = m },
	})
	noError(t, err)
	defer cache.Close()

	// Grow the index beyond the original estimate, then reuse all slots.
	for i := range 32 {
		key := fmt.Sprint(i)
		noError(t, cache.Set(key, []byte("a")))
		_, err := cache.Get(key)
		noError(t, err)
		noError(t, cache.Set(key, []byte("b")))
		noError(t, cache.Append(key, []byte("c")))
		got, _, err := cache.GetWithInfo(key)
		noError(t, err)
		assertEqual(t, "bc", string(got))
		assertEqual(t, uint32(3), cache.KeyMetadata(key).RequestCount)
	}
	for i := range 32 {
		key := fmt.Sprint(i)
		noError(t, cache.Delete(key))
		assertEqual(t, uint32(3), removed.RequestCount)
		assertEqual(t, Metadata{}, cache.KeyMetadata(key))
	}
	for i := range 32 {
		key := fmt.Sprint(i + 32)
		noError(t, cache.Set(key, []byte(key)))
		assertEqual(t, Metadata{}, cache.KeyMetadata(key))
	}
	assertEqual(t, 32, len(cache.shards[0].metadata.slots))
}

func TestRequestCountDuringConcurrentReads(t *testing.T) {
	cache, err := New(context.Background(), Config{
		Shards: 1, LifeWindow: time.Hour, MaxEntrySize: 64, StatsEnabled: true,
	})
	noError(t, err)
	defer cache.Close()
	noError(t, cache.Set("key", []byte("value")))
	const readers, iterations = 8, 500
	var wg sync.WaitGroup
	for i := range readers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var last uint32
			for range iterations {
				var data []byte
				var err error
				if i%2 == 0 {
					data, err = cache.Get("key")
				} else {
					data, _, err = cache.GetWithInfo("key")
				}
				if err != nil || string(data) != "value" {
					t.Errorf("unexpected read %q, %v", data, err)
					return
				}
				data[0] = 'X'
				count := cache.KeyMetadata("key").RequestCount
				if count <= last {
					t.Errorf("request count did not advance from %d to %d", last, count)
					return
				}
				last = count
			}
		}()
	}
	// Force the slots to move while previously inserted keys are being read.
	for i := range 256 {
		noError(t, cache.Set(fmt.Sprint(i), nil))
	}
	wg.Wait()
	assertEqual(t, uint32(readers*iterations), cache.KeyMetadata("key").RequestCount)
}

func TestRequestCountAfterFailedOverwrite(t *testing.T) {
	cache, err := New(context.Background(), Config{
		Shards: 1, LifeWindow: time.Hour, MaxEntrySize: 64, HardMaxCacheSize: 1, StatsEnabled: true,
	})
	noError(t, err)
	defer cache.Close()
	noError(t, cache.Set("key", []byte("value")))
	_, err = cache.Get("key")
	noError(t, err)
	if err := cache.Set("key", make([]byte, 2<<20)); err == nil {
		t.Fatal("oversized overwrite succeeded")
	}
	assertEqual(t, Metadata{}, cache.KeyMetadata("key"))
	noError(t, cache.Set("key", []byte("new")))
	assertEqual(t, Metadata{}, cache.KeyMetadata("key"))
}
