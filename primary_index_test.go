package bigcache

import (
	"context"
	"fmt"
	"testing"
	"time"
)

func TestPrimaryIndexCollisions(t *testing.T) {
	cfg := Config{Shards: 1, LifeWindow: time.Hour, MaxEntriesInWindow: 2 * primarySize, MaxEntrySize: 64}
	cache, err := New(context.Background(), cfg)
	noError(t, err)
	defer cache.Close()
	hash := cache.hash
	var buckets [primarySize][]string
	var keys []string
	for i := 0; i <= 2*primarySize; i++ {
		key := fmt.Sprint(i)
		slot := primarySlot(hash.Sum64(key))
		buckets[slot] = append(buckets[slot], key)
		if len(buckets[slot]) == 3 {
			keys = buckets[slot]
			break
		}
	}
	a, b, c := keys[0], keys[1], keys[2]
	for _, key := range keys {
		noError(t, cache.Set(key, []byte(key)))
	}
	assertEqual(t, 3, cache.Len())
	assertEqual(t, 2, len(cache.shards[0].hashmap))
	// Removing the primary entry must leave both overflow entries reachable.
	noError(t, cache.Delete(a))
	value, err := cache.Get(b)
	noError(t, err)
	assertEqual(t, b, string(value))
	noError(t, cache.Append(b, []byte("!")))
	assertEqual(t, 2, cache.Len())
	assertEqual(t, 1, len(cache.shards[0].hashmap))
	seen := map[string]string{}
	iter := cache.Iterator()
	for iter.SetNext() {
		entry, err := iter.Value()
		noError(t, err)
		seen[entry.Key()] = string(entry.Value())
	}
	assertEqual(t, 2, len(seen))
	assertEqual(t, b+"!", seen[b])
	assertEqual(t, c, seen[c])
	noError(t, cache.Delete(b))
	noError(t, cache.Set(c, []byte("new")))
	assertEqual(t, 1, cache.Len())
	value, _, err = cache.GetWithInfo(c)
	noError(t, err)
	assertEqual(t, "new", string(value))
	noError(t, cache.Reset())
	assertEqual(t, 0, cache.Len())
	for _, key := range keys {
		if _, err := cache.Get(key); err != ErrEntryNotFound {
			t.Fatalf("Get(%q) after reset returned %v", key, err)
		}
	}
}

func TestPrimaryIndexAllocation(t *testing.T) {
	for _, tc := range []struct {
		entries     int
		stats, want bool
	}{
		{primarySize - 1, false, false}, {primarySize, true, false}, {primarySize, false, true},
	} {
		cfg := Config{Shards: 1, LifeWindow: time.Hour, MaxEntriesInWindow: tc.entries, MaxEntrySize: 64, StatsEnabled: tc.stats}
		c, err := New(context.Background(), cfg)
		noError(t, err)
		assertEqual(t, tc.want, c.shards[0].primary != nil)
		noError(t, c.Close())
	}
}

func TestPrimaryIndexAcrossShards(t *testing.T) {
	const shards = 4
	cfg := Config{Shards: shards, LifeWindow: time.Hour, MaxEntriesInWindow: shards * primarySize, MaxEntrySize: 128}
	cache, err := New(context.Background(), cfg)
	noError(t, err)
	defer cache.Close()

	for round := 0; round < 2; round++ {
		for i := 0; i < cfg.MaxEntriesInWindow; i++ {
			key := fmt.Sprint(i)
			noError(t, cache.Set(key, []byte(fmt.Sprintf("%d/%s", round, key))))
		}
		assertEqual(t, cfg.MaxEntriesInWindow, cache.Len())
		for i := 0; i < cfg.MaxEntriesInWindow; i++ {
			key := fmt.Sprint(i)
			want := fmt.Sprintf("%d/%s", round, key)
			value, err := cache.Get(key)
			noError(t, err)
			assertEqual(t, want, string(value))
			value, _, err = cache.GetWithInfo(key)
			noError(t, err)
			assertEqual(t, want, string(value))
		}
		noError(t, cache.Reset())
		assertEqual(t, 0, cache.Len())
		if _, err := cache.Get("0"); err != ErrEntryNotFound {
			t.Fatalf("Get after reset returned %v", err)
		}
	}
}
