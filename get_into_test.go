package bigcache

import (
	"bytes"
	"context"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestGetIntoBuffer(t *testing.T) {
	cache, err := New(context.Background(), Config{Shards: 1, LifeWindow: time.Hour, MaxEntrySize: 64})
	if err != nil {
		t.Fatal(err)
	}
	defer cache.Close()
	noError(t, cache.Set("key", []byte("value")))
	noError(t, cache.Set("empty", nil))

	// Ignore the current length, preserve spare capacity and only write the value.
	backing := []byte("........")
	for _, dst := range [][]byte{backing[:0:5], backing[:2], backing} {
		got, err := cache.GetInto("key", dst)
		if err != nil || string(got) != "value" || &got[0] != &backing[0] || cap(got) != cap(dst) {
			t.Fatalf("GetInto with len=%d cap=%d returned %q, %v", len(dst), cap(dst), got, err)
		}
		assertEqual(t, "value...", string(backing))
		got[0] = 'X'
	}

	short := []byte("....")
	grown, err := cache.GetInto("key", short)
	noError(t, err)
	assertEqual(t, "....", string(short))
	assertEqual(t, "value", string(grown))
	again, err := cache.GetInto("key", grown)
	if err != nil || string(again) != "value" || &again[0] != &grown[0] {
		t.Fatalf("failed to reuse grown buffer: %q, %v", again, err)
	}

	noError(t, cache.Set("key", []byte("v")))
	got, err := cache.GetInto("key", nil)
	noError(t, err)
	assertEqual(t, "v", string(got))
	assertEqual(t, "value", string(grown))
	for _, dst := range [][]byte{nil, backing} {
		empty, err := cache.GetInto("empty", dst)
		if err != nil || empty == nil || len(empty) != 0 || cap(empty) != cap(dst) {
			t.Fatalf("empty value returned %#v, %v", empty, err)
		}
	}
}

func TestGetIntoErrorsAndStats(t *testing.T) {
	cache, err := New(context.Background(), Config{
		Shards: 1, LifeWindow: time.Hour, MaxEntrySize: 64, StatsEnabled: true, Hasher: hashStub(1),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer cache.Close()

	dst := []byte("untouched")
	checkMiss := func(key string) {
		t.Helper()
		got, err := cache.GetInto(key, dst[:0])
		if err != ErrEntryNotFound || got != nil || string(dst) != "untouched" {
			t.Fatalf("unexpected miss result %q, %v, dst=%q", got, err, dst)
		}
	}
	checkMiss("absent")
	noError(t, cache.Set("key", []byte("value")))
	checkMiss("collision")
	checkMiss(strings.Repeat("x", maxKeyLength+1))
	got, err := cache.GetInto("key", dst)
	noError(t, err)
	assertEqual(t, "value", string(got))
	assertEqual(t, Stats{Hits: 1, Misses: 1, Collisions: 1}, cache.Stats())
	assertEqual(t, uint32(1), cache.KeyMetadata("key").RequestCount)
}

func TestGetIntoConcurrent(t *testing.T) {
	cache, err := New(context.Background(), Config{Shards: 1, LifeWindow: time.Hour, MaxEntrySize: 128})
	if err != nil {
		t.Fatal(err)
	}
	defer cache.Close()
	a, b := bytes.Repeat([]byte{'a'}, 128), bytes.Repeat([]byte{'b'}, 128)
	noError(t, cache.Set("key", a))
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			dst := make([]byte, 0, len(a))
			for range 500 {
				got, err := cache.GetInto("key", dst)
				if err != nil || (!bytes.Equal(got, a) && !bytes.Equal(got, b)) {
					t.Errorf("inconsistent value %q, %v", got, err)
					return
				}
				got[0] = 'x'
			}
		}()
	}
	for range 250 {
		noError(t, cache.Set("key", b))
		noError(t, cache.Set("key", a))
	}
	wg.Wait()
}

func TestGetIntoAllocs(t *testing.T) {
	cache, err := New(context.Background(), Config{Shards: 1, LifeWindow: time.Hour, MaxEntrySize: 256})
	if err != nil {
		t.Fatal(err)
	}
	defer cache.Close()
	noError(t, cache.Set("key", make([]byte, 256)))
	dst := make([]byte, 0, 256)
	allocs := testing.AllocsPerRun(100, func() {
		if got, err := cache.GetInto("key", dst); err != nil || len(got) != 256 {
			t.Fatalf("GetInto returned %d bytes, %v", len(got), err)
		}
	})
	if allocs != 0 {
		t.Fatalf("GetInto allocated %g times per hit with sufficient capacity", allocs)
	}
}
