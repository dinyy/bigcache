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

func TestGetWithInfoInto(t *testing.T) {
	clock := &mockedClock{value: 100}
	cache, err := newBigCache(context.Background(), Config{
		Shards: 1, LifeWindow: 5 * time.Second, MaxEntrySize: 64, StatsEnabled: true, Hasher: hashStub(1),
	}, clock)
	noError(t, err)
	defer cache.Close()

	dst := []byte(".........")
	checkMiss := func(key string) {
		t.Helper()
		got, info, err := cache.GetWithInfoInto(key, dst)
		if err != ErrEntryNotFound || got != nil || info != (Response{}) || string(dst) != "........." {
			t.Fatalf("unexpected miss result %q, %v, %v, dst=%q", got, info, err, dst)
		}
	}
	checkMiss("absent")
	noError(t, cache.Set("key", []byte("value")))
	checkMiss("collision")
	checkMiss(strings.Repeat("x", maxKeyLength+1))

	for _, tc := range []struct {
		now    int64
		status RemoveReason
	}{{99, 0}, {104, 0}, {105, Expired}, {106, Expired}} {
		clock.set(tc.now)
		got, info, err := cache.GetWithInfoInto("key", dst[1:1:6])
		noError(t, err)
		assertEqual(t, Response{EntryStatus: tc.status}, info)
		if string(got) != "value" || &got[0] != &dst[1] || string(dst) != ".value..." {
			t.Fatalf("unexpected value at %d: %q, dst=%q", tc.now, got, dst)
		}
		got[0] = 'X' // Neither the stored value nor subsequent reads should change.
	}
	assertEqual(t, Stats{Hits: 4, Misses: 1, Collisions: 1}, cache.Stats())
	assertEqual(t, uint32(4), cache.KeyMetadata("key").RequestCount)

	short := []byte("....")
	grown, info, err := cache.GetWithInfoInto("key", short)
	noError(t, err)
	assertEqual(t, Response{EntryStatus: Expired}, info)
	assertEqual(t, "....", string(short))
	assertEqual(t, "value", string(grown))
	noError(t, cache.Set("key", []byte("ok")))
	got, info, err := cache.GetWithInfoInto("key", grown)
	noError(t, err)
	if info != (Response{}) || string(got) != "ok" || &got[0] != &grown[0] {
		t.Fatalf("unexpected result after overwrite: %q, %v", got, info)
	}

	noError(t, cache.Set("key", nil))
	for _, buf := range [][]byte{nil, dst} {
		empty, info, err := cache.GetWithInfoInto("key", buf)
		noError(t, err)
		if info != (Response{}) || empty == nil || len(empty) != 0 || cap(empty) != cap(buf) {
			t.Fatalf("unexpected empty value: %#v, %v", empty, info)
		}
	}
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
	for i := range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			dst := make([]byte, 0, len(a))
			for range 500 {
				var got []byte
				var info Response
				var err error
				if i%2 == 0 {
					got, err = cache.GetInto("key", dst)
				} else {
					got, info, err = cache.GetWithInfoInto("key", dst)
				}
				if err != nil || info != (Response{}) || (!bytes.Equal(got, a) && !bytes.Equal(got, b)) {
					t.Errorf("inconsistent value %q, %v, %v", got, info, err)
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
	allocs = testing.AllocsPerRun(100, func() {
		got, info, err := cache.GetWithInfoInto("key", dst)
		if err != nil || info != (Response{}) || len(got) != 256 {
			t.Fatalf("GetWithInfoInto returned %d bytes, %v, %v", len(got), info, err)
		}
	})
	if allocs != 0 {
		t.Fatalf("GetWithInfoInto allocated %g times per hit with sufficient capacity", allocs)
	}
}
