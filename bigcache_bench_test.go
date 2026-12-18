package bigcache

import (
	"context"
	"fmt"
	"math/rand/v2"
	"runtime"
	"strconv"
	"sync/atomic"
	"testing"
	"time"
)

var message = blob('a', 256)

func BenchmarkWriteToCacheWith1Shard(b *testing.B) {
	writeToCache(b, 1, 100*time.Second, b.N)
}

func BenchmarkWriteToLimitedCacheWithSmallInitSizeAnd1Shard(b *testing.B) {
	m := blob('a', 1024)
	cache, _ := New(context.Background(), Config{
		Shards:             1,
		LifeWindow:         100 * time.Second,
		MaxEntriesInWindow: 100,
		MaxEntrySize:       256,
		HardMaxCacheSize:   1,
	})

	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		cache.Set(fmt.Sprintf("key-%d", i), m)
	}
}

func BenchmarkWriteToUnlimitedCacheWithSmallInitSizeAnd1Shard(b *testing.B) {
	m := blob('a', 1024)
	cache, _ := New(context.Background(), Config{
		Shards:             1,
		LifeWindow:         100 * time.Second,
		MaxEntriesInWindow: 100,
		MaxEntrySize:       256,
	})

	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		cache.Set(fmt.Sprintf("key-%d", i), m)
	}
}

func BenchmarkWriteToCache(b *testing.B) {
	for _, shards := range []int{1, 512, 1024, 8192} {
		b.Run(fmt.Sprintf("%d-shards", shards), func(b *testing.B) {
			writeToCache(b, shards, 100*time.Second, b.N)
		})
	}
}
func BenchmarkAppendToCache(b *testing.B) {
	for _, shards := range []int{1, 512, 1024, 8192} {
		b.Run(fmt.Sprintf("%d-shards", shards), func(b *testing.B) {
			appendToCache(b, shards, 100*time.Second, b.N)
		})
	}
}

func BenchmarkUpdateExisting(b *testing.B) {
	for _, tc := range []struct {
		name    string
		appends int
	}{
		{"Set", 0},
		{"SetThen7Appends", 7},
	} {
		for _, size := range []int{64, 4096, 32 << 10} {
			b.Run(fmt.Sprintf("%s/%dB", tc.name, size), func(b *testing.B) {
				const entries = 4096
				entrySize := max(4096, size)
				cache, err := New(context.Background(), Config{
					Shards:             16,
					LifeWindow:         time.Hour,
					MaxEntriesInWindow: entries,
					MaxEntrySize:       entrySize,
					HardMaxCacheSize:   entries * entrySize >> 20,
				})
				if err != nil {
					b.Fatal(err)
				}
				b.Cleanup(func() { _ = cache.Close() })

				value := blob('v', size)
				suffix := blob('s', 16)
				var keys [128]string
				for i := range keys {
					keys[i] = fmt.Sprintf("%016x", i)
					if err := cache.Set(keys[i], value); err != nil {
						b.Fatal(err)
					}
				}

				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					key := keys[i%len(keys)]
					if err := cache.Set(key, value); err != nil {
						b.Fatal(err)
					}
					for range tc.appends {
						if err := cache.Append(key, suffix); err != nil {
							b.Fatal(err)
						}
					}
				}
			})
		}
	}
}

func BenchmarkAppendHit(b *testing.B) {
	for _, size := range []int{64, 4096, 32 << 10} {
		b.Run(fmt.Sprintf("%dB", size), func(b *testing.B) {
			const entries = 1024
			entrySize := max(1024, size)
			cache, err := New(context.Background(), Config{
				Shards:             1,
				LifeWindow:         time.Hour,
				MaxEntriesInWindow: entries,
				MaxEntrySize:       entrySize,
				HardMaxCacheSize:   entries * entrySize >> 20,
			})
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(func() { _ = cache.Close() })
			var keys [256]string
			for i := range keys {
				keys[i] = fmt.Sprintf("%016x", i)
			}
			value := blob('v', size)
			suffix := blob('s', 16)

			b.ReportAllocs()
			b.ResetTimer()
			for done := 0; done < b.N; {
				b.StopTimer()
				batch := keys[:min(len(keys), b.N-done)]
				for _, key := range batch {
					if err := cache.Set(key, value); err != nil {
						b.Fatal(err)
					}
				}
				b.StartTimer()
				for _, key := range batch {
					if err := cache.Append(key, suffix); err != nil {
						b.Fatal(err)
					}
				}
				done += len(batch)
			}
			b.StopTimer()
			if hits := cache.Stats().Hits; hits != int64(b.N) {
				b.Fatalf("got %d hits in %d appends", hits, b.N)
			}
		})
	}
}

func BenchmarkNewCache(b *testing.B) {
	config := Config{
		Shards:             1024,
		LifeWindow:         time.Hour,
		MaxEntriesInWindow: 10 * 1024,
		MaxEntrySize:       500,
	}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		cache, err := New(context.Background(), config)
		if err != nil {
			b.Fatal(err)
		}
		if err := cache.Close(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkAppendMiss(b *testing.B) {
	for _, size := range []int{4096, 32 << 10} {
		b.Run(fmt.Sprintf("%dB", size), func(b *testing.B) {
			cache, err := New(context.Background(), Config{
				Shards:             1,
				LifeWindow:         time.Hour,
				MaxEntriesInWindow: 256,
				MaxEntrySize:       4096,
				HardMaxCacheSize:   1,
			})
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(func() { _ = cache.Close() })

			// A 1 MiB shard evicts each value before its key is reused.
			var keys [512]string
			for i := range keys {
				keys[i] = fmt.Sprintf("%016x", i)
			}
			value := blob('v', size)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := cache.Append(keys[i%len(keys)], value); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			if misses := cache.Stats().Misses; misses != int64(b.N) {
				b.Fatalf("got %d misses in %d appends", misses, b.N)
			}
		})
	}
}

func BenchmarkReadFromCache(b *testing.B) {
	for _, shards := range []int{1, 512, 1024, 8192} {
		b.Run(fmt.Sprintf("%d-shards", shards), func(b *testing.B) {
			readFromCache(b, shards, false)
		})
	}
}

func BenchmarkReadFromCacheWithInfo(b *testing.B) {
	for _, shards := range []int{1, 512, 1024, 8192} {
		b.Run(fmt.Sprintf("%d-shards", shards), func(b *testing.B) {
			readFromCache(b, shards, true)
		})
	}
}

func BenchmarkReadHit(b *testing.B) {
	for _, tc := range []struct {
		name                         string
		keyCount, keySize, valueSize int
	}{
		{"key-16", 4096, 16, 256},
		{"key-64", 4096, 64, 256},
		{"value-4KiB", 256, 16, 4 << 10},
		{"value-32KiB", 256, 16, 32 << 10},
	} {
		cache, keys := newReadBenchmarkCache(b, tc.keyCount/4, tc.keyCount, tc.keySize, tc.valueSize)
		for _, method := range []string{"Get", "GetWithInfo"} {
			b.Run(method+"/"+tc.name, func(b *testing.B) {
				b.ReportAllocs()
				b.RunParallel(func(pb *testing.PB) {
					i := rand.IntN(len(keys))
					for pb.Next() {
						key := keys[i]
						i++
						if i == len(keys) {
							i = 0
						}
						var err error
						if method == "Get" {
							_, err = cache.Get(key)
						} else {
							_, _, err = cache.GetWithInfo(key)
						}
						if err != nil {
							b.Error(err)
							return
						}
					}
				})
			})
		}
	}
}

func BenchmarkGetInto(b *testing.B) {
	benchmarkGetInto(b, false)
}

func BenchmarkGetWithInfoInto(b *testing.B) {
	benchmarkGetInto(b, true)
}

func benchmarkGetInto(b *testing.B, withInfo bool) {
	get := "Get"
	if withInfo {
		get = "GetWithInfo"
	}
	into := get + "Into"
	for _, tc := range []struct {
		name                         string
		keyCount, keySize, valueSize int
	}{
		{"64B", 4096, 16, 64},
		{"256B", 4096, 16, 256},
		{"256B-key64", 4096, 64, 256},
		{"4KiB", 256, 16, 4 << 10},
		{"32KiB", 256, 16, 32 << 10},
	} {
		for _, method := range []string{get, into, into + "Grow"} {
			b.Run(method+"/"+tc.name, func(b *testing.B) {
				cache, keys := newReadBenchmarkCache(b, tc.keyCount/4, tc.keyCount, tc.keySize, tc.valueSize)
				ordinary := method == get
				// RunParallel starts one worker per P. Prepare private buffers outside the timer.
				buffers := make([][]byte, runtime.GOMAXPROCS(0))
				for i := range buffers {
					switch method {
					case into:
						buffers[i] = make([]byte, 0, tc.valueSize)
					case into + "Grow":
						// Deliberately supply a short buffer on every call.
						buffers[i] = make([]byte, 0, tc.valueSize-1)
					}
				}
				var next atomic.Uint32
				b.ReportAllocs()
				b.ResetTimer()
				b.RunParallel(func(pb *testing.PB) {
					worker := int(next.Add(1) - 1)
					dst := buffers[worker]
					i := worker * len(keys) / len(buffers)
					for pb.Next() {
						var got []byte
						var err error
						var info Response
						switch {
						case withInfo && ordinary:
							got, info, err = cache.GetWithInfo(keys[i])
						case withInfo:
							got, info, err = cache.GetWithInfoInto(keys[i], dst)
						case ordinary:
							got, err = cache.Get(keys[i])
						default:
							got, err = cache.GetInto(keys[i], dst)
						}
						if err != nil || info.EntryStatus != 0 || len(got) != tc.valueSize || got[0] != 'a' {
							b.Errorf("unexpected read length %d, status %v, error %v", len(got), info.EntryStatus, err)
							return
						}
						i++
						if i == len(keys) {
							i = 0
						}
					}
				})
			})
		}
	}
}

// Vary the number of keys per shard without changing lock granularity.
func BenchmarkReadRandom(b *testing.B) {
	benchmarkReadRandom(b, false)
}

func BenchmarkReadRandomWithStats(b *testing.B) {
	benchmarkReadRandom(b, true)
}

func benchmarkReadRandom(b *testing.B, statsEnabled bool) {
	const shards = 1024
	for _, perShard := range []int{4, 64} {
		for _, method := range []string{"Get", "GetWithInfo"} {
			b.Run(fmt.Sprintf("%s/%d-per-shard", method, perShard), func(b *testing.B) {
				cache, keys := newReadBenchmarkCacheWithStats(b, shards, shards*perShard, 16, 256, statsEnabled)
				b.ReportAllocs()
				b.ResetTimer()
				b.RunParallel(func(pb *testing.PB) {
					for pb.Next() {
						key := keys[rand.IntN(len(keys))]
						var err error
						if method == "Get" {
							_, err = cache.Get(key)
						} else {
							_, _, err = cache.GetWithInfo(key)
						}
						if err != nil {
							b.Error(err)
							return
						}
					}
				})
			})
		}
	}
}

// Keep the cache populated while varying how often readers contend for a shard.
func BenchmarkReadHotSet(b *testing.B) {
	cache, keys := newReadBenchmarkCache(b, 1024, 4096, 16, 64)
	for _, count := range []int{1, 8, len(keys)} {
		b.Run(fmt.Sprintf("%d-keys", count), func(b *testing.B) {
			b.ReportAllocs()
			b.RunParallel(func(pb *testing.PB) {
				i := rand.IntN(count)
				for pb.Next() {
					if _, err := cache.Get(keys[i]); err != nil {
						b.Error(err)
						return
					}
					i = (i + 1) & (count - 1)
				}
			})
		})
	}
}

func BenchmarkIteratorScan(b *testing.B) {
	const keyCount = 256
	for _, valueSize := range []int{256, 4 << 10, 32 << 10} {
		b.Run(fmt.Sprintf("%dB", valueSize), func(b *testing.B) {
			cache, _ := newReadBenchmarkCache(b, keyCount/4, keyCount, 16, valueSize)
			b.ReportAllocs()
			b.SetBytes(int64(keyCount * valueSize))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				it := cache.Iterator()
				count := 0
				for it.SetNext() {
					entry, err := it.Value()
					if err != nil || len(entry.Value()) != valueSize {
						b.Fatalf("unexpected value length %d, error %v", len(entry.Value()), err)
					}
					count++
				}
				if count != keyCount {
					b.Fatalf("visited %d entries, want %d", count, keyCount)
				}
			}
		})
	}
}

func newReadBenchmarkCache(b *testing.B, shards, keyCount, keySize, valueSize int) (*BigCache, []string) {
	b.Helper()
	return newReadBenchmarkCacheWithStats(b, shards, keyCount, keySize, valueSize, false)
}

func newReadBenchmarkCacheWithStats(b *testing.B, shards, keyCount, keySize, valueSize int, statsEnabled bool) (*BigCache, []string) {
	b.Helper()
	cache, err := New(context.Background(), Config{
		StatsEnabled:       statsEnabled,
		Shards:             shards,
		LifeWindow:         time.Hour,
		MaxEntriesInWindow: keyCount,
		MaxEntrySize:       valueSize,
	})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = cache.Close() })

	keys := make([]string, keyCount)
	value := blob('a', valueSize)
	for i := range keys {
		keys[i] = fmt.Sprintf("%0*x", keySize, i)
		if err := cache.Set(keys[i], value); err != nil {
			b.Fatal(err)
		}
	}
	return cache, keys
}

func BenchmarkIterateOverCache(b *testing.B) {

	m := blob('a', 1)

	for _, shards := range []int{512, 1024, 8192} {
		b.Run(fmt.Sprintf("%d-shards", shards), func(b *testing.B) {
			cache, _ := New(context.Background(), Config{
				Shards:             shards,
				LifeWindow:         1000 * time.Second,
				MaxEntriesInWindow: max(b.N, 100),
				MaxEntrySize:       500,
			})

			for i := 0; i < b.N; i++ {
				cache.Set(fmt.Sprintf("key-%d", i), m)
			}

			b.ReportAllocs()
			b.ResetTimer()

			b.RunParallel(func(pb *testing.PB) {
				// EntryInfoIterator is a stateful cursor intended to be used by a single goroutine at a time.
				// We instantiate a new iterator for each parallel goroutine to prevent data races.
				it := cache.Iterator()

				for pb.Next() {
					if it.SetNext() {
						it.Value()
					}
				}
			})
		})
	}
}

func BenchmarkWriteToCacheWith1024ShardsAndSmallShardInitSize(b *testing.B) {
	writeToCache(b, 1024, 100*time.Second, 100)
}

func BenchmarkReadFromCacheNonExistentKeys(b *testing.B) {
	for _, shards := range []int{1, 512, 1024, 8192} {
		b.Run(fmt.Sprintf("%d-shards", shards), func(b *testing.B) {
			readFromCacheNonExistentKeys(b, 1024)
		})
	}
}

func writeToCache(b *testing.B, shards int, lifeWindow time.Duration, requestsInLifeWindow int) {
	cache, _ := New(context.Background(), Config{
		Shards:             shards,
		LifeWindow:         lifeWindow,
		MaxEntriesInWindow: max(requestsInLifeWindow, 100),
		MaxEntrySize:       500,
	})
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		id := rand.Int()
		counter := 0

		for pb.Next() {
			cache.Set(fmt.Sprintf("key-%d-%d", id, counter), message)
			counter = counter + 1
		}
	})
}

func appendToCache(b *testing.B, shards int, lifeWindow time.Duration, requestsInLifeWindow int) {
	cache, _ := New(context.Background(), Config{
		Shards:             shards,
		LifeWindow:         lifeWindow,
		MaxEntriesInWindow: max(requestsInLifeWindow, 100),
		MaxEntrySize:       2000,
	})

	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		id := rand.Int()
		counter := 0

		for pb.Next() {
			key := fmt.Sprintf("key-%d-%d", id, counter)
			for j := 0; j < 7; j++ {
				cache.Append(key, message)
			}
			counter = counter + 1
		}
	})
}

func readFromCache(b *testing.B, shards int, info bool) {
	cache, _ := New(context.Background(), Config{
		Shards:             shards,
		LifeWindow:         1000 * time.Second,
		MaxEntriesInWindow: max(b.N, 100),
		MaxEntrySize:       500,
	})
	for i := 0; i < b.N; i++ {
		cache.Set(strconv.Itoa(i), message)
	}
	b.ReportAllocs()
	b.ResetTimer()

	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if info {
				cache.GetWithInfo(strconv.Itoa(rand.IntN(b.N)))
			} else {
				cache.Get(strconv.Itoa(rand.IntN(b.N)))
			}
		}
	})
}

func readFromCacheNonExistentKeys(b *testing.B, shards int) {
	cache, _ := New(context.Background(), Config{
		Shards:             shards,
		LifeWindow:         1000 * time.Second,
		MaxEntriesInWindow: max(b.N, 100),
		MaxEntrySize:       500,
	})
	b.ReportAllocs()
	b.ResetTimer()

	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			cache.Get(strconv.Itoa(rand.IntN(b.N)))
		}
	})
}
