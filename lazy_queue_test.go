package bigcache

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"strconv"
	"sync"
	"testing"
	"time"
)

type backingClock int64

func (c *backingClock) Epoch() int64 { return int64(*c) }

func TestLazyQueueEviction(t *testing.T) {
	now := backingClock(100)
	cfg := DefaultConfig(5 * time.Second)
	cfg.Shards = 16
	cfg.HardMaxCacheSize = 1
	cfg.MaxEntriesInWindow = 4096
	cfg.MaxEntrySize = 256
	cfg.Verbose = false
	cfg.CleanWindow = 0
	var events [2][]string
	makeCache := func(n, id int) *BigCache {
		c := cfg.WithInitialQueueBytes(n)
		c.OnRemoveWithReason = func(k string, v []byte, r RemoveReason) {
			events[id] = append(events[id], fmt.Sprintf("%q/%x/%d", k, v, r))
		}
		x, e := newBigCache(context.Background(), c, &now)
		if e != nil {
			t.Fatal(e)
		}
		return x
	}
	a, b := makeCache(0, 0), makeCache(1024, 1)
	defer a.Close()
	defer b.Close()
	if a.Capacity() != 1<<20 || b.Capacity() != 16<<10 || cfg.initialQueueBytes != 0 {
		t.Fatal(a.Capacity(), b.Capacity())
	}
	r := rand.New(rand.NewSource(98913))
	for i := 0; i < 16000; i++ {
		k := "room-" + strconv.Itoa(r.Intn(3800))
		if i%2500 == 0 {
			now += 7
		}
		if i%3333 == 0 {
			a.cleanUp(uint64(now))
			b.cleanUp(uint64(now))
		}
		if i == 11000 {
			a.Reset()
			b.Reset()
		}
		var x, y []byte
		var e, f error
		switch r.Intn(8) {
		case 0:
			e = a.Delete(k)
			f = b.Delete(k)
		case 1, 2:
			x, e = a.Get(k)
			y, f = b.Get(k)
		default:
			n := r.Intn(1600)
			if i%503 == 0 {
				n = 69000
			}
			data := bytes.Repeat([]byte{byte(i)}, n)
			e = a.Set(k, data)
			f = b.Set(k, data)
		}
		if !bytes.Equal(x, y) || fmt.Sprint(e) != fmt.Sprint(f) || len(events[0]) != len(events[1]) {
			t.Fatal("mismatch", i, e, f)
		}
		for j, ev := range events[0] {
			if ev != events[1][j] {
				t.Fatal("removal mismatch", i, j)
			}
		}
		events[0], events[1] = nil, nil
		if i%200 == 0 && (a.Len() != b.Len() || a.Stats() != b.Stats()) {
			t.Fatal("statistics", i)
		}
	}
	for i := 0; i < 3800; i++ {
		k := "room-" + strconv.Itoa(i)
		x, e := a.Get(k)
		y, f := b.Get(k)
		if fmt.Sprint(e) != fmt.Sprint(f) || !bytes.Equal(x, y) {
			t.Fatal(k, e, f)
		}
	}
}

func TestLazyQueueConcurrent(t *testing.T) {
	cfg := DefaultConfig(time.Hour).WithInitialQueueBytes(7)
	cfg.Shards = 16
	cfg.CleanWindow = 0
	cfg.Verbose = false
	cfg.MaxEntriesInWindow = 8192
	cfg.MaxEntrySize = 512
	c, e := NewBigCache(cfg)
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	var wg sync.WaitGroup
	for j := 0; j < 16; j++ {
		wg.Add(1)
		go func(j int) {
			defer wg.Done()
			for i := 0; i < 400; i++ {
				k := fmt.Sprintf("author-%d-%d", j, i)
				v := bytes.Repeat([]byte{byte(i)}, i%211)
				if err := c.Set(k, v); err != nil {
					t.Error(err)
					return
				}
				x, err := c.Get(k)
				if err != nil || !bytes.Equal(v, x) {
					t.Error("unexpected entry", k, err)
					return
				}
				if i%21 == 0 {
					c.Capacity()
				}
			}
		}(j)
	}
	wg.Wait()
	if c.Len() != 6400 {
		t.Fatal(c.Len())
	}
}
