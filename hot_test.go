package bigcache

import (
	"bytes"
	"fmt"
	"github.com/allegro/bigcache/queue"
	"math/rand"
	"sync"
	"testing"
	"time"
)

type fixedZeroHash struct{}

func (fixedZeroHash) Sum64(string) uint64 { return 0 }
func smallConfig() Config {
	return Config{Shards: 1, HardMaxCacheSize: 1, MaxEntrySize: 64, MaxEntriesInWindow: 16, LifeWindow: 5 * time.Second}
}

func TestProtectionExpiresBehindYoungerHead(t *testing.T) {
	var expired, deleted int
	clock := &mockedClock{value: 1}
	cfg := smallConfig()
	cfg.OnRemoveWithReason = func(k string, v []byte, r RemoveReason) {
		if k == "hot" {
			if string(v) != "value" {
				t.Fatal(v)
			}
			switch r {
			case Expired:
				expired++
			case Deleted:
				deleted++
			default:
				t.Fatal(r)
			}
		}
	}
	c, err := newProtectedCache(cfg, clock)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	s := c.shards[0]
	c.Set("hot", []byte("value"))
	c.Get("hot")
	clock.set(3)
	c.Set("new", []byte("young"))
	if s.rescue(3) {
		t.Fatal("promoted on a single read")
	}
	c.Get("hot")
	if !s.rescue(3) || len(s.hot.moved) != 1 {
		t.Fatal("not moved")
	}
	it := c.Iterator()
	for it.SetNext() {
		item, e := it.Value()
		if e != nil || item.Key() == "hot" && item.Timestamp() != 1 {
			t.Fatal(item, e)
		}
	}
	c.cleanUp(6)
	if _, err := c.Get("hot"); err != nil {
		t.Fatal("expired at boundary")
	}
	c.cleanUp(7)
	if _, err := c.Get("hot"); err != ErrEntryNotFound || expired != 1 {
		t.Fatal(err, expired)
	}
	if v, err := c.Get("new"); err != nil || string(v) != "young" {
		t.Fatal(v, err)
	}
	c.cleanUp(30)
	if c.Len() != 0 || expired != 1 || deleted != 0 || len(s.hot.moved) != 0 {
		t.Fatal(c.Len(), expired, deleted)
	}
}
func TestProtectionOverwriteDeleteReset(t *testing.T) {
	for _, op := range []string{"overwrite", "delete", "reset"} {
		clock := &mockedClock{value: 1}
		c, e := newProtectedCache(smallConfig(), clock)
		if e != nil {
			t.Fatal(e)
		}
		s := c.shards[0]
		c.Set("hot", []byte("A"))
		c.Get("hot")
		c.Get("hot")
		clock.set(3)
		c.Set("other", nil)
		if !s.rescue(3) {
			t.Fatal(op)
		}
		switch op {
		case "delete":
			if c.Delete("hot") != nil {
				t.Fatal(op)
			}
		case "reset":
			c.Reset()
		}
		c.Set("hot", []byte("B"))
		if len(s.hot.moved) != 0 {
			t.Fatal("left stale deadlines")
		}
		c.cleanUp(7)
		if v, e := c.Get("hot"); e != nil || string(v) != "B" {
			t.Fatal(op, v, e)
		}
		c.Close()
	}
}
func TestProtectionZeroHash(t *testing.T) {
	cfg := smallConfig()
	cfg.Hasher = fixedZeroHash{}
	c, e := NewBigCacheWithReadProtection(cfg)
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	s := c.shards[0]
	c.Set("first", []byte("A"))
	c.Set("second", []byte("B"))
	if e = s.removeOldestEntry(NoSpace); e != nil {
		t.Fatal(e)
	}
	if v, e := c.Get("second"); e != nil || string(v) != "B" {
		t.Fatal(v, e)
	}
}
func TestReadProtectionRing(t *testing.T) {
	clock := &mockedClock{value: 1}
	c, e := newProtectedCache(smallConfig(), clock)
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	s := c.shards[0]
	s.entries = *queue.NewBytesQueue(4096, 4096, false)
	rng := rand.New(rand.NewSource(733))
	last := map[string][]byte{}
	for i := 0; i < 20000; i++ {
		k := fmt.Sprint("key", rng.Intn(39))
		if i%313 == 0 {
			clock.set(clock.value + 1)
			s.cleanUp(uint64(clock.value))
		}
		if i%619 == 0 {
			if err := c.Reset(); err != nil {
				t.Fatal(err)
			}
			last = map[string][]byte{}
		}
		switch rng.Intn(12) {
		case 0:
			c.Delete(k)
			delete(last, k)
		case 1, 2, 3:
			v := bytes.Repeat([]byte{byte(i)}, rng.Intn(320))
			if e := c.Set(k, v); e != nil {
				t.Fatal(i, e)
			}
			last[k] = v
		default:
			if v, err := c.Get(k); err == nil {
				if want, ok := last[k]; !ok || !bytes.Equal(want, v) {
					t.Fatalf("record %d key %s stale", i, k)
				}
				if len(v) > 0 {
					v[0]++
				}
			} else if err != ErrEntryNotFound {
				t.Fatal(err)
			}
		}
		if c.Capacity() != 4096 || len(s.hot.moved) > c.Len() {
			t.Fatal("unexpected growth")
		}
		if i%47 == 0 {
			for h, idx := range s.hashmap {
				entry, e := s.entries.Get(int(idx))
				if e != nil || readHashFromEntry(entry) != h {
					t.Fatal("invalid index")
				}
				if !bytes.Equal(readEntry(entry), last[readKeyFromEntry(entry)]) {
					t.Fatal("invalid payload")
				}
			}
		}
	}
}
func TestProtectionConcurrent(t *testing.T) {
	cfg := smallConfig()
	c, e := NewBigCacheWithReadProtection(cfg)
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 3000; i++ {
				k := fmt.Sprint((i*13 + g) % 499)
				if i%5 == 0 {
					c.Set(k, bytes.Repeat([]byte(k), 170))
				}
				if i%83 == 0 {
					c.Delete(k)
				}
				if v, e := c.Get(k); e == nil && !bytes.Equal(v, bytes.Repeat([]byte(k), 170)) {
					t.Error("corrupt entry")
					return
				}
			}
		}(g)
	}
	wg.Wait()
}
func TestProtectionRequiresBound(t *testing.T) {
	for _, cfg := range []Config{{}, {Shards: 4}, {Shards: 3, HardMaxCacheSize: 1}} {
		if c, e := NewBigCacheWithReadProtection(cfg); e == nil || c != nil {
			t.Fatal(cfg)
		}
	}
}

func TestProtectionPauseAndRecovery(t *testing.T) {
	p := readProtection{words: []uint32{3}}
	for j := 0; j < 3; j++ {
		if p.eligible(1, 7) {
			t.Fatal("unused move granted another chance")
		}
	}
	if p.paused != 28 {
		t.Fatal(p.paused)
	}
	c, err := NewBigCacheWithReadProtection(smallConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	s := c.shards[0]
	s.hot.paused = p.paused
	for j := 0; j < 28; j++ {
		if s.rescue(1) {
			t.Fatal("early restart")
		}
	}
	if s.hot.paused != 0 {
		t.Fatal(s.hot.paused)
	}
	c.Set("recover", []byte("x"))
	c.Get("recover")
	c.Get("recover")
	if !s.rescue(uint64(s.clock.epoch())) {
		t.Fatal("failed to recover")
	}
}
func TestReadProtectionClockReversal(t *testing.T) {
	clk := &mockedClock{value: 41}
	c, e := newProtectedCache(smallConfig(), clk)
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	c.Set("a", nil)
	c.Get("a")
	c.Get("a")
	clk.set(42)
	c.Set("b", nil)
	if !c.shards[0].rescue(42) {
		t.Fatal("not moved")
	}
	c.cleanUp(38)
	if c.Len() != 2 {
		t.Fatal("early cleanup")
	}
}
