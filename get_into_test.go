package bigcache

import (
	"bytes"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestGetIntoBuffers(t *testing.T) {
	cfg := DefaultConfig(time.Hour)
	cfg.CleanWindow = 0
	cfg.Verbose = false
	cfg.Shards = 2
	cfg.MaxEntriesInWindow = 128
	cfg.MaxEntrySize = 512
	cfg.Hasher = oneBucket{}
	c, err := NewBigCache(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	for _, n := range []int{0, 1, 3, 7, 23, 64, 257, 1024, 65536} {
		v := bytes.Repeat([]byte("x"), n)
		if err = c.Set("room", v); err != nil {
			t.Fatal(err)
		}
		for _, size := range []int{0, 1, n / 2, n, n + 1, n + 128} {
			for _, miss := range []bool{false, true} {
				backing := bytes.Repeat([]byte{241}, size+23)
				dst := backing[5 : 5+size/2 : 5+size]
				old := append([]byte(nil), backing...)
				key := "room"
				if miss {
					key = "other"
				}
				got, e := c.GetInto(key, dst)
				if miss {
					if got != nil || e != ErrEntryNotFound || !bytes.Equal(old, backing) {
						t.Fatal("collision")
					}
					continue
				}
				if e != nil || got == nil || !bytes.Equal(got, v) {
					t.Fatal(n, size, e)
				}
				if n > size && !bytes.Equal(old, backing) {
					t.Fatal("touched undersized buffer")
				}
				if n <= size {
					if n > 0 && &got[0] != &backing[5] {
						t.Fatal("did not reuse")
					}
					if !bytes.Equal(old[:5], backing[:5]) || !bytes.Equal(old[5+n:], backing[5+n:]) {
						t.Fatal("overrun")
					}
				}
				if len(got) > 0 {
					got[0]++
				}
				want, e := c.Get("room")
				if e != nil || want == nil || !bytes.Equal(v, want) {
					t.Fatal("returned slice aliases queue")
				}
			}
		}
	}
}
func TestGetIntoParallel(t *testing.T) {
	cfg := DefaultConfig(time.Hour)
	cfg.CleanWindow = 0
	cfg.Verbose = false
	cfg.Shards = 8
	cfg.MaxEntriesInWindow = 500
	c, e := NewBigCache(cfg)
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	var wg sync.WaitGroup
	for i := 0; i < 12; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			k := fmt.Sprintf("id=%d", id)
			var dst []byte
			for j := 0; j < 1200; j++ {
				v := bytes.Repeat([]byte{byte(j + id)}, j%220)
				if err := c.Set(k, v); err != nil {
					t.Error(err)
					return
				}
				got, err := c.GetInto(k, dst)
				if err != nil || !bytes.Equal(got, v) {
					t.Error("bad result", j, err)
					return
				}
				dst = got
			}
		}(i)
	}
	wg.Wait()
}
