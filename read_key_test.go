package bigcache

import (
	"bytes"
	"strings"
	"testing"
	"time"
)

type oneBucket struct{}

func (oneBucket) Sum64(string) uint64 { return 11 }

type captureKeys struct{ names []string }

func (l *captureKeys) Printf(_ string, args ...interface{}) {
	if len(args) == 3 {
		l.names = append(l.names, args[0].(string), args[1].(string))
	}
}

func TestReadKeyOwnershipAndCollision(t *testing.T) {
	cfg := DefaultConfig(time.Hour)
	cfg.Shards = 1
	cfg.CleanWindow = 0
	cfg.MaxEntriesInWindow = 64
	cfg.MaxEntrySize = 512
	cfg.Hasher = oneBucket{}
	cfg.Verbose = true
	log := new(captureKeys)
	cfg.Logger = log
	c, err := NewBigCache(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	for _, n := range []int{0, 1, 3, 14, 31, 32, 33, 64, 137, 280} {
		key := strings.Repeat("x", n) + "\x00中"
		miss := key + "!"
		if err := c.Set(key, []byte("value")); err != nil {
			t.Fatal(err)
		}
		v, err := c.Get(key)
		if err != nil || !bytes.Equal(v, []byte("value")) {
			t.Fatal(key, err)
		}
		v[0] = 'X'
		v, err = c.Get(key)
		if err != nil || string(v) != "value" {
			t.Fatal("caller mutated cache", key)
		}
		before := c.Stats()
		log.names = nil
		if _, err = c.Get(miss); err != ErrEntryNotFound {
			t.Fatal(err)
		}
		if c.Stats().Collisions != before.Collisions+1 {
			t.Fatal("wrong collision count")
		}
		if x, _, err := c.GetWithInfo(key); err != nil || string(x) != "value" {
			t.Fatal(err)
		}
		if _, _, err := c.GetWithInfo(miss); err != ErrEntryNotFound {
			t.Fatal(err)
		}
		if len(log.names) != 4 || log.names[2] != miss || log.names[3] != key || c.Stats().Collisions != before.Collisions+2 {
			t.Fatal("metadata collision")
		}
		log.names = log.names[2:]
		if err = c.Reset(); err != nil {
			t.Fatal(err)
		}
		if err = c.Set("replacement", bytes.Repeat([]byte("p"), 400)); err != nil {
			t.Fatal(err)
		}
		if len(log.names) != 2 || log.names[0] != miss || log.names[1] != key {
			t.Fatal("log key changed", log.names)
		}
	}
}
