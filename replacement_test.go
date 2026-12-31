package bigcache

import (
	"bytes"
	"testing"
	"time"
)

func TestFailedReplacementDropsRetiredIndex(t *testing.T) {
	cfg := DefaultConfig(time.Hour)
	cfg.Shards = 1
	cfg.MaxEntrySize = 1024
	cfg.MaxEntriesInWindow = 1024
	cfg.HardMaxCacheSize = 1
	cfg.Verbose = false
	cfg.CleanWindow = 0
	c, err := NewBigCache(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := c.Set("one", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if err := c.Set("one", make([]byte, 1<<20)); err == nil {
		t.Fatal("oversized replacement was accepted")
	}
	// The original queue has already evicted every record at this point.
	if c.Len() != 0 {
		t.Fatal("stale queue reference after a failed replacement")
	}
	if err := c.Set("two", bytes.Repeat([]byte("x"), 50)); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Get("one"); err != ErrEntryNotFound {
		t.Fatal("retired key", err)
	}
	if err := c.Set("one", []byte("new")); err != nil {
		t.Fatal(err)
	}
	if v, err := c.Get("two"); err != nil || len(v) != 50 {
		t.Fatal(v, err)
	}
	if v, err := c.Get("one"); err != nil || string(v) != "new" {
		t.Fatal(v, err)
	}
}
