package bigcache

import (
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestEntryKeySurvivesReuse(t *testing.T) {
	for _, n := range []int{0, 1, 3, 8, 16, 32, 64, 65535} {
		key := strings.Repeat("z", n)
		var buf []byte
		b := wrapEntry(1, 5, key, []byte("v"), &buf)
		got := readKeyFromEntry(b)
		if string(readEntry(b)) != "v" {
			t.Fatal(n)
		}
		for i := range b {
			b[i] = 0
		}
		runtime.GC()
		if got != key {
			t.Fatalf("key of length %d changed", n)
		}
	}
}
func TestIteratorRetainsDecodedKeys(t *testing.T) {
	c, e := NewBigCache(Config{Shards: 1, MaxEntriesInWindow: 4, MaxEntrySize: 32, LifeWindow: time.Hour})
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	if err := c.Set("key", []byte("one")); err != nil {
		t.Fatal(err)
	}
	it := c.Iterator()
	if !it.SetNext() {
		t.Fatal("missing")
	}
	item, err := it.Value()
	if err != nil {
		t.Fatal(err)
	}
	c.Reset()
	c.Set("new", []byte("two"))
	runtime.GC()
	if item.Key() != "key" || string(item.Value()) != "one" {
		t.Fatal(item)
	}
}
