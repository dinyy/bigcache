package queue

import (
	"bytes"
	"fmt"
	"math/rand"
	"testing"
)

func TestPartialBackingMatchesRing(t *testing.T) {
	for _, n := range []int{-1, 0, 1, 4, 9, 61, 257, 4096, 65536} {
		for _, limit := range []int{0, 4096, 8095, 32768} {
			r := rand.New(rand.NewSource(int64(737 + limit)))
			a, b := NewBytesQueue(4096, limit, false), NewBytesQueueWithBacking(4096, limit, false, n)
			want := 4096
			if n > 0 && n < want {
				want = n
			}
			if b.Capacity() != want {
				t.Fatal(n, b.Capacity())
			}
			for i := 0; i < 3500; i++ {
				if i%477 == 0 {
					a.Reset()
					b.Reset()
				}
				if r.Intn(3) == 0 {
					x, e := a.Pop()
					y, g := b.Pop()
					if fmt.Sprint(e) != fmt.Sprint(g) || !bytes.Equal(x, y) {
						t.Fatal("pop", n, limit, i)
					}
				} else {
					data := bytes.Repeat([]byte{byte(i)}, r.Intn(400)+18)
					x, e := a.Push(data)
					y, g := b.Push(data)
					if x != y || fmt.Sprint(e) != fmt.Sprint(g) {
						t.Fatal("push", n, limit, i)
					}
					if g == nil {
						z, h := b.Get(y)
						if h != nil || !bytes.Equal(z, data) || b.CheckGet(y) != nil {
							t.Fatal("get", n, limit, i)
						}
					}
				}
				if a.head != b.head || a.tail != b.tail || a.rightMargin != b.rightMargin || a.Len() != b.Len() || a.capacity != b.capacity || b.Capacity() > a.Capacity() {
					t.Fatal("cursor", n, limit, i)
				}
				x, e := a.Peek()
				y, g := b.Peek()
				if fmt.Sprint(e) != fmt.Sprint(g) || !bytes.Equal(x, y) {
					t.Fatal("peek", n, limit, i)
				}
			}
		}
	}
}

func TestPartialBackingAtBoundary(t *testing.T) {
	for _, size := range []int{0, 1, 7, 125, 126, 127, 128, 16381, 16382, 16383, 65534} {
		a := NewBytesQueue(1<<17, 1<<17, false)
		data := bytes.Repeat([]byte{31}, size)
		if _, err := a.Push(data); err != nil {
			t.Fatal(err)
		}
		for _, n := range []int{1, a.tail - 1, a.tail, a.tail + 1} {
			b := NewBytesQueueWithBacking(1<<17, 1<<17, false, n)
			at, e := b.Push(data)
			if e != nil {
				t.Fatal(size, n, e)
			}
			v, e := b.Get(at)
			if e != nil || !bytes.Equal(v, data) || b.CheckGet(at) != nil {
				t.Fatal(size, n, e)
			}
			for k := 0; k < 100; k++ {
				if _, err := b.Push([]byte("payload")); err != nil {
					t.Fatal(err)
				}
			}
			v, e = b.Get(at)
			if e != nil || !bytes.Equal(v, data) {
				t.Fatal("index after growth", size, n, e)
			}
		}
	}
}
