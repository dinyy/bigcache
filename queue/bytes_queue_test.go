package queue

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"path"
	"reflect"
	"runtime"
	"testing"
)

func BenchmarkQueuePushPop(b *testing.B) {
	for _, size := range []int{64, 4096} {
		b.Run(fmt.Sprintf("%dB", size), func(b *testing.B) {
			q := NewBytesQueue(2*size, 0, false)
			data := make([]byte, size)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := q.Push(data); err != nil {
					b.Fatal(err)
				}
				if _, err := q.Pop(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkQueueGet(b *testing.B) {
	for _, size := range []int{64, 256, 4096, 32768} {
		b.Run(fmt.Sprintf("%dB", size), func(b *testing.B) {
			var indexes [256]int
			q := NewBytesQueue(leftMarginIndex+len(indexes)*getNeededSize(size), 0, false)
			data := make([]byte, size)
			for i := range indexes {
				index, err := q.Push(data)
				if err != nil {
					b.Fatal(err)
				}
				indexes[i] = index
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				got, err := q.Get(indexes[i%len(indexes)])
				if err != nil || len(got) != size {
					b.Fatalf("Get returned %d bytes, want %d, error %v", len(got), size, err)
				}
			}
		})
	}
}

func TestPushAndPop(t *testing.T) {
	t.Parallel()

	// given
	queue := NewBytesQueue(10, 0, true)
	entry := []byte("hello")

	// when
	_, err := queue.Pop()

	// then
	assertEqual(t, "Empty queue", err.Error())

	// when
	queue.Push(entry)

	// then
	assertEqual(t, entry, pop(queue))
}

func TestReserve(t *testing.T) {
	want := bytes.Repeat([]byte{'a'}, 127)
	capacity := leftMarginIndex + getNeededSize(len(want))
	q := NewBytesQueue(capacity, capacity, false)
	for _, invalid := range []int{-1, math.MaxInt} {
		if _, dst, err := q.Reserve(invalid); err != errInvalidSize || dst != nil {
			t.Fatalf("Reserve(%d) returned %d bytes and error %v", invalid, len(dst), err)
		}
	}
	index, dst, err := q.Reserve(len(want))
	if err != nil {
		t.Fatal(err)
	}
	assertEqual(t, len(want), len(dst))
	assertEqual(t, len(want), cap(dst))
	copy(dst, want)
	if _, dst, err := q.Reserve(0); err != errFullQueue || dst != nil {
		t.Fatalf("reserving in a full queue returned %d bytes and error %v", len(dst), err)
	}
	got, err := q.Get(index)
	noError(t, err)
	assertEqual(t, want, got)
	assertEqual(t, want, pop(q))
}

func TestReserveWithPrefixFromPoppedEntry(t *testing.T) {
	for _, size := range []int{126, 16381} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			// Popping the only entry reuses its index. Adding a byte widens
			// the length header into the first byte of the old payload.
			q := NewBytesQueue(getNeededSize(size+1)+leftMarginIndex, 0, false)
			want := bytes.Repeat([]byte{'x'}, size)
			_, err := q.Push(want)
			noError(t, err)
			prefix, err := q.Pop()
			noError(t, err)
			index, dst, err := q.ReserveWithPrefix(size+1, prefix)
			if err != nil {
				t.Fatal(err)
			}
			dst[size] = '!'
			got, err := q.Get(index)
			noError(t, err)
			if !bytes.Equal(got, append(want, '!')) {
				t.Fatal("overlapping reservation corrupted the prefix")
			}
		})
	}
}

func TestReserveWithPrefixAcrossGrowth(t *testing.T) {
	q := NewBytesQueue(8, 0, false)
	i, err := q.Push([]byte("old"))
	noError(t, err)
	prefix, err := q.Get(i)
	noError(t, err)
	if _, dst, err := q.ReserveWithPrefix(2, prefix); err != errInvalidSize || dst != nil {
		t.Fatalf("short reservation returned %d bytes and error %v", len(dst), err)
	}
	_, dst, err := q.ReserveWithPrefix(6, prefix)
	if err != nil {
		t.Fatal(err)
	}
	copy(dst[len(prefix):], "new")
	assertEqual(t, []byte("old"), pop(q))
	assertEqual(t, []byte("oldnew"), pop(q))
}

func TestReservedHeaderSizeMatchesEncoding(t *testing.T) {
	var header [binary.MaxVarintLen32]byte
	for _, size := range []int{0, 126, 127, 16381, 16382, 2097148, 2097149, 268435451, 268435452} {
		blockSize := getNeededSize(size)
		if got := binary.PutUvarint(header[:], uint64(blockSize)); got != blockSize-size {
			t.Fatalf("entry of %d bytes reserved %d header bytes, encoded %d", size, blockSize-size, got)
		}
	}
}

func TestPushAtHeaderSizeBoundaries(t *testing.T) {
	for _, size := range []int{0, 1, 126, 127, 16381, 16382, 2097149} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			capacity := leftMarginIndex + getNeededSize(size)
			q := NewBytesQueue(capacity, capacity, false)
			data := bytes.Repeat([]byte{'x'}, size)
			index, err := q.Push(data)
			if err != nil {
				t.Fatal(err)
			}
			got, err := q.Get(index)
			if err != nil || !bytes.Equal(got, data) {
				t.Fatalf("Get returned %d bytes, want %d, error %v", len(got), size, err)
			}
			got, err = q.Pop()
			if err != nil || !bytes.Equal(got, data) {
				t.Fatalf("Pop returned %d bytes, want %d, error %v", len(got), size, err)
			}
		})
	}
}

func TestPeekInvalidBlockSize(t *testing.T) {
	for _, record := range [][]byte{
		{0}, {2}, {3, 0}, // invalid one-byte lengths at the end of the ring
		{0, 0, 0}, {0x81, 0, 0}, {0x82, 0x80, 0}, // smaller than the header
		{4, 0, 0}, {0x80, 1, 0}, {0x80, 0x80, 1}, // larger than the buffer
		{0x80}, {0x80, 0x80}, {0x80, 0x80, 0x80}, // truncated headers
	} {
		q := NewBytesQueue(leftMarginIndex+len(record), 0, false)
		copy(q.array[leftMarginIndex:], record)
		q.count = 1
		if data, size, err := q.peek(leftMarginIndex); err != errIndexOutOfBounds || data != nil || size != 0 {
			t.Errorf("peek(%x) = %x, %d, %v", record, data, size, err)
		}
	}
}

func TestLen(t *testing.T) {
	t.Parallel()

	// given
	queue := NewBytesQueue(100, 0, false)
	entry := []byte("hello")
	assertEqual(t, 0, queue.Len())

	// when
	queue.Push(entry)

	// then
	assertEqual(t, queue.Len(), 1)
}

func TestPeek(t *testing.T) {
	t.Parallel()

	// given
	queue := NewBytesQueue(100, 0, false)
	entry := []byte("hello")

	// when
	read, err := queue.Peek()
	err2 := queue.peekCheckErr(queue.head)
	// then
	assertEqual(t, err, err2)
	assertEqual(t, "Empty queue", err.Error())
	assertEqual(t, 0, len(read))

	// when
	queue.Push(entry)
	read, err = queue.Peek()
	err2 = queue.peekCheckErr(queue.head)

	// then
	assertEqual(t, err, err2)
	noError(t, err)
	assertEqual(t, pop(queue), read)
	assertEqual(t, entry, read)
}

func TestResetFullQueue(t *testing.T) {
	t.Parallel()

	// given
	queue := NewBytesQueue(10, 20, false)

	// when
	queue.Push(blob('a', 3))
	queue.Push(blob('b', 4))

	// when
	assertEqual(t, blob('a', 3), pop(queue)) // space freed at the beginning
	_, err := queue.Push(blob('a', 3))       // will set q.full to true

	// then
	assertEqual(t, err, nil)

	// when
	queue.Reset()
	queue.Push(blob('c', 8)) // should not trigger a re-allocation

	// then
	assertEqual(t, blob('c', 8), pop(queue))
	assertEqual(t, queue.Capacity(), 10)
}

func TestReset(t *testing.T) {
	t.Parallel()

	// given
	queue := NewBytesQueue(100, 0, false)
	entry := []byte("hello")

	// when
	queue.Push(entry)
	queue.Push(entry)
	queue.Push(entry)

	queue.Reset()
	read, err := queue.Peek()

	// then
	assertEqual(t, "Empty queue", err.Error())
	assertEqual(t, 0, len(read))

	// when
	queue.Push(entry)
	read, err = queue.Peek()

	// then
	noError(t, err)
	assertEqual(t, pop(queue), read)
	assertEqual(t, entry, read)

	// when
	read, err = queue.Peek()

	// then
	assertEqual(t, "Empty queue", err.Error())
	assertEqual(t, 0, len(read))
}

func TestReuseAvailableSpace(t *testing.T) {
	t.Parallel()

	// given
	queue := NewBytesQueue(100, 0, false)

	// when
	queue.Push(blob('a', 70))
	queue.Push(blob('b', 20))
	queue.Pop()
	queue.Push(blob('c', 20))

	// then
	assertEqual(t, 100, queue.Capacity())
	assertEqual(t, blob('b', 20), pop(queue))
}

func TestAllocateAdditionalSpace(t *testing.T) {
	t.Parallel()

	// given
	queue := NewBytesQueue(11, 0, false)

	// when
	queue.Push([]byte("hello1"))
	queue.Push([]byte("hello2"))

	// then
	assertEqual(t, 22, queue.Capacity())
}

func TestAllocateAdditionalSpaceForInsufficientFreeFragmentedSpaceWhereHeadIsBeforeTail(t *testing.T) {
	t.Parallel()

	// given
	queue := NewBytesQueue(25, 0, false)

	// when
	queue.Push(blob('a', 3)) // header + entry + left margin = 5 bytes
	queue.Push(blob('b', 6)) // additional 7 bytes
	queue.Pop()              // space freed, 4 bytes available at the beginning
	queue.Push(blob('c', 6)) // 7 bytes needed, 13 bytes available at the tail

	// then
	assertEqual(t, 25, queue.Capacity())
	assertEqual(t, blob('b', 6), pop(queue))
	assertEqual(t, blob('c', 6), pop(queue))
}

func TestUnchangedEntriesIndexesAfterAdditionalMemoryAllocationWhereHeadIsBeforeTail(t *testing.T) {
	t.Parallel()

	// given
	queue := NewBytesQueue(25, 0, false)

	// when
	queue.Push(blob('a', 3))                   // header + entry + left margin = 5 bytes
	index, _ := queue.Push(blob('b', 6))       // additional 7 bytes
	queue.Pop()                                // space freed, 4 bytes available at the beginning
	newestIndex, _ := queue.Push(blob('c', 6)) // 7 bytes needed, 13 available at the tail

	// then
	assertEqual(t, 25, queue.Capacity())
	assertEqual(t, blob('b', 6), get(queue, index))
	assertEqual(t, blob('c', 6), get(queue, newestIndex))
}

func TestAllocateAdditionalSpaceForInsufficientFreeFragmentedSpaceWhereTailIsBeforeHead(t *testing.T) {
	t.Parallel()

	// given
	queue := NewBytesQueue(100, 0, false)

	// when
	queue.Push(blob('a', 70)) // header + entry + left margin = 72 bytes
	queue.Push(blob('b', 10)) // 72 + 10 + 1 = 83 bytes
	queue.Pop()               // space freed at the beginning
	queue.Push(blob('c', 30)) // 31 bytes used at the beginning, tail pointer is before head pointer
	queue.Push(blob('d', 40)) // 41 bytes needed but no available in one segment, allocate new memory

	// then
	assertEqual(t, 200, queue.Capacity())
	assertEqual(t, blob('c', 30), pop(queue))
	// empty blob fills space between tail and head,
	// created when additional memory was allocated,
	// it keeps current entries indexes unchanged
	assertEqual(t, blob(0, 39), pop(queue))
	assertEqual(t, blob('b', 10), pop(queue))
	assertEqual(t, blob('d', 40), pop(queue))
}

func TestAllocateAdditionalSpaceForInsufficientFreeFragmentedSpaceWhereTailIsBeforeHead128(t *testing.T) {
	t.Parallel()

	// given
	queue := NewBytesQueue(200, 0, false)

	// when
	queue.Push(blob('a', 30))  //  header + entry + left margin = 32 bytes
	queue.Push(blob('b', 1))   // 32 + 128 + 1 = 161 bytes
	queue.Push(blob('b', 125)) // 32 + 128 + 1 = 161 bytes
	queue.Push(blob('c', 20))  //  160 + 20 + 1 = 182
	queue.Pop()                // space freed at the beginning
	queue.Pop()                // free 2 bytes
	queue.Pop()                // free 126
	queue.Push(blob('d', 30))  // 31 bytes used at the beginning, tail pointer is before head pointer, now free space is 128 bytes
	queue.Push(blob('e', 160)) // invoke allocateAdditionalMemory but fill 127 bytes free space (It should be 128 bytes, but 127 are filled, leaving one byte unfilled)

	// then
	assertEqual(t, 400, queue.Capacity())
	assertEqual(t, blob('d', 30), pop(queue))
	assertEqual(t, blob(0, 126), pop(queue))  //126 bytes data with 2bytes header only possible as empty entry
	assertEqual(t, blob('c', 20), pop(queue)) //The data is not expected
	assertEqual(t, blob('e', 160), pop(queue))
}

func TestUnchangedEntriesIndexesAfterAdditionalMemoryAllocationWhereTailIsBeforeHead(t *testing.T) {
	t.Parallel()

	// given
	queue := NewBytesQueue(100, 0, false)

	// when
	queue.Push(blob('a', 70))                   // header + entry + left margin = 72 bytes
	index, _ := queue.Push(blob('b', 10))       // 72 + 10 + 1 = 83 bytes
	queue.Pop()                                 // space freed at the beginning
	queue.Push(blob('c', 30))                   // 31 bytes used at the beginning, tail pointer is before head pointer
	newestIndex, _ := queue.Push(blob('d', 40)) // 41 bytes needed but no available in one segment, allocate new memory

	// then
	assertEqual(t, 200, queue.Capacity())
	assertEqual(t, blob('b', 10), get(queue, index))
	assertEqual(t, blob('d', 40), get(queue, newestIndex))
}

func TestAllocateAdditionalSpaceForValueBiggerThanInitQueue(t *testing.T) {
	t.Parallel()

	// given
	queue := NewBytesQueue(11, 0, false)

	// when
	queue.Push(blob('a', 100))
	// then
	assertEqual(t, blob('a', 100), pop(queue))
	// 224 = (101 + 11) * 2
	assertEqual(t, 224, queue.Capacity())
}

func TestAllocateAdditionalSpaceForValueBiggerThanQueue(t *testing.T) {
	t.Parallel()

	// given
	queue := NewBytesQueue(21, 0, false)

	// when
	queue.Push(make([]byte, 2))
	queue.Push(make([]byte, 2))
	queue.Push(make([]byte, 100))

	// then
	queue.Pop()
	queue.Pop()
	assertEqual(t, make([]byte, 100), pop(queue))
	// 244 = (101 + 21) * 2
	assertEqual(t, 244, queue.Capacity())
}

func TestPopWholeQueue(t *testing.T) {
	t.Parallel()

	// given
	queue := NewBytesQueue(13, 0, false)

	// when
	queue.Push([]byte("a"))
	queue.Push([]byte("b"))
	queue.Pop()
	queue.Pop()
	queue.Push([]byte("c"))

	// then
	assertEqual(t, 13, queue.Capacity())
	assertEqual(t, []byte("c"), pop(queue))
}

func TestGetEntryFromIndex(t *testing.T) {
	t.Parallel()

	// given
	queue := NewBytesQueue(20, 0, false)

	// when
	queue.Push([]byte("a"))
	index, _ := queue.Push([]byte("b"))
	queue.Push([]byte("c"))
	result, _ := queue.Get(index)

	// then
	assertEqual(t, []byte("b"), result)
}

func TestGetEntryFromInvalidIndex(t *testing.T) {
	t.Parallel()

	// given
	queue := NewBytesQueue(1, 0, false)
	queue.Push([]byte("a"))

	// when
	result, err := queue.Get(0)
	err2 := queue.CheckGet(0)

	// then
	assertEqual(t, err, err2)
	assertEqual(t, []byte(nil), result)
	assertEqual(t, "Index must be greater than zero. Invalid index.", err.Error())
}

func TestGetEntryFromIndexOutOfRange(t *testing.T) {
	t.Parallel()

	// given
	queue := NewBytesQueue(1, 0, false)
	queue.Push([]byte("a"))

	// when
	result, err := queue.Get(42)
	err2 := queue.CheckGet(42)

	// then
	assertEqual(t, err, err2)
	assertEqual(t, []byte(nil), result)
	assertEqual(t, "Index out of range", err.Error())
}

func TestGetEntryFromEmptyQueue(t *testing.T) {
	t.Parallel()

	// given
	queue := NewBytesQueue(13, 0, false)

	// when
	result, err := queue.Get(1)
	err2 := queue.CheckGet(1)

	// then
	assertEqual(t, err, err2)
	assertEqual(t, []byte(nil), result)
	assertEqual(t, "Empty queue", err.Error())
}

func TestMaxSizeLimit(t *testing.T) {
	t.Parallel()

	// given
	queue := NewBytesQueue(30, 50, false)

	// when
	queue.Push(blob('a', 25))
	queue.Push(blob('b', 5))
	capacity := queue.Capacity()
	_, err := queue.Push(blob('c', 20))

	// then
	assertEqual(t, 50, capacity)
	assertEqual(t, "Full queue. Maximum size limit reached.", err.Error())
	assertEqual(t, blob('a', 25), pop(queue))
	assertEqual(t, blob('b', 5), pop(queue))
}

func TestPushEntryAfterAllocateAdditionMemory(t *testing.T) {
	t.Parallel()

	// given
	queue := NewBytesQueue(9, 20, true)

	// when
	queue.Push([]byte("aaa"))
	queue.Push([]byte("bb"))
	queue.Pop()

	// allocate more memory
	assertEqual(t, 9, queue.Capacity())
	queue.Push([]byte("c"))
	assertEqual(t, 18, queue.Capacity())

	// push after allocate
	_, err := queue.Push([]byte("d"))
	noError(t, err)
}

func TestPushEntryAfterAllocateAdditionMemoryInFull(t *testing.T) {
	t.Parallel()

	// given
	queue := NewBytesQueue(9, 40, true)

	// when
	queue.Push([]byte("aaa"))
	queue.Push([]byte("bb"))
	_, err := queue.Pop()
	noError(t, err)

	queue.Push([]byte("c"))
	queue.Push([]byte("d"))
	queue.Push([]byte("e"))
	_, err = queue.Pop()
	noError(t, err)
	_, err = queue.Pop()
	noError(t, err)
	queue.Push([]byte("fff"))
	_, err = queue.Pop()
	noError(t, err)
}

func TestPushAndGetEmptyEntry(t *testing.T) {
	t.Parallel()

	queue := NewBytesQueue(10, 0, false)

	index, err := queue.Push([]byte{})
	noError(t, err)

	result, err := queue.Get(index)
	noError(t, err)
	assertEqual(t, []byte{}, result)
}

func TestGetStaleIndexReturnsError(t *testing.T) {
	t.Parallel()

	q := NewBytesQueue(50, 0, false)

	q.Push([]byte("aaa"))
	staleIdx, _ := q.Push(bytes.Repeat([]byte{0xff}, 20))
	q.Push(bytes.Repeat([]byte{0}, 20))

	q.Pop()
	q.Pop()

	// Wraps tail to beginning, overwrites staleIdx position with 0xff data bytes.
	// Reading uvarint from staleIdx now hits 0xff continuation bytes,
	// decoding overflows and panicked before the bounds check fix.
	q.Push(bytes.Repeat([]byte{0xff}, 24))

	_, err := q.Get(staleIdx)
	if err == nil {
		t.Fatal("expected error for stale index pointing to overwritten data")
	}
}

func pop(queue *BytesQueue) []byte {
	entry, err := queue.Pop()
	if err != nil {
		panic(err)
	}
	return entry
}

func get(queue *BytesQueue, index int) []byte {
	entry, err := queue.Get(index)
	if err != nil {
		panic(err)
	}
	return entry
}

func blob(char byte, len int) []byte {
	return bytes.Repeat([]byte{char}, len)
}

func assertEqual(t *testing.T, expected, actual interface{}, msgAndArgs ...interface{}) {
	if !objectsAreEqual(expected, actual) {
		_, file, line, _ := runtime.Caller(1)
		file = path.Base(file)
		t.Errorf("\n%s:%d: Not equal: \n"+
			"expected: %T(%#v)\n"+
			"actual  : %T(%#v)\n",
			file, line, expected, expected, actual, actual)
	}
}

func noError(t *testing.T, e error) {
	if e != nil {
		_, file, line, _ := runtime.Caller(1)
		file = path.Base(file)
		t.Errorf("\n%s:%d: Error is not nil: \n"+
			"actual  : %T(%#v)\n", file, line, e, e)
	}
}

func FuzzBytesQueue(f *testing.F) {
	// First 2 bytes encode queue config:
	//   [0] initialCapacity: b+1 → 1..256
	//   [1] maxCapacity:     b*4 → 0..1020 (0=unlimited)
	// Remaining bytes encode operations: each byte is consumed as
	// op (% 4): 0=Push(size, payload…), 1=Pop, 2=Get(index), 3=Peek.
	f.Add([]byte{
		29, 0, // config: capacity=30, maxCapacity=0
		0, 10, 'h', 'e', 'l', 'l', 'o', // Push "hello"
		1,                                // Pop
		0, 3, 'a', 'b', 'c',             // Push "abc"
		2,                                // Get(indices[0])
		0, 200, 'x',                      // Push empty (size truncated)
	})
	f.Add([]byte{
		0, 25, // config: capacity=1, maxCapacity=100
		0, 5, 'a', 'b', 'c', 'd', 'e',  // Push "abcde"
		0, 3, 'x', 'y', 'z',             // Push "xyz"
		1,                                // Pop
		3,                                // Peek
	})

	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) < 2 {
			return
		}
		q := NewBytesQueue(int(data[0])+1, int(data[1])*4, false)
		data = data[2:]
		var indices []int

		i := 0
		for i < len(data) {
			op := data[i] % 4
			i++

			switch op {
			case 0:
				if i >= len(data) {
					return
				}
				size := int(data[i])
				i++
				if i+size > len(data) {
					size = len(data) - i
				}
				idx, _ := q.Push(data[i : i+size])
				if idx >= 0 {
					indices = append(indices, idx)
				}
				i += size

			case 1:
				q.Pop()

			case 2:
				if len(indices) > 0 && i < len(data) {
					idx := indices[int(data[i])%len(indices)]
					i++
					q.Get(idx)
				}

			case 3:
				q.Peek()
			}
		}
	})
}

func objectsAreEqual(expected, actual interface{}) bool {
	if expected == nil || actual == nil {
		return expected == actual
	}

	exp, ok := expected.([]byte)
	if !ok {
		return reflect.DeepEqual(expected, actual)
	}

	act, ok := actual.([]byte)
	if !ok {
		return false
	}
	if exp == nil || act == nil {
		return exp == nil && act == nil
	}
	return bytes.Equal(exp, act)
}
