package queue

import (
	"encoding/binary"
	"log"
	"math"
	"time"
)

const (
	// Number of bytes to encode 0 in uvarint format
	minimumHeaderSize = 17 // 1 byte blobsize + timestampSizeInBytes + hashSizeInBytes
	// Bytes before left margin are not used. Zero index means element does not exist in queue, useful while reading slice from index
	leftMarginIndex = 1
)

var (
	errEmptyQueue       = &queueError{"Empty queue"}
	errInvalidIndex     = &queueError{"Index must be greater than zero. Invalid index."}
	errIndexOutOfBounds = &queueError{"Index out of range"}
	errFullQueue        = &queueError{"Full queue. Maximum size limit reached."}
	errInvalidSize      = &queueError{"Invalid entry size."}
)

// BytesQueue is a non-thread safe queue type of fifo based on bytes array.
// For every push operation index of entry is returned. It can be used to read the entry later
type BytesQueue struct {
	// Get reads the count and the backing slice on every lookup.
	count       int
	array       []byte
	capacity    int
	maxCapacity int
	head        int
	tail        int
	rightMargin int
	full        bool
	verbose     bool
}

type queueError struct {
	message string
}

// getNeededSize returns the number of bytes an entry of length need in the queue
func getNeededSize(length int) int {
	var header int
	switch {
	case length < 127: // 1<<7-1
		header = 1
	case length < 16382: // 1<<14-2
		header = 2
	case length < 2097149: // 1<<21 -3
		header = 3
	case length < 268435452: // 1<<28 -4
		header = 4
	default:
		header = 5
	}

	return length + header
}

// NewBytesQueue initialize new bytes queue.
// capacity is used in bytes array allocation
// When verbose flag is set then information about memory allocation are printed
func NewBytesQueue(capacity int, maxCapacity int, verbose bool) *BytesQueue {
	return &BytesQueue{
		array:       make([]byte, capacity),
		capacity:    capacity,
		maxCapacity: maxCapacity,
		tail:        leftMarginIndex,
		head:        leftMarginIndex,
		rightMargin: leftMarginIndex,
		verbose:     verbose,
	}
}

// Reset removes all entries from queue
func (q *BytesQueue) Reset() {
	// Just reset indexes
	q.tail = leftMarginIndex
	q.head = leftMarginIndex
	q.rightMargin = leftMarginIndex
	q.count = 0
	q.full = false
}

// Push copies entry at the end of queue and moves tail pointer. Allocates more space if needed.
// Returns index for pushed data or error if maximum size queue limit is reached.
func (q *BytesQueue) Push(data []byte) (int, error) {
	index, _, err := q.ReserveWithPrefix(len(data), data)
	return index, err
}

// Reserve appends an entry of length bytes and returns its index and writable storage.
// The caller must fill the entire slice before using the queue again. The slice may
// contain previous contents and is valid only until the next queue mutation.
func (q *BytesQueue) Reserve(length int) (int, []byte, error) {
	return q.ReserveWithPrefix(length, nil)
}

// ReserveWithPrefix reserves an entry of length bytes and copies prefix to its
// beginning. The caller must fill the remainder before using the queue again.
// A prefix from Get, Peek or Pop may be reused across pops until the next
// successful write or Reset, including when this reservation overlaps it.
func (q *BytesQueue) ReserveWithPrefix(length int, prefix []byte) (int, []byte, error) {
	neededSize := getNeededSize(length)
	// Queue record lengths use at most five varint bytes.
	if length < len(prefix) || neededSize < length || uint64(neededSize) >= 1<<(7*binary.MaxVarintLen32) {
		return -1, nil, errInvalidSize
	}

	if !q.canInsertAfterTail(neededSize) {
		if q.canInsertBeforeHead(neededSize) {
			q.tail = leftMarginIndex
		} else if (q.maxCapacity > 0 && neededSize >= q.maxCapacity-q.capacity) || neededSize > math.MaxInt-q.capacity {
			return -1, nil, errFullQueue
		} else {
			q.allocateAdditionalMemory(neededSize)
		}
	}

	index := q.tail
	block := q.reserveBlock(neededSize)
	dst := block[neededSize-length:]
	if len(prefix) != 0 {
		// The new length header can overlap the prefix of a popped entry.
		copy(dst, prefix)
	}
	binary.PutUvarint(block, uint64(neededSize))
	return index, dst, nil
}

func (q *BytesQueue) allocateAdditionalMemory(minimum int) {
	start := time.Now()
	if q.capacity < minimum {
		q.capacity += minimum
	}
	limit := q.maxCapacity
	if limit <= 0 {
		limit = math.MaxInt
	}
	if q.capacity > limit/2 {
		q.capacity = limit
	} else {
		q.capacity *= 2
	}

	oldArray := q.array
	q.array = make([]byte, q.capacity)

	if leftMarginIndex != q.rightMargin {
		copy(q.array, oldArray[:q.rightMargin])

		if q.tail <= q.head {
			if q.tail != q.head {
				// A zero-filled record bridges the unused gap after growth.
				padding := q.reserveBlock(q.head - q.tail)
				headerSize := binary.PutUvarint(padding, uint64(len(padding)))
				clear(padding[headerSize:])
			}

			q.head = leftMarginIndex
			q.tail = q.rightMargin
		}
	}

	q.full = false

	if q.verbose {
		log.Printf("Allocated new queue in %s; Capacity: %d \n", time.Since(start), q.capacity)
	}
}

func (q *BytesQueue) reserveBlock(blockSize int) []byte {
	end := q.tail + blockSize
	block := q.array[q.tail:end:end]
	q.tail = end

	if q.tail > q.head {
		q.rightMargin = q.tail
	}
	q.full = q.tail == q.head

	q.count++
	return block
}

// Pop reads the oldest entry from queue and moves head pointer to the next one
func (q *BytesQueue) Pop() ([]byte, error) {
	data, blockSize, err := q.peek(q.head)
	if err != nil {
		return nil, err
	}

	q.head += blockSize
	q.count--

	if q.head == q.rightMargin {
		q.head = leftMarginIndex
		if q.tail == q.rightMargin {
			q.tail = leftMarginIndex
		}
		q.rightMargin = q.tail
	}

	q.full = false

	return data, nil
}

// Peek reads the oldest entry from list without moving head pointer
func (q *BytesQueue) Peek() ([]byte, error) {
	data, _, err := q.peek(q.head)
	return data, err
}

// Get reads entry from index
func (q *BytesQueue) Get(index int) ([]byte, error) {
	data, _, err := q.peek(index)
	return data, err
}

// CheckGet checks if an entry can be read from index
func (q *BytesQueue) CheckGet(index int) error {
	return q.peekCheckErr(index)
}

// Capacity returns number of allocated bytes for queue
func (q *BytesQueue) Capacity() int {
	return q.capacity
}

// Len returns number of entries kept in queue
func (q *BytesQueue) Len() int {
	return q.count
}

// Error returns error message
func (e *queueError) Error() string {
	return e.message
}

// peekCheckErr is identical to peek, but does not actually return any data
func (q *BytesQueue) peekCheckErr(index int) error {

	if q.count == 0 {
		return errEmptyQueue
	}

	if index <= 0 {
		return errInvalidIndex
	}

	if index >= len(q.array) {
		return errIndexOutOfBounds
	}
	return nil
}

// peek returns the entry and its total size, including the varint header.
func (q *BytesQueue) peek(index int) ([]byte, int, error) {
	if q.count == 0 {
		return nil, 0, errEmptyQueue
	}
	if index <= 0 {
		return nil, 0, errInvalidIndex
	}
	if index >= len(q.array) {
		return nil, 0, errIndexOutOfBounds
	}

	// Load the first byte before slicing so arm64 can use index directly
	// without waiting for the slice base address.
	first := q.array[index]
	src := q.array[index:]
	// A single-byte header needs no lookahead, even at the end of the ring.
	if first < 0x80 {
		return readBlock(src, uint64(first), 1)
	}
	if len(src) >= 3 {
		size := uint64(first & 0x7f)
		if src[1] < 0x80 {
			return readBlock(src, size|uint64(src[1])<<7, 2)
		}
		if src[2] < 0x80 {
			return readBlock(src, size|uint64(src[1]&0x7f)<<7|uint64(src[2])<<14, 3)
		}
	}
	blockSize, n := binary.Uvarint(src)
	return readBlock(src, blockSize, n)
}

func readBlock(src []byte, blockSize uint64, n int) ([]byte, int, error) {
	if n <= 0 || blockSize < uint64(n) || blockSize > uint64(len(src)) {
		return nil, 0, errIndexOutOfBounds
	}
	return src[n:int(blockSize)], int(blockSize), nil
}

// canInsertAfterTail returns true if it's possible to insert an entry of size of need after the tail of the queue
func (q *BytesQueue) canInsertAfterTail(need int) bool {
	if q.full {
		return false
	}
	if q.tail >= q.head {
		return q.capacity-q.tail >= need
	}
	// 1. there is exactly need bytes between head and tail, so we do not need
	// to reserve extra space for a potential empty entry when realloc this queue
	// 2. still have unused space between tail and head, then we must reserve
	// at least headerEntrySize bytes so we can put an empty entry
	gap := q.head - q.tail
	return gap == need || gap-need >= minimumHeaderSize
}

// canInsertBeforeHead returns true if it's possible to insert an entry of size of need before the head of the queue
func (q *BytesQueue) canInsertBeforeHead(need int) bool {
	if q.full || q.tail < q.head {
		return false
	}
	gap := q.head - leftMarginIndex
	return gap == need || gap-need >= minimumHeaderSize
}
