package bigcache

import (
	"encoding/binary"
)

const (
	maxKeyLength         = 1<<16 - 1                                               // Maximum key length in bytes that fits in keySizeInBytes (uint16)
	timestampSizeInBytes = 8                                                       // Number of bytes used for timestamp
	hashSizeInBytes      = 8                                                       // Number of bytes used for hash
	keySizeInBytes       = 2                                                       // Number of bytes used for size of entry key
	headersSizeInBytes   = timestampSizeInBytes + hashSizeInBytes + keySizeInBytes // Number of bytes used for all headers
)

func writeEntry(blob []byte, timestamp uint64, hash uint64, key string, entry []byte) {
	payload := blob[headersSizeInBytes:]
	writeTimestampAndHash(blob, timestamp, hash)
	binary.LittleEndian.PutUint16(blob[timestampSizeInBytes+hashSizeInBytes:], uint16(len(key)))
	copy(payload, key)
	copy(payload[len(key):], entry)
}

func writeTimestampAndHash(blob []byte, timestamp, hash uint64) {
	binary.LittleEndian.PutUint64(blob, timestamp)
	binary.LittleEndian.PutUint64(blob[timestampSizeInBytes:], hash)
}

func readEntry(data []byte) []byte {
	length := int(binary.LittleEndian.Uint16(data[timestampSizeInBytes+hashSizeInBytes:]))
	return readEntryWithKeyLength(data, length)
}

// readEntryWithKeyLength can use the lookup key length once the stored key matches.
func readEntryWithKeyLength(data []byte, length int) []byte {
	value := data[headersSizeInBytes+length:]

	// Matching len and copy sources lets Go skip zeroing the destination.
	dst := make([]byte, len(value))
	copy(dst, value)

	return dst
}

func readTimestampFromEntry(data []byte) uint64 {
	return binary.LittleEndian.Uint64(data)
}

func readKeyFromEntry(data []byte) string {
	length := int(binary.LittleEndian.Uint16(data[timestampSizeInBytes+hashSizeInBytes:]))

	// copy on read
	dst := make([]byte, length)
	copy(dst, data[headersSizeInBytes:headersSizeInBytes+length])

	return bytesToString(dst)
}

func compareKeyFromEntry(data []byte, key string) bool {
	length := int(binary.LittleEndian.Uint16(data[timestampSizeInBytes+hashSizeInBytes:]))

	return bytesToString(data[headersSizeInBytes:headersSizeInBytes+length]) == key
}

func readHashFromEntry(data []byte) uint64 {
	return binary.LittleEndian.Uint64(data[timestampSizeInBytes:])
}

func resetHashFromEntry(data []byte) {
	binary.LittleEndian.PutUint64(data[timestampSizeInBytes:], 0)
}
