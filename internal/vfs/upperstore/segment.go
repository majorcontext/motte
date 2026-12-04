package upperstore

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
)

const (
	segHeader = 16
	segMagic  = "MTJ\x01"
)

func segmentName(first uint64) string { return fmt.Sprintf("%016x.log", first) }

func encodeSegHeader(first uint64) []byte {
	b := make([]byte, segHeader)
	copy(b, segMagic)
	binary.LittleEndian.PutUint64(b[4:], first)
	binary.LittleEndian.PutUint32(b[12:], crc32.Checksum(b[:12], castagnoli))
	return b
}

func decodeSegHeader(b []byte) (uint64, error) {
	if len(b) < segHeader || string(b[:4]) != segMagic ||
		crc32.Checksum(b[:12], castagnoli) != binary.LittleEndian.Uint32(b[12:]) {
		return 0, errTorn
	}
	return binary.LittleEndian.Uint64(b[4:]), nil
}
