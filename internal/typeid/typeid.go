// Package typeid mints TypeIDs: a prefix, an underscore and the 26 characters of a UUIDv7 in lowercase Crockford
// base32, as the TypeID specification defines them.
package typeid

import (
	"crypto/rand"
	"encoding/binary"
	"time"
)

const alphabet = "0123456789abcdefghjkmnpqrstvwxyz"

// New returns prefix, an underscore and the encoding of a new UUIDv7.
func New(prefix string) string {
	return prefix + "_" + Encode(v7(time.Now()))
}

// v7 is a UUIDv7: 48 bits of Unix milliseconds, the version, 74 random bits and the variant.
func v7(now time.Time) [16]byte {
	var u [16]byte
	_, _ = rand.Read(u[6:])
	var ms [8]byte
	binary.BigEndian.PutUint64(ms[:], uint64(now.UnixMilli()))
	copy(u[:6], ms[2:])
	u[6] = u[6]&0x0f | 0x70
	u[8] = u[8]&0x3f | 0x80
	return u
}

// Encode is the 26-character form of u: its 128 bits behind two zero bits, 5 bits a character, most significant
// first.
func Encode(u [16]byte) string {
	hi, lo := binary.BigEndian.Uint64(u[:8]), binary.BigEndian.Uint64(u[8:])
	var out [26]byte
	for i := range out {
		shift := uint(125 - 5*i)
		var v uint64
		switch {
		case shift >= 64:
			v = hi >> (shift - 64)
		case shift > 59:
			v = hi<<(64-shift) | lo>>shift
		default:
			v = lo >> shift
		}
		out[i] = alphabet[v&31]
	}
	return string(out[:])
}
