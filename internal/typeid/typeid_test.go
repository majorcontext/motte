package typeid

import (
	"encoding/hex"
	"strings"
	"testing"
	"time"
)

// Catches an encoding that differs from the TypeID specification, whose test vectors these are, and a mint that is
// no UUIDv7.
func TestEncodeMatchesTheSpecificationAndNewMintsAVersion7UUID(t *testing.T) {
	t.Parallel()
	for in, want := range map[string]string{
		"00000000000000000000000000000000": "00000000000000000000000000",
		"0000000000000000000000000000000a": "0000000000000000000000000a",
		"ffffffffffffffffffffffffffffffff": "7zzzzzzzzzzzzzzzzzzzzzzzzz",
		"01890a5dac96774bbcceb302099a8057": "01h455vb4pex5vsknk084sn02q",
	} {
		var u [16]byte
		hex.Decode(u[:], []byte(in))
		if got := Encode(u); got != want {
			t.Errorf("Encode(%s) = %s, want %s", in, got, want)
		}
	}
	u := v7(time.UnixMilli(0x01890a5dac96))
	if u[6]>>4 != 7 || u[8]>>6 != 2 || hex.EncodeToString(u[:6]) != "01890a5dac96" {
		t.Errorf("v7 = %x", u)
	}
	if id := New("repo"); !strings.HasPrefix(id, "repo_") || len(id) != 31 || id[5] > '7' {
		t.Errorf("New = %s", id)
	}
}
