package upperstore

import (
	"reflect"
	"testing"
)

func TestRecordCodecRoundTripsEveryTypeAndRejectsDamage(t *testing.T) {
	t.Parallel()
	for _, p := range []payload{
		createP{Dir: 1, Name: "é\xff", Unode: 7, Kind: KindSymlink, Mode: 0o644, Origin: "a/b", Target: "../t"},
		removeP{Dir: 1, Name: "n", Whiteout: true},
		renameP{OldDir: 1, OldName: "a", NewDir: 2, NewName: "b", Replaced: 9},
		setattrP{Unode: 3, Fields: attrMode | attrSize | attrTimes, Mode: 0o755, Size: 1 << 40, Atime: -5, Mtime: 6},
		writeP{Unode: 3, Off: 4, NewSize: 7, Data: []byte("abc")},
		copyupP{Unode: 3, File: "0000000000000003.2a", Size: 11, CRC: 0xdeadbeef},
		xattrP{Unode: 3, Name: "user.k", Value: []byte{0, 1}},
		opaqueP{Dir: 4},
		epochP{Boot: "boot-1"},
	} {
		for _, more := range []bool{false, true} {
			b := encodeRecord(42, more, p)
			r, n, err := decodeRecord(b)
			if err != nil || n != len(b) || r.Seq != 42 || r.More != more || r.Type != p.typ() {
				t.Fatalf("%T: %+v %d %v", p, r, n, err)
			}
			got, err := decodePayload(r.Type, r.Payload)
			if err != nil || !reflect.DeepEqual(got, p) {
				t.Fatalf("%T: got %#v, %v", p, got, err)
			}
			for i := range b {
				if _, _, err := decodeRecord(b[:i]); err == nil {
					t.Fatalf("%T: a record cut at %d decoded", p, i)
				}
				c := append([]byte(nil), b...)
				c[i] ^= 0x40
				if _, _, err := decodeRecord(c); err == nil {
					t.Fatalf("%T: a flipped byte %d decoded", p, i)
				}
			}
		}
	}
}

func TestSegmentHeaderCarriesTheFirstSeqAndRejectsDamage(t *testing.T) {
	t.Parallel()
	b := encodeSegHeader(77)
	if first, err := decodeSegHeader(b); err != nil || first != 77 || len(b) != segHeader {
		t.Fatalf("first %d, len %d, %v", first, len(b), err)
	}
	for i := range b {
		c := append([]byte(nil), b...)
		c[i] ^= 1
		if _, err := decodeSegHeader(c); err == nil {
			t.Errorf("a flipped byte %d decoded", i)
		}
		if _, err := decodeSegHeader(b[:i]); err == nil {
			t.Errorf("a header cut at %d decoded", i)
		}
	}
}
