package upperstore

import (
	"bytes"
	"reflect"
	"testing"
)

// A record with a time carries it ahead of the payload and reads back whole, and a create that an earlier
// store wrote, with no file ID, still decodes.
func TestTimedRecordsAndCreatesWithoutAFileIDDecode(t *testing.T) {
	t.Parallel()
	w := writeP{Unode: 3, Off: 7, NewSize: 9, Data: []byte("xy")}
	r, n, err := decodeRecord(encodeTimed(5, true, w, 1700000000123456789))
	if err != nil || r.Time != 1700000000123456789 || !r.More {
		t.Fatalf("record %+v, %d, %v", r, n, err)
	}
	if got, err := decodePayload(r.Type, r.Payload); err != nil || !reflect.DeepEqual(got, w) {
		t.Fatalf("payload %+v, %v, want %+v", got, err, w)
	}
	if r, _, err := decodeRecord(encodeRecord(6, false, w)); err != nil || r.Time != 0 {
		t.Fatalf("an untimed record has time %d, %v", r.Time, err)
	}
	e := &enc{}
	createP{Dir: 1, Name: "n", Unode: 2, Kind: KindFile, Mode: 0o644, FileID: 9}.put(e)
	old := bytes.Clone(e.b[:len(e.b)-8])
	var c createP
	d := &dec{b: old}
	c.get(d)
	if d.bad || c.FileID != 0 || c.Name != "n" || c.Unode != 2 {
		t.Fatalf("an old create decodes as %+v, bad %v", c, d.bad)
	}
}
