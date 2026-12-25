//go:build linux

package ctl_test

import (
	"bytes"
	"encoding/base64"
	"fmt"
	"io"
	"testing"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/ctl"
)

// A blob over 16 MiB must go in by blobappend chunks and come out by readblob chunks, byte for byte, and reach the
// store, which no get, put or getbatch can carry.
func TestALargeBlobGoesThroughTheUploadAndReadOps(t *testing.T) {
	t.Parallel()
	d := startDaemon(t, 0)
	big := bytes.Repeat([]byte("large "), gitpack.MaxObjectBytes/6+1)
	sha := gitpack.Hash(gitpack.Blob, big).String()
	d.send(fmt.Sprintf(`{"op":"blobopen","size":%d}`, len(big)))
	for off := 0; off < len(big); off += 8 << 20 {
		end := min(off+8<<20, len(big))
		if a := d.send(fmt.Sprintf(`{"op":"blobappend","handle":"b1","data":%q}`, base64.StdEncoding.EncodeToString(big[off:end]))); len(a) != 0 {
			t.Fatalf("append at %d: %v", off, a)
		}
	}
	if a := d.send(`{"op":"blobclose","handle":"b1"}`); a["sha"] != sha {
		t.Fatalf("close: %v, want %s", a, sha)
	}
	calls := d.st.Calls()
	if a := d.send(fmt.Sprintf(`{"op":"get","sha":%q}`, sha)); a["code"] != string(ctl.CodeObjectTooLarge) || d.st.Calls() != calls {
		t.Errorf("get of the uploaded blob answered code %v after %d store requests, want %s after none", a["code"], d.st.Calls()-calls, ctl.CodeObjectTooLarge)
	}
	var got []byte
	for len(got) < len(big) {
		a := d.send(fmt.Sprintf(`{"op":"readblob","sha":%q,"offset":%d,"length":%d}`, sha, len(got), 8<<20))
		chunk, _ := base64.StdEncoding.DecodeString(a["data"].(string))
		got = append(got, chunk...)
	}
	if !bytes.Equal(got, big) {
		t.Errorf("readblob returned %d bytes that differ from the blob of %d", len(got), len(big))
	}
	if _, rc, err := d.st.OpenBlob(t.Context(), gitpack.Hash(gitpack.Blob, big)); err != nil {
		t.Errorf("the store lacks the blob: %v", err)
	} else if stored, _ := io.ReadAll(rc); !bytes.Equal(stored, big) {
		t.Error("the store holds other bytes")
	}
}
