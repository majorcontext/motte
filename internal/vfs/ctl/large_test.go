//go:build linux

package ctl_test

import (
	"bytes"
	"encoding/base64"
	"fmt"
	"io"
	"reflect"
	"testing"

	"go.majorcontext.com/motte/api"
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
	refusesABlobThatOnlyTheNodeHolds(t, d)
}

// refusesABlobThatOnlyTheNodeHolds runs in the test of another daemon, because each daemon costs a server.
func refusesABlobThatOnlyTheNodeHolds(t *testing.T, d *daemon) {
	t.Helper()
	blob := gitpack.Object{Type: gitpack.Blob, Data: []byte("elsewhere")}
	sha := gitpack.Hash(blob.Type, blob.Data)
	ops := []string{
		fmt.Sprintf(`{"op":"get","sha":%q}`, sha),
		fmt.Sprintf(`{"op":"getbatch","shas":[%q]}`, sha),
		fmt.Sprintf(`{"op":"readblob","sha":%q,"offset":0,"length":9}`, sha),
	}
	var absent []map[string]any
	for _, op := range ops {
		absent = append(absent, d.send(op))
	}
	if err := d.vfs.Cache().KeepVerified([]gitpack.SHA{sha}, [][]byte{blob.Data}); err != nil {
		t.Fatal(err)
	}
	for i, op := range ops {
		if a := d.send(op); a["code"] != string(api.CodeNotFound) || !reflect.DeepEqual(a, absent[i]) {
			t.Errorf("%s = %v, want the answer for a blob that the node lacks: %v", op, a, absent[i])
		}
	}
	if err := d.st.PutObjects(t.Context(), []gitpack.Object{blob}); err != nil {
		t.Fatal(err)
	}
	calls := d.st.Calls()
	for _, op := range ops {
		if a := d.send(op); a["err"] != nil || a["code"] != nil {
			t.Errorf("%s = %v once the repository has the blob", op, a)
		}
	}
	if n := d.st.Calls() - calls; n != 1 {
		t.Errorf("the reads of a held blob made %d store requests, want one question", n)
	}
}
