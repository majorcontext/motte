package api_test

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"testing"

	"github.com/majorcontext/motte/api"
)

func TestBlobFramesRoundTripAndATruncatedStreamIsAnError(t *testing.T) {
	t.Parallel()
	var b bytes.Buffer
	sha := [20]byte{1, 2, 3}
	if err := api.WriteBlobFrame(&b, sha, []byte("body")); err != nil {
		t.Fatal(err)
	}
	if err := api.WriteErrorFrame(&b, api.Error{Code: api.CodeNotFound, Message: "gone"}); err != nil {
		t.Fatal(err)
	}
	if err := api.WriteEndFrame(&b); err != nil {
		t.Fatal(err)
	}
	whole := b.Bytes()
	r := bufio.NewReader(bytes.NewReader(whole))
	if f, err := api.ReadBlobFrame(r); err != nil || f.Tag != api.FrameBlob || f.SHA != sha || string(f.Data) != "body" {
		t.Fatalf("blob frame = %+v, %v", f, err)
	}
	if f, err := api.ReadBlobFrame(r); err != nil || f.Tag != api.FrameError || f.Err.Code != api.CodeNotFound || f.Err.Message != "gone" {
		t.Fatalf("error frame = %+v, %v", f, err)
	}
	if f, err := api.ReadBlobFrame(r); err != nil || f.Tag != api.FrameEnd {
		t.Fatalf("end frame = %+v, %v", f, err)
	}
	if _, err := api.ReadBlobFrame(r); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Errorf("a read after the end frame = %v, want ErrUnexpectedEOF", err)
	}
	for cut := 1; cut < 25+4; cut++ {
		if _, err := api.ReadBlobFrame(bufio.NewReader(bytes.NewReader(whole[:cut]))); !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("a blob frame cut at %d bytes = %v, want ErrUnexpectedEOF", cut, err)
		}
	}
}
