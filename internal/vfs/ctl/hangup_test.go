//go:build linux

package ctl

import (
	"bufio"
	"context"
	"encoding/base64"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"

	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/vfs/store"
)

// stalledStore holds a blob upload until its context ends, as a store that does not answer does.
type stalledStore struct {
	store.Store
	started chan struct{}
	ended   chan error
}

func (s *stalledStore) PutBlob(ctx context.Context, _ gitpack.SHA, _ int64, _ io.Reader) error {
	close(s.started)
	<-ctx.Done()
	s.ended <- ctx.Err()
	return ctx.Err()
}

// A caller that closes its connection during blobclose must end the store transfer and leave no spool file.
func TestBlobcloseEndsAndRemovesItsSpoolWhenTheCallerHangsUp(t *testing.T) {
	t.Parallel()
	st, dir := &stalledStore{started: make(chan struct{}), ended: make(chan error, 1)}, t.TempDir()
	l, err := net.Listen("unix", filepath.Join(dir, "s"))
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { _ = (&Server{Store: st, Cache: store.NewCache(st, dir)}).Serve(t.Context(), l); close(done) }()
	c, err := net.Dial("unix", l.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	rd, chunk := bufio.NewReader(c), base64.StdEncoding.EncodeToString(make([]byte, 8<<20))
	appendOf := func(data string) string { return `{"op":"blobappend","handle":"b1","data":"` + data + `"}` }
	open := fmt.Sprintf(`{"op":"blobopen","size":%d}`, 2*(8<<20)+1)
	for _, line := range []string{open, appendOf(chunk), appendOf(chunk), appendOf("AA==")} {
		fmt.Fprintln(c, line)
		_, _ = rd.ReadString('\n')
	}
	fmt.Fprintln(c, `{"op":"blobclose","handle":"b1"}`)
	<-st.started
	_ = c.Close()
	if err := <-st.ended; err == nil {
		t.Fatal("the store transfer ended without an error")
	}
	_ = l.Close()
	<-done
	if left, _ := os.ReadDir(filepath.Join(dir, "spool")); len(left) > 0 {
		t.Fatalf("spool files left: %v", left)
	}
}
