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
	"strings"
	"testing"
	"time"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/store"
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

type homeStore struct {
	store.Store
	store.RefStore
	budgets chan time.Duration
	ended   chan struct{}
}

func (s *homeStore) Ref(context.Context, string) (api.Ref, error) {
	return api.Ref{}, &client.Error{Status: 404, Code: api.CodeNotFound, Details: map[string]any{"home": "east"}}
}

func (s *homeStore) SwapRef(ctx context.Context, _ string, expect int64, _ string) (api.Ref, error) {
	end, _ := ctx.Deadline()
	s.budgets <- time.Until(end)
	if expect == 1 {
		<-ctx.Done()
		close(s.ended)
	}
	return api.Ref{}, ctx.Err()
}

// A swap that asks to wait must outlast the wait of the server for the home, and end when its caller hangs up; any other
// swap keeps the short budget. An absent ref must name the home, because the shim asks for the wait only then.
func TestASwapThatWaitsForTheHomeHasItsOwnBudgetAndEndsWithItsCaller(t *testing.T) {
	t.Parallel()
	st := &homeStore{budgets: make(chan time.Duration, 1), ended: make(chan struct{})}
	l, err := net.Listen("unix", filepath.Join(t.TempDir(), "s"))
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = (&Server{Store: st}).Serve(t.Context(), l) }()
	c, err := net.Dial("unix", l.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	rd := bufio.NewReader(c)
	ask := func(line string) string {
		fmt.Fprintln(c, line)
		answer, _ := rd.ReadString('\n')
		return answer
	}
	if got := ask(`{"op":"refs","name":"topic"}`); !strings.Contains(got, `"home":"east"`) {
		t.Errorf("an absent ref = %s, want the home", got)
	}
	swap := `{"op":"swapref","name":"topic","commit":"` + strings.Repeat("a", 40) + `"`
	ask(swap + `}`)
	if got := <-st.budgets; got > store.OpHeadsBudget {
		t.Errorf("a swap has %v", got)
	}
	fmt.Fprintln(c, swap+`,"expect":1,"wait":true}`)
	if got := <-st.budgets; got < 25*time.Second {
		t.Errorf("a swap that waits has %v, and the server answers after 20 s and its calls", got)
	}
	_ = c.Close()
	<-st.ended
}
