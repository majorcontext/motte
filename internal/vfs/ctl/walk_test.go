//go:build linux

package ctl_test

import (
	"bufio"
	"context"
	"encoding/base64"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/vfs/ctl"
	"github.com/majorcontext/motte/internal/vfs/store"
)

func chain(t *testing.T, d *daemon, n int) []gitpack.SHA {
	t.Helper()
	tree := gitpack.Hash(gitpack.Tree, nil)
	var shas []gitpack.SHA
	var objs []gitpack.Object
	for i := range n {
		body := fmt.Sprintf("tree %s\n", tree)
		if i > 0 {
			body += fmt.Sprintf("parent %s\n", shas[i-1])
		}
		body += fmt.Sprintf("author a <a@x> %d +0000\ncommitter a <a@x> %d +0000\n\nc%d\n", 1700000000+i, 1700000000+i, i)
		o := gitpack.Object{Type: gitpack.Commit, Data: []byte(body)}
		objs = append(objs, o)
		shas = append(shas, gitpack.Hash(o.Type, o.Data))
	}
	if err := d.st.PutObjects(d.t.Context(), append(objs, gitpack.Object{Type: gitpack.Tree})); err != nil {
		t.Fatal(err)
	}
	return shas
}

func TestWalkAnswersACommitChainInOneReplyAndKeepsItForGet(t *testing.T) {
	t.Parallel()
	d := startDaemon(t, 0)
	shas := chain(t, d, 5)
	tip := shas[4]
	ans := d.send(fmt.Sprintf(`{"op":"walk","sha":%q,"limit":3}`, tip))
	objs, _ := ans["objects"].([]any)
	if len(objs) != 3 {
		t.Fatalf("walk answered %v, want 3 commits", ans)
	}
	for i, want := range []gitpack.SHA{shas[4], shas[3], shas[2]} {
		o := objs[i].(map[string]any)
		raw, err := base64.StdEncoding.DecodeString(o["data"].(string))
		if err != nil || o["type"] != "commit" || gitpack.Hash(gitpack.Commit, raw) != want {
			t.Fatalf("commit %d = %v, want %s", i, o, want)
		}
	}
	if all := d.send(fmt.Sprintf(`{"op":"walk","sha":%q}`, tip)); len(all["objects"].([]any)) != 5 {
		t.Fatalf("walk with no limit answered %v, want the 5 commits of the chain", all)
	}
	for _, c := range []string{
		`{"op":"walk","sha":"1111111111111111111111111111111111111111"}`,
		`{"op":"walk","sha":"xyz"}`,
		fmt.Sprintf(`{"op":"walk","sha":%q,"limit":-1}`, tip),
		fmt.Sprintf(`{"op":"walk","sha":%q,"limit":2001}`, tip),
	} {
		if got := d.send(c); got["err"] == nil {
			t.Errorf("%s answered %v, want an error", c, got)
		}
	}
	before := d.reads()
	if got := d.send(fmt.Sprintf(`{"op":"get","sha":%q}`, shas[3])); got["type"] != "commit" {
		t.Fatalf("get after walk = %v", got)
	}
	if after := d.reads(); after != before {
		t.Errorf("a get of a commit that the walk returned read the store %v more times", after-before)
	}
}

func (d *daemon) reads() float64 {
	calls, _ := d.send(`{"op":"stats"}`)["calls"].(map[string]any)
	got, _ := calls["store_object_get"].(map[string]any)
	n, _ := got["count"].(float64)
	return n
}

type noWalkStore struct{ store.Store }

func (noWalkStore) CommitWalk(context.Context, gitpack.SHA, int) ([]gitpack.Object, error) {
	return nil, store.ErrNoCommitWalk
}

func TestWalkOfAStoreWithoutTheRouteAnswersUnknownOp(t *testing.T) {
	t.Parallel()
	dir, err := os.MkdirTemp("", "walk")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	sock := filepath.Join(dir, "s")
	l, err := ctl.Listen(sock, os.Getuid(), os.Getgid())
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = (&ctl.Server{Store: noWalkStore{}}).Serve(t.Context(), l) }()
	c, err := net.Dial("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	if _, err := fmt.Fprintf(c, `{"op":"walk","sha":%q}`+"\n", strings.Repeat("a", 40)); err != nil {
		t.Fatal(err)
	}
	line, err := bufio.NewReader(c).ReadString('\n')
	if err != nil || !strings.Contains(line, `"code":"unknown_op"`) {
		t.Fatalf("walk on a store without the route answered %q, %v, want unknown_op, which the shim reads as a daemon without the op", line, err)
	}
}
