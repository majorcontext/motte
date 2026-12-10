//go:build linux

package ctl_test

import (
	"encoding/base64"
	"fmt"
	"testing"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/store"
)

func nested(t *testing.T, d *daemon, dirs int) (gitpack.SHA, []gitpack.SHA) {
	t.Helper()
	blob := gitpack.Object{Type: gitpack.Blob, Data: []byte("b")}
	objs := []gitpack.Object{blob}
	var kids []store.Entry
	var subs []gitpack.SHA
	for i := range dirs {
		leaf := gitpack.Object{Type: gitpack.Tree, Data: store.EncodeTree([]store.Entry{{Name: "f", Mode: 0o100644, SHA: gitpack.Hash(blob.Type, blob.Data)}})}
		mid := gitpack.Object{Type: gitpack.Tree, Data: store.EncodeTree([]store.Entry{{Name: fmt.Sprintf("l%d", i), Mode: 0o40000, SHA: gitpack.Hash(leaf.Type, leaf.Data)}})}
		objs = append(objs, leaf, mid)
		sha := gitpack.Hash(mid.Type, mid.Data)
		subs = append(subs, sha)
		kids = append(kids, store.Entry{Name: fmt.Sprintf("d%d", i), Mode: 0o40000, SHA: sha})
	}
	root := gitpack.Object{Type: gitpack.Tree, Data: store.EncodeTree(kids)}
	if err := d.st.PutObjects(t.Context(), append(objs, root)); err != nil {
		t.Fatal(err)
	}
	return gitpack.Hash(root.Type, root.Data), subs
}

func TestTreesAnswersTheTreesBelowARootKeepsThemForGetAndStopsAtTheBound(t *testing.T) {
	t.Parallel()
	d := startDaemon(t, 0)
	root, subs := nested(t, d, 3)
	ans := d.send(fmt.Sprintf(`{"op":"trees","sha":%q,"max_size":65536}`, root))
	objs, _ := ans["objects"].([]any)
	if len(objs) != 1+3+1 {
		t.Fatalf("trees answered %v, want the root, 3 trees below it and their one leaf", ans)
	}
	first := objs[0].(map[string]any)
	raw, err := base64.StdEncoding.DecodeString(first["data"].(string))
	if err != nil || first["type"] != "tree" || gitpack.Hash(gitpack.Tree, raw) != root {
		t.Fatalf("first tree = %v, want the root %s", first, root)
	}
	before := d.reads()
	for _, s := range subs {
		if got := d.send(fmt.Sprintf(`{"op":"get","sha":%q}`, s)); got["type"] != "tree" {
			t.Fatalf("get after trees = %v", got)
		}
	}
	if after := d.reads(); after != before {
		t.Errorf("get of trees that trees returned read the store %v more times", after-before)
	}
	ans = d.send(fmt.Sprintf(`{"op":"trees","sha":%q,"max_size":1}`, root))
	if objs, _ := ans["objects"].([]any); len(objs) != 1 {
		t.Fatalf("trees with a bound of 1 byte answered %v, want only the root", ans)
	}
	for range 8 {
		if got := d.send(fmt.Sprintf(`{"op":"trees","sha":%q,"max_size":65536}`, root)); got["objects"] == nil {
			t.Fatalf("a trees request after earlier replies answered %v, want the budget back", got)
		}
	}
	for _, c := range []string{`{"op":"trees","sha":"xyz"}`, `{"op":"trees","sha":"1111111111111111111111111111111111111111"}`} {
		if got := d.send(c); got["err"] == nil {
			t.Errorf("%s answered %v, want an error", c, got)
		}
	}
}
