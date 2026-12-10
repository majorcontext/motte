package store

import (
	"bytes"
	"runtime"
	"testing"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/midx"
)

func TestACommitHeaderOfManyLinesParsesWithoutAnAllocationForEachLine(t *testing.T) {
	tree := gitpack.Hash(gitpack.Tree, nil)
	var b bytes.Buffer
	b.WriteString("tree " + tree.String() + "\nauthor a <a> 1 +0000\ncommitter c <c> 5 +0000\nx-extra a\n")
	b.Write(bytes.Repeat([]byte(" y\n"), 2<<20))
	b.WriteString("\nmessage\n")
	data := b.Bytes()
	field := bytes.Repeat([]byte{1}, 6<<20)
	badTree := append(append([]byte("tree "), field...), "\n\nmessage\n"...)
	badParent := append(append([]byte("tree "+tree.String()+"\nparent "), field...), "\n\nmessage\n"...)
	for _, tc := range []struct {
		name  string
		parse func()
	}{
		{"orderMeta", func() {
			if when, got := parseCommit(data); when != 5 || got != tree {
				t.Errorf("parseCommit = %d %s, want 5 %s", when, got, tree)
			}
		}},
		{"commit info", func() {
			if info, err := parseCommitInfo(gitpack.Commit, data); err != nil || info.Tree != tree || info.Time.Unix() != 5 {
				t.Errorf("parseCommitInfo = %+v %v", info, err)
			}
		}},
		{"graph tree", func() {
			if _, ok := midx.ParseCommit(midx.SHA{}, badTree); ok {
				t.Error("midx.ParseCommit accepted a tree field of 6 MiB")
			}
		}},
		{"commit info parent", func() {
			if _, err := parseCommitInfo(gitpack.Commit, badParent); err == nil {
				t.Error("parseCommitInfo accepted a parent field of 6 MiB")
			}
		}},
	} {
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		tc.parse()
		runtime.ReadMemStats(&after)
		if n := after.TotalAlloc - before.TotalAlloc; n > 4<<20 {
			t.Errorf("%s allocated %d bytes for a header of about 6 MiB", tc.name, n)
		}
	}
}
