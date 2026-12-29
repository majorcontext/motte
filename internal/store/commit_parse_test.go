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

func TestACommitTimeOutsideOfTheYearsOfRFC3339Is1970(t *testing.T) {
	t.Parallel()
	head := "tree " + gitpack.Hash(gitpack.Tree, nil).String() + "\nauthor a <a> 1 +0000\ncommitter a <a> "
	for when, want := range map[string]int64{"253402300799": 253402300799, "253402300800": 0, "18446744073709551615": 0, "-5": -5, "5x": 0} {
		info, err := parseCommitInfo(gitpack.Commit, []byte(head+when+" +0000\n\nm\n"))
		if err != nil || info.Time.Unix() != want {
			t.Errorf("the time of a commit at %s = %v %v, want %d", when, info.Time.Unix(), err, want)
		}
	}
}
