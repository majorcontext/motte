package servertest

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"sort"
	"strings"
	"testing"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/testserver"
)

// Objects builds git objects in memory for a test.
type Objects []gitpack.Object

func (o *Objects) Add(t gitpack.Type, data []byte) string {
	*o = append(*o, gitpack.Object{Type: t, Data: data})
	return gitpack.Hash(t, data).String()
}

// Tree stores the blobs and the nested trees of files, a map of path to content, and returns the root tree.
func (o *Objects) Tree(files map[string]string) string {
	type entry struct{ name, mode, sha string }
	dirs := map[string]map[string]string{}
	var entries []entry
	for p, c := range files {
		if dir, rest, nested := strings.Cut(p, "/"); nested {
			if dirs[dir] == nil {
				dirs[dir] = map[string]string{}
			}
			dirs[dir][rest] = c
			continue
		}
		entries = append(entries, entry{p, "100644", o.Add(gitpack.Blob, []byte(c))})
	}
	for d, sub := range dirs {
		entries = append(entries, entry{d, "40000", o.Tree(sub)})
	}
	key := func(e entry) string {
		if e.mode == "40000" {
			return e.name + "/"
		}
		return e.name
	}
	sort.Slice(entries, func(i, j int) bool { return key(entries[i]) < key(entries[j]) })
	var data []byte
	for _, e := range entries {
		raw, _ := hex.DecodeString(e.sha)
		data = append(data, e.mode+" "+e.name+"\x00"...)
		data = append(data, raw...)
	}
	return o.Add(gitpack.Tree, data)
}

// Commit stores a commit of files on parents. extra is raw header lines after the committer, each ending in a newline.
func (o *Objects) Commit(files map[string]string, extra, msg string, parents ...string) string {
	var b strings.Builder
	b.WriteString("tree " + o.Tree(files) + "\n")
	for _, p := range parents {
		b.WriteString("parent " + p + "\n")
	}
	b.WriteString("author Ada <ada@example.com> 1600000000 +0100\ncommitter Grace <grace@example.com> 1600000001 +0200\n" + extra + "\n" + msg + "\n")
	return o.Add(gitpack.Commit, []byte(b.String()))
}

// Upload imports the objects as one pack and empties o.
func (o *Objects) Upload(t testing.TB, s *testserver.Server, repo string) {
	t.Helper()
	pack, idx, _ := gitpack.Build(*o)
	sum := sha256.Sum256(pack)
	if err := s.Client(s.ImportGrant(t, repo)).ImportPack(context.Background(), hex.EncodeToString(sum[:]), idx, pack); err != nil {
		t.Fatal(err)
	}
	*o = nil
}

// WaitForPosition waits until the server knows the position of the commit sha on a numbered ref. The server must run
// its background loop.
func WaitForPosition(t testing.TB, s *testserver.Server, repo, ref, sha string) api.CommitPosition {
	t.Helper()
	reader := s.Client(s.ReadGrant(t, repo))
	for {
		got, err := reader.CommitPosition(context.Background(), repo, ref, sha)
		if !errors.Is(err, client.ErrPositionsPending) {
			if err != nil {
				t.Fatal(err)
			}
			return got
		}
		<-s.PositionPasses
	}
}
