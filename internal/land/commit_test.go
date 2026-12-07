package land

import (
	"testing"
)

func TestParseCommitRefusesARepeatedOrLateIdentityHeader(t *testing.T) {
	t.Parallel()
	const (
		tree   = "tree 1111111111111111111111111111111111111111\n"
		parent = "parent 3333333333333333333333333333333333333333\n"
		author = "author a <a@b> 1 +0000\n"
		commit = "committer a <a@b> 1 +0000\n"
	)
	for name, tc := range map[string]struct {
		data string
		ok   bool
	}{
		"git order with later headers":    {tree + parent + author + commit + "encoding utf-8\ngpgsig x\n y\n\nm\n", true},
		"tree after committer":            {tree + parent + author + commit + "tree 2222222222222222222222222222222222222222\n\nm\n", false},
		"parent after committer":          {tree + parent + author + commit + "parent 4444444444444444444444444444444444444444\n\nm\n", false},
		"author after committer":          {tree + author + commit + "author b <b@c> 2 +0000\n\nm\n", false},
		"committer after committer":       {tree + author + commit + "committer b <b@c> 2 +0000\n\nm\n", false},
		"tree after committer, no parent": {tree + author + commit + "tree 2222222222222222222222222222222222222222\n\nm\n", false},
	} {
		_, err := ParseCommit([]byte(tc.data))
		if (err == nil) != tc.ok {
			t.Errorf("%s: ParseCommit error = %v, want accepted = %v", name, err, tc.ok)
		}
	}
}
