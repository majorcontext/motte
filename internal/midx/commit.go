package midx

import (
	"bytes"
	"strconv"
	"unicode"

	"go.majorcontext.com/motte/internal/gitpack"
)

// MaxTimeDigits bounds the time field that a parse converts, so a crafted field does not cost a copy of its length.
const MaxTimeDigits = 32

func ParseCommit(sha SHA, data []byte) (Commit, bool) {
	tree, parents, rest, ok := gitpack.CommitHead(data)
	c := Commit{SHA: sha, Tree: tree}
	if len(parents) > 0 {
		c.Parents = make([]SHA, len(parents))
	}
	for i, p := range parents {
		c.Parents[i] = p
	}
	if !ok || tree == (SHA{}) {
		return c, false
	}
	c.Time = CommitTime(rest)
	return c, true
}

// CommitTime reads the time of the first committer line of the header lines in head, which end at the first empty line.
// It is 0 without such a line, and when the line has no number after its last '>'.
func CommitTime(head []byte) int64 {
	for len(head) > 0 {
		line, rest, _ := bytes.Cut(head, []byte("\n"))
		head = rest
		if len(line) == 0 {
			return 0
		}
		if !bytes.HasPrefix(line, []byte("committer ")) {
			continue
		}
		var when int64
		if i := bytes.LastIndexByte(line, '>'); i >= 0 {
			f := bytes.TrimLeftFunc(line[i+1:], unicode.IsSpace)
			if j := bytes.IndexFunc(f, unicode.IsSpace); j >= 0 {
				f = f[:j]
			}
			if len(f) <= MaxTimeDigits {
				when, _ = strconv.ParseInt(string(f), 10, 64)
			}
		}
		return when
	}
	return 0
}
