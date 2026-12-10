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
	c := Commit{SHA: sha}
	var haveTree, past, haveCommitter bool
	for len(data) > 0 {
		line, rest, _ := bytes.Cut(data, []byte("\n"))
		data = rest
		switch {
		case len(line) == 0:
			return c, haveTree && c.Tree != (SHA{})
		case !past && !haveTree && bytes.HasPrefix(line, []byte("tree ")):
			if len(line) != 45 {
				return c, false
			}
			t, err := gitpack.ParseSHA(string(line[5:]))
			if err != nil {
				return c, false
			}
			c.Tree, haveTree = t, true
		case !past && haveTree && bytes.HasPrefix(line, []byte("parent ")):
			if len(line) != 47 {
				return c, false
			}
			p, err := gitpack.ParseSHA(string(line[7:]))
			if err != nil {
				return c, false
			}
			c.Parents = append(c.Parents, p)
		case !haveCommitter && bytes.HasPrefix(line, []byte("committer ")):
			haveCommitter, past = true, true
			if i := bytes.LastIndexByte(line, '>'); i >= 0 {
				f := bytes.TrimLeftFunc(line[i+1:], unicode.IsSpace)
				if j := bytes.IndexFunc(f, unicode.IsSpace); j >= 0 {
					f = f[:j]
				}
				if len(f) <= MaxTimeDigits {
					c.Time, _ = strconv.ParseInt(string(f), 10, 64)
				}
			}
		default:
			past = true
		}
	}
	return c, haveTree && c.Tree != (SHA{})
}
