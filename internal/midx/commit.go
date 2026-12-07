package midx

import (
	"bytes"
	"strconv"
	"unicode"

	"github.com/majorcontext/motte/internal/gitpack"
)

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
			t, err := gitpack.ParseSHA(string(line[5:]))
			if err != nil {
				return c, false
			}
			c.Tree, haveTree = t, true
		case !past && haveTree && bytes.HasPrefix(line, []byte("parent ")):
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
				c.Time, _ = strconv.ParseInt(string(f), 10, 64)
			}
		default:
			past = true
		}
	}
	return c, haveTree && c.Tree != (SHA{})
}
