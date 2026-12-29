// Package land rebases a linear range of commits onto the tip of a ref by
// applying its tree changes, with a file-level conflict check. It is pure over
// a read-only object source: it stores nothing and holds no lock.
package land

import (
	"bytes"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"go.majorcontext.com/motte/internal/gitpack"
)

// Invalid is a change that cannot land, whatever the state of the ref. Its text names the reason.
type Invalid string

func (e Invalid) Error() string { return "land: " + string(e) }

// ErrTooLarge is a land that needs more than the limits allow.
var ErrTooLarge = errors.New("land: change is too large")

// Commit is a parsed commit object.
type Commit struct {
	Tree      gitpack.SHA
	Parents   []gitpack.SHA
	Author    string
	Committer string
	extra     []header
	Message   []byte
	size      int
}

type header struct{ key, raw string }

// maxHeaders is the most headers of a commit after its committer.
const maxHeaders = 4096

// identityKeys are the headers that git reads only in their place, before any other header.
var identityKeys = map[string]bool{"tree": true, "parent": true, "author": true, "committer": true}

var signatureKeys = map[string]bool{"gpgsig": true, "gpgsig-sha256": true}

// ParseCommit reads the headers and the message of a commit object.
func ParseCommit(data []byte) (Commit, error) {
	head, msg, found := bytes.Cut(data, []byte("\n\n"))
	if !found {
		head = bytes.TrimSuffix(data, []byte("\n"))
	}
	c := Commit{Message: msg}
	var haveTree, haveAuthor, haveCommitter bool
	text := string(head)
	var runs []string
	runStart, runEnd := -1, -1
	finish := func() {
		if h := c.lastHeader(); h != nil {
			h.raw = strings.Join(append(runs, text[runStart:runEnd]), "\n")
		}
		runs = nil
	}
	for at := 0; at <= len(text); {
		end := strings.IndexByte(text[at:], '\n')
		if end < 0 {
			end = len(text)
		} else {
			end += at
		}
		line := text[at:end]
		lineAt := at
		at = end + 1
		if strings.HasPrefix(line, " ") && c.lastHeader() != nil {
			if lineAt != runEnd+1 {
				runs = append(runs, text[runStart:runEnd])
				runStart = lineAt
			}
			runEnd = end
			continue
		}
		key, value, _ := strings.Cut(line, " ")
		switch {
		case key == "tree" && !haveTree:
			sha, err := gitpack.ParseSHA(value)
			if err != nil {
				return Commit{}, Invalid("commit has a malformed tree")
			}
			c.Tree, haveTree = sha, true
		case key == "parent" && !haveAuthor:
			sha, err := gitpack.ParseSHA(value)
			if err != nil {
				return Commit{}, Invalid("commit has a malformed parent")
			}
			c.Parents = append(c.Parents, sha)
		case key == "author" && !haveAuthor:
			c.Author, haveAuthor = value, true
		case key == "committer" && haveAuthor && !haveCommitter:
			c.Committer, haveCommitter = value, true
		case haveCommitter && !identityKeys[key]:
			if len(c.extra) == maxHeaders {
				return Commit{}, ErrTooLarge
			}
			finish()
			c.extra = append(c.extra, header{key: key, raw: line})
			runStart, runEnd = lineAt, end
		default:
			return Commit{}, Invalid("commit headers are not in the git order")
		}
	}
	if !haveTree || !haveAuthor || !haveCommitter {
		return Commit{}, Invalid("commit lacks a tree, an author or a committer")
	}
	finish()
	return c, nil
}

func (c *Commit) lastHeader() *header {
	if len(c.extra) == 0 {
		return nil
	}
	return &c.extra[len(c.extra)-1]
}

// Rebuild returns the bytes of c on top of parent with tree. The author, the message and every header except a
// signature stay. The committer keeps its name and address, with when as the time in UTC.
func (c Commit) Rebuild(parent, tree gitpack.SHA, when time.Time) ([]byte, error) {
	end := strings.LastIndex(c.Committer, ">")
	if end < 0 {
		return nil, Invalid("commit has a malformed committer")
	}
	var b bytes.Buffer
	fmt.Fprintf(&b, "tree %s\nparent %s\nauthor %s\ncommitter %s %s +0000\n", tree, parent, c.Author, c.Committer[:end+1], strconv.FormatInt(when.Unix(), 10))
	for _, h := range c.extra {
		if !signatureKeys[h.key] {
			b.WriteString(h.raw + "\n")
		}
	}
	b.WriteByte('\n')
	b.Write(c.Message)
	return b.Bytes(), nil
}
