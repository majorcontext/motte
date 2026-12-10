package history

import (
	"bytes"
	"errors"
	"sort"

	"go.majorcontext.com/motte/internal/gitpack"
)

type SHA = gitpack.SHA

var (
	ErrMissing = errors.New("history: object missing")
	ErrInvalid = errors.New("history: invalid object")
)

const dirMode = 0o40000

type Entry struct {
	Name []byte
	Mode uint32
	SHA  SHA
}

func (e Entry) IsDir() bool { return e.Mode == dirMode }

type Commit struct {
	Tree    SHA
	Parents []SHA
	Time    int64
}

func ParseCommit(data []byte) (Commit, error) {
	if !bytes.HasPrefix(data, []byte("tree ")) || len(data) < 45 {
		return Commit{}, ErrInvalid
	}
	tree, err := gitpack.ParseSHA(string(data[5:45]))
	if err != nil {
		return Commit{}, ErrInvalid
	}
	c := Commit{Tree: tree}
	head, _, _ := bytes.Cut(data, []byte("\n\n"))
	_, rest, more := bytes.Cut(head, []byte("\n"))
	for more {
		var line []byte
		line, rest, more = bytes.Cut(rest, []byte("\n"))
		p, ok := bytes.CutPrefix(line, []byte("parent "))
		if !ok {
			break
		}
		sha, err := gitpack.ParseSHA(string(p))
		if err != nil {
			return Commit{}, ErrInvalid
		}
		c.Parents = append(c.Parents, sha)
	}
	return c, nil
}

func ParseTree(data []byte) ([]Entry, error) {
	var out []Entry
	for len(data) > 0 {
		sp, nul := bytes.IndexByte(data, ' '), bytes.IndexByte(data, 0)
		if sp <= 0 || nul < sp+1 || len(data) < nul+21 {
			return nil, ErrInvalid
		}
		var mode uint32
		for _, c := range data[:sp] {
			if c < '0' || c > '7' || mode > 0o7777777 {
				return nil, ErrInvalid
			}
			mode = mode<<3 | uint32(c-'0')
		}
		e := Entry{Name: data[sp+1 : nul], Mode: mode}
		copy(e.SHA[:], data[nul+1:nul+21])
		out = append(out, e)
		data = data[nul+21:]
	}
	if !sort.SliceIsSorted(out, func(i, j int) bool { return cmpEntry(out[i], out[j]) < 0 }) {
		sort.SliceStable(out, func(i, j int) bool { return cmpEntry(out[i], out[j]) < 0 })
	}
	return out, nil
}

func cmpEntry(a, b Entry) int {
	n := min(len(a.Name), len(b.Name))
	if c := bytes.Compare(a.Name[:n], b.Name[:n]); c != 0 {
		return c
	}
	return next(a, n) - next(b, n)
}

func next(e Entry, n int) int {
	switch {
	case len(e.Name) > n:
		return int(e.Name[n])
	case e.IsDir():
		return '/'
	}
	return -1
}
