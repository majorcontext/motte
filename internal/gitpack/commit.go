package gitpack

import "bytes"

const (
	treeLine   = len("tree ") + 40
	parentLine = len("parent ") + 40
)

// CommitHead reads the tree and the parents of a commit object as git does: the tree is the first line, and the parents
// are the parent lines directly after it. A tree line or a parent line at any other place is no part of the history.
// rest is what follows them. ok is false when the first line is no tree line, or when one of these lines holds no name.
func CommitHead(data []byte) (tree SHA, parents []SHA, rest []byte, ok bool) {
	line, rest, _ := bytes.Cut(data, []byte("\n"))
	if len(line) != treeLine || !bytes.HasPrefix(line, []byte("tree ")) {
		return SHA{}, nil, nil, false
	}
	tree, err := ParseSHA(string(line[len("tree "):]))
	if err != nil {
		return SHA{}, nil, nil, false
	}
	n := 0
	for left := rest; bytes.HasPrefix(left, []byte("parent ")) && len(left) > parentLine; n++ {
		left = left[parentLine+1:]
	}
	if n > 0 {
		parents = make([]SHA, 0, n)
	}
	for bytes.HasPrefix(rest, []byte("parent ")) {
		line, rest, _ = bytes.Cut(rest, []byte("\n"))
		if len(line) != parentLine {
			return SHA{}, nil, nil, false
		}
		p, err := ParseSHA(string(line[len("parent "):]))
		if err != nil {
			return SHA{}, nil, nil, false
		}
		parents = append(parents, p)
	}
	return tree, parents, rest, true
}

// CommitInOrder reports whether git reads data as a commit and every tree line and parent line of its header is one that
// CommitHead reads. Git refuses a commit that ends with one of these lines.
func CommitInOrder(data []byte) bool {
	_, _, rest, ok := CommitHead(data)
	if !ok || len(rest) == 0 {
		return false
	}
	for len(rest) > 0 {
		var line []byte
		line, rest, _ = bytes.Cut(rest, []byte("\n"))
		if len(line) == 0 {
			return true
		}
		if bytes.HasPrefix(line, []byte("tree ")) || bytes.HasPrefix(line, []byte("parent ")) {
			return false
		}
	}
	return true
}
