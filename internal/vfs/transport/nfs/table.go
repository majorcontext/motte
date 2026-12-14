package nfs

import (
	"bufio"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
)

// table maps the stable file ID of a node to its current merged path. It is replayed from an append-only log, so a
// handle that the kernel holds stays valid across a restart of the daemon. The paths form a trie, so a rename or a
// removal costs the size of the subtree that it moves or drops, and a replay costs the length of the log.
type table struct {
	mu   sync.Mutex
	root *node
	byID map[uint64]*node
	log  *os.File
}

type node struct {
	name   string
	parent *node
	kids   map[string]*node
	id     uint64
	has    bool
}

func (n *node) path() string {
	var parts []string
	for ; n.parent != nil; n = n.parent {
		parts = append(parts, n.name)
	}
	for i, j := 0, len(parts)-1; i < j; i, j = i+1, j-1 {
		parts[i], parts[j] = parts[j], parts[i]
	}
	return strings.Join(parts, "/")
}

func openTable(path string) (*table, error) {
	t := &table{root: &node{}, byID: map[uint64]*node{}}
	if f, err := os.Open(path); err == nil {
		sc := bufio.NewScanner(f)
		sc.Buffer(make([]byte, 1<<20), 1<<20)
		for sc.Scan() {
			t.apply(sc.Text())
		}
		err := sc.Err()
		_ = f.Close()
		if err != nil {
			return nil, err
		}
	}
	var sb strings.Builder
	for id, n := range t.byID {
		fmt.Fprintf(&sb, "S %d %s\n", id, strconv.Quote(n.path()))
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, []byte(sb.String()), 0o600); err != nil {
		return nil, err
	}
	if err := os.Rename(tmp, path); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return nil, err
	}
	t.log = f
	return t, nil
}

func (t *table) apply(line string) {
	op, rest, _ := strings.Cut(line, " ")
	var args []string
	for rest != "" {
		q, err := strconv.QuotedPrefix(rest)
		if err != nil {
			if op == "S" && len(args) == 0 {
				num, r, _ := strings.Cut(rest, " ")
				args, rest = append(args, num), r
				continue
			}
			return
		}
		v, err := strconv.Unquote(q)
		if err != nil {
			return
		}
		args, rest = append(args, v), strings.TrimPrefix(rest[len(q):], " ")
	}
	switch {
	case op == "S" && len(args) == 2:
		id, _ := strconv.ParseUint(args[0], 10, 64)
		t.setLocked(id, args[1])
	case op == "M" && len(args) == 2:
		t.moveLocked(args[0], args[1])
	case op == "D" && len(args) == 1:
		t.delLocked(args[0])
	}
}

func (t *table) find(p string) *node {
	n := t.root
	if p == "" {
		return n
	}
	for _, c := range strings.Split(p, "/") {
		if n = n.kids[c]; n == nil {
			return nil
		}
	}
	return n
}

func (t *table) dig(p string) *node {
	n := t.root
	if p == "" {
		return n
	}
	for _, c := range strings.Split(p, "/") {
		k := n.kids[c]
		if k == nil {
			k = &node{name: c, parent: n}
			if n.kids == nil {
				n.kids = map[string]*node{}
			}
			n.kids[c] = k
		}
		n = k
	}
	return n
}

func prune(n *node) {
	for n.parent != nil && !n.has && len(n.kids) == 0 {
		delete(n.parent.kids, n.name)
		n = n.parent
	}
}

func (t *table) setLocked(id uint64, p string) bool {
	if old := t.byID[id]; old != nil {
		if old.path() == p {
			return false
		}
		old.has = false
		delete(t.byID, id)
		prune(old)
	}
	n := t.dig(p)
	if n.has {
		delete(t.byID, n.id)
	}
	n.id, n.has = id, true
	t.byID[id] = n
	return true
}

func (t *table) drop(n *node) {
	var walk func(*node)
	walk = func(n *node) {
		if n.has {
			delete(t.byID, n.id)
			n.has = false
		}
		for _, k := range n.kids {
			walk(k)
		}
	}
	walk(n)
	if n.parent != nil {
		delete(n.parent.kids, n.name)
		prune(n.parent)
	}
	n.kids = nil
}

func (t *table) delLocked(p string) {
	if n := t.find(p); n != nil && n != t.root {
		t.drop(n)
	} else if n == t.root {
		for _, k := range n.kids {
			t.drop(k)
		}
	}
}

func (t *table) moveLocked(from, to string) {
	if from == to {
		return
	}
	src := t.find(from)
	if src == nil || src == t.root {
		t.delLocked(to)
		return
	}
	t.delLocked(to)
	delete(src.parent.kids, src.name)
	prune(src.parent)
	dst := t.dig(to)
	if dst.parent == nil {
		return
	}
	dst.parent.kids[dst.name] = src
	src.parent, src.name = dst.parent, dst.name
}

func (t *table) write(format string, a ...any) {
	if t.log != nil {
		_, _ = fmt.Fprintf(t.log, format, a...)
	}
}

func (t *table) set(id uint64, p string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.setLocked(id, p) {
		t.write("S %d %s\n", id, strconv.Quote(p))
	}
}

func (t *table) move(from, to string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.moveLocked(from, to)
	t.write("M %s %s\n", strconv.Quote(from), strconv.Quote(to))
}

func (t *table) del(p string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.delLocked(p)
	t.write("D %s\n", strconv.Quote(p))
}

func (t *table) path(id uint64) (string, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	n, ok := t.byID[id]
	if !ok {
		return "", false
	}
	return n.path(), true
}

func (t *table) id(p string) (uint64, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if n := t.find(p); n != nil && n.has {
		return n.id, true
	}
	return 0, false
}

func (t *table) close() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.log == nil {
		return nil
	}
	err := t.log.Close()
	t.log = nil
	return err
}
