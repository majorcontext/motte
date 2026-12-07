package baseline

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"

	"github.com/majorcontext/motte/internal/gitpack"
)

type tnode struct {
	dir  bool
	sha  gitpack.SHA
	kids map[string]*tnode
}

type corpus struct {
	root    *tnode
	files   [][]string
	objs    []gitpack.Object
	commits []string
	tip     string
	seq     int
}

func (c *corpus) clone() *corpus {
	var cp func(n *tnode) *tnode
	cp = func(n *tnode) *tnode {
		out := &tnode{dir: n.dir, sha: n.sha}
		if n.dir {
			out.kids = make(map[string]*tnode, len(n.kids))
			for k, v := range n.kids {
				out.kids[k] = cp(v)
			}
		}
		return out
	}
	return &corpus{root: cp(c.root), files: c.files, tip: c.tip, seq: c.seq}
}

func fileText(rng *rand.Rand, lines int) []byte {
	var b bytes.Buffer
	for range lines {
		fmt.Fprintf(&b, "line %016x %016x\n", rng.Uint64(), rng.Uint64())
	}
	return b.Bytes()
}

func (c *corpus) emit(t gitpack.Type, data []byte) gitpack.SHA {
	c.objs = append(c.objs, gitpack.Object{Type: t, Data: data})
	return gitpack.Hash(t, data)
}

func (c *corpus) setFile(path []string, data []byte) {
	sha := c.emit(gitpack.Blob, data)
	n := c.root
	for _, p := range path[:len(path)-1] {
		next := n.kids[p]
		if next == nil {
			next = &tnode{dir: true, kids: map[string]*tnode{}}
			n.kids[p] = next
		}
		n = next
	}
	n.kids[path[len(path)-1]] = &tnode{sha: sha}
}

func (c *corpus) seal(n *tnode, path []string) gitpack.SHA {
	type entry struct {
		name string
		n    *tnode
	}
	var ents []entry
	for name, k := range n.kids {
		ents = append(ents, entry{name, k})
	}
	key := func(e entry) string {
		if e.n.dir {
			return e.name + "/"
		}
		return e.name
	}
	slices.SortFunc(ents, func(a, b entry) int { return strings.Compare(key(a), key(b)) })
	var data []byte
	for _, e := range ents {
		mode := "100644"
		sha := e.n.sha
		if e.n.dir {
			mode = "40000"
			sha = c.seal(e.n, append(path, e.name))
		}
		data = append(data, mode+" "+e.name+"\x00"...)
		data = append(data, sha[:]...)
	}
	sha := gitpack.Hash(gitpack.Tree, data)
	if n.sha != sha {
		c.objs = append(c.objs, gitpack.Object{Type: gitpack.Tree, Data: data})
	}
	n.sha = sha
	return sha
}

func (c *corpus) commit(parent, msg string) string {
	c.seq++
	root := c.seal(c.root, nil)
	var b strings.Builder
	b.WriteString("tree " + root.String() + "\n")
	if parent != "" {
		b.WriteString("parent " + parent + "\n")
	}
	ts := 1600000000 + c.seq*60
	fmt.Fprintf(&b, "author Bench <bench@example.com> %d +0000\ncommitter Bench <bench@example.com> %d +0000\n\n%s\n", ts, ts, msg)
	sha := c.emit(gitpack.Commit, []byte(b.String()))
	return sha.String()
}

func (c *corpus) rootTree() string { return c.root.sha.String() }

func buildCorpus(seed uint64, dirs, perDir, commits int) *corpus {
	rng := rand.New(rand.NewPCG(seed, seed+1))
	c := &corpus{root: &tnode{dir: true, kids: map[string]*tnode{}}}
	for d := range dirs {
		for f := range perDir {
			path := []string{fmt.Sprintf("d%03d", d), fmt.Sprintf("f%04d.go", f)}
			c.files = append(c.files, path)
			c.setFile(path, fileText(rng, 20+rng.IntN(120)))
		}
	}
	parent := c.commit("", "initial")
	c.commits = append(c.commits, parent)
	for i := 1; i < commits; i++ {
		for range 1 + rng.IntN(5) {
			c.setFile(c.files[rng.IntN(len(c.files))], fileText(rng, 20+rng.IntN(120)))
		}
		parent = c.commit(parent, fmt.Sprintf("change %d", i))
		c.commits = append(c.commits, parent)
	}
	c.tip = parent
	return c
}

func (c *corpus) take() []gitpack.Object {
	out := c.objs
	c.objs = nil
	return out
}
