// Package simkit is the seeded edit script of the overlay model: random operations applied to a model of the
// merged view and to an in-memory upper directory that follows the overlayfs rules for redirect_dir and
// metacopy. A test of another implementation replays each operation on it and compares the dirty set.
package simkit

import (
	"context"
	"fmt"
	"io/fs"
	"math/rand/v2"
	"sort"
	"strings"

	"go.majorcontext.com/motte/internal/vfs/upperdir"
)

func join(dir, name string) string {
	if dir == "" {
		return name
	}
	return dir + "/" + name
}

func parent(p string) string {
	if i := strings.LastIndexByte(p, '/'); i >= 0 {
		return p[:i]
	}
	return ""
}

// Base is a BaseTree over a leaf list: "p" is a file, "p*" an executable, "p@" a symlink.
type Base struct {
	kids map[string][]upperdir.BaseEntry
	all  map[string]upperdir.BaseEntry
}

func newBase(leaves ...string) *Base {
	b := &Base{kids: map[string][]upperdir.BaseEntry{}, all: map[string]upperdir.BaseEntry{}}
	for _, l := range leaves {
		e := upperdir.BaseEntry{}
		switch {
		case strings.HasSuffix(l, "*"):
			l, e.Exec = strings.TrimSuffix(l, "*"), true
		case strings.HasSuffix(l, "@"):
			l, e.Symlink = strings.TrimSuffix(l, "@"), true
		}
		parts := strings.Split(l, "/")
		for i := range parts {
			p := strings.Join(parts[:i+1], "/")
			if _, ok := b.all[p]; ok {
				continue
			}
			ent := upperdir.BaseEntry{Name: parts[i], Dir: i < len(parts)-1}
			if !ent.Dir {
				ent.Symlink, ent.Exec = e.Symlink, e.Exec
			}
			b.all[p] = ent
			b.kids[parent(p)] = append(b.kids[parent(p)], ent)
		}
	}
	return b
}

func (b *Base) Lookup(_ context.Context, p string) (upperdir.BaseEntry, bool, error) {
	e, ok := b.all[p]
	return e, ok, nil
}

func (b *Base) List(_ context.Context, dir string) ([]upperdir.BaseEntry, error) {
	return b.kids[dir], nil
}

func (b *Base) leaves() map[string]upperdir.BaseEntry {
	out := map[string]upperdir.BaseEntry{}
	for p, e := range b.all {
		if !e.Dir {
			out[p] = e
		}
	}
	return out
}

type snode struct {
	dir, link, exec bool
	content         string
	src             string // the base path that the node shows through the lower layer
}

// sim applies operations to a model of the merged view and to an in-memory upper directory that follows the
// overlayfs rules for redirect_dir and metacopy.
type Sim struct {
	r     *rand.Rand
	Lower *Base
	mv    map[string]snode
	Up    *upperdir.MemFS
}

func fmode(exec bool) fs.FileMode {
	if exec {
		return 0o755
	}
	return 0o644
}

var dirNode = upperdir.MemNode{Mode: fs.ModeDir | 0o755}

// BaseLeaves is the base tree of every script: "p" is a file, "p*" an executable and "p@" a symlink.
var BaseLeaves = []string{"a/a", "a/b*", "a/c/a", "a/c/b@", "b/a", "b/b/a*", "b/b/b", "c", "d/a", "d/b/a", "e@"}

// New starts a script. A seed gives one script.
func New(seed uint64) *Sim {
	s := &Sim{r: rand.New(rand.NewPCG(seed, 7)), mv: map[string]snode{}, Up: upperdir.NewMemFS()}
	s.Lower = newBase(BaseLeaves...)
	for p, e := range s.Lower.all {
		s.mv[p] = snode{dir: e.Dir, link: e.Symlink, exec: e.Exec, src: p}
		if !e.Dir {
			n := s.mv[p]
			n.content = "base:" + p
			s.mv[p] = n
		}
	}
	return s
}

func (s *Sim) lowerChild(par, name string) string {
	o := ""
	if par != "" {
		if o = s.mv[par].src; o == "" {
			return ""
		}
	}
	if _, ok := s.Lower.all[join(o, name)]; ok {
		return join(o, name)
	}
	return ""
}

func (s *Sim) ensureUp(dir string) {
	for i := 1; i <= len(dir); i++ {
		if i == len(dir) || dir[i] == '/' {
			if _, ok := s.Up.Get(dir[:i]); !ok {
				s.Up.Put(dir[:i], dirNode)
			}
		}
	}
}

func name(p string) string { return p[strings.LastIndexByte(p, '/')+1:] }

func (s *Sim) whiteoutIfLower(p string) {
	if s.lowerChild(parent(p), name(p)) != "" {
		s.ensureUp(parent(p))
		s.Up.Put(p, upperdir.MemNode{Mode: fs.ModeDevice | fs.ModeCharDevice, Whiteout: true})
	}
}

func (s *Sim) paths(want func(string, snode) bool) []string {
	var ps []string
	for p, n := range s.mv {
		if want(p, n) {
			ps = append(ps, p)
		}
	}
	sort.Strings(ps)
	return ps
}

func (s *Sim) pick(ps []string) (string, bool) {
	if len(ps) == 0 {
		return "", false
	}
	return ps[s.r.IntN(len(ps))], true
}

func (s *Sim) newPath() (string, bool) {
	par, _ := s.pick(append(s.paths(func(_ string, n snode) bool { return n.dir }), ""))
	p := join(par, []string{"a", "b", "c", "d", "e"}[s.r.IntN(5)])
	_, taken := s.mv[p]
	return p, !taken
}

func under(k, p string) bool { return k == p || strings.HasPrefix(k, p+"/") }

func (s *Sim) rm(p string) {
	delete(s.mv, p)
	for _, q := range s.Up.Paths() {
		if under(q, p) {
			s.Up.Delete(q)
		}
	}
	s.whiteoutIfLower(p)
}

func (s *Sim) rekey(p, q string) {
	for _, k := range s.paths(func(k string, _ snode) bool { return under(k, p) }) {
		s.mv[q+k[len(p):]] = s.mv[k]
		delete(s.mv, k)
	}
	for _, k := range s.Up.Paths() {
		if under(k, p) {
			n, _ := s.Up.Get(k)
			s.Up.Delete(k)
			s.Up.Put(q+k[len(p):], n)
		}
	}
}

// step applies one random operation and returns its description, or "" when it does not apply.
// Step applies one random operation and returns its description, or "" when it does not apply. A description is
// the operation and its paths: write, chmod, rm, mkdir, mvfile and mvdir.
func (s *Sim) Step() string {
	leaf := func(_ string, n snode) bool { return !n.dir && !n.link }
	switch s.r.IntN(7) {
	case 0, 1:
		p, ok := s.pick(s.paths(leaf))
		if !ok {
			if p, ok = s.newPath(); !ok {
				return ""
			}
		}
		s.ensureUp(parent(p))
		s.Up.Put(p, upperdir.MemNode{Mode: fmode(s.mv[p].exec)})
		s.mv[p] = snode{content: "w", exec: s.mv[p].exec}
		return "write " + p
	case 2:
		p, ok := s.pick(s.paths(leaf))
		if !ok {
			return ""
		}
		n := s.mv[p]
		n.exec = !n.exec
		s.mv[p] = n
		u, inUp := s.Up.Get(p)
		if !inUp {
			s.ensureUp(parent(p))
			u = upperdir.MemNode{Xattr: map[string]string{upperdir.XattrMetacopy: ""}}
		}
		u.Mode = fmode(n.exec)
		s.Up.Put(p, u)
		return "chmod " + p
	case 3:
		p, ok := s.pick(s.paths(func(p string, n snode) bool {
			return !n.dir || len(s.paths(func(k string, _ snode) bool { return strings.HasPrefix(k, p+"/") })) == 0
		}))
		if !ok {
			return ""
		}
		s.rm(p)
		return "rm " + p
	case 4:
		p, ok := s.newPath()
		if !ok {
			return ""
		}
		s.ensureUp(parent(p))
		n := dirNode
		if w, was := s.Up.Get(p); was && w.Whiteout {
			n.Xattr = map[string]string{upperdir.XattrOpaque: "y"}
		}
		s.Up.Put(p, n)
		s.mv[p] = snode{dir: true}
		return "mkdir " + p
	default:
		return s.move(s.r.IntN(2) == 0)
	}
}

// move renames a file or a directory.
func (s *Sim) move(file bool) string {
	if file {
		p, ok := s.pick(s.paths(func(_ string, n snode) bool { return !n.dir }))
		q, ok2 := s.newPath()
		if !ok || !ok2 {
			return ""
		}
		n := s.mv[p]
		s.ensureUp(parent(q))
		moved := upperdir.MemNode{Mode: fmode(n.exec)}
		if u, inUp := s.Up.Get(p); inUp {
			moved = u
		}
		if n.link {
			moved, n.src = upperdir.MemNode{Mode: fs.ModeSymlink | 0o777}, ""
		}
		if n.src != "" {
			moved.Xattr = map[string]string{upperdir.XattrMetacopy: "", upperdir.XattrRedirect: "/" + n.src}
		}
		s.Up.Delete(p)
		s.whiteoutIfLower(p)
		s.Up.Put(q, moved)
		delete(s.mv, p)
		s.mv[q] = n
		return "mvfile " + p + " " + q
	}
	p, ok := s.pick(s.paths(func(_ string, n snode) bool { return n.dir }))
	q, ok2 := s.newPath()
	if !ok || !ok2 || strings.HasPrefix(q, p+"/") {
		return ""
	}
	n := s.mv[p]
	s.ensureUp(p)
	u, _ := s.Up.Get(p)
	x := map[string]string{}
	for k, v := range u.Xattr {
		x[k] = v
	}
	u.Xattr = x
	if n.src != "" {
		u.Xattr[upperdir.XattrRedirect] = "/" + n.src
	} else if par := parent(q); par == "" || s.mv[par].src != "" {
		u.Xattr[upperdir.XattrOpaque] = "y"
	}
	s.Up.Put(p, u)
	s.ensureUp(parent(q))
	s.rekey(p, q)
	s.whiteoutIfLower(p)
	return "mvdir " + p + " " + q
}

// unmarked reports whether no directory above p carries a redirect or an opaque marker.
func (s *Sim) unmarked(p string) bool {
	for a := parent(p); a != ""; a = parent(a) {
		if u, _ := s.Up.Get(a); u.Xattr[upperdir.XattrRedirect] != "" || u.Xattr[upperdir.XattrOpaque] != "" {
			return false
		}
	}
	return true
}

func val(n snode) string { return fmt.Sprintf("%s|%v|%v", n.content, n.exec, n.link) }

func (s *Sim) Merged() map[string]string {
	out := map[string]string{}
	for p, n := range s.mv {
		if !n.dir {
			out[p] = val(n)
		}
	}
	return out
}

// Tree is the merged view as a base tree: what a caller that tracks every file of it holds.
func (s *Sim) Tree() upperdir.BaseTree {
	var leaves []string
	for p, n := range s.mv {
		switch {
		case n.dir:
		case n.link:
			leaves = append(leaves, p+"@")
		case n.exec:
			leaves = append(leaves, p+"*")
		default:
			leaves = append(leaves, p)
		}
	}
	return newBase(leaves...)
}

// Apply applies dirty entries to files and checks each entry against the merged view.
func (s *Sim) Apply(applied map[string]string, got []upperdir.Entry) error {
	for _, e := range got {
		for k := range applied {
			if under(k, e.Path) {
				delete(applied, k)
			}
		}
		if n := s.mv[e.Path]; e.Kind != upperdir.KindDeleted && e.Kind != upperdir.KindDir {
			if n.dir || n == (snode{}) || (e.Kind == upperdir.KindSymlink) != n.link || e.Kind == upperdir.KindFile && e.Exec != n.exec {
				return fmt.Errorf("entry %+v does not match the merged view: %+v", e, n)
			}
			if u, _ := s.Up.Get(e.Path); n.src == e.Path && n.exec == s.Lower.all[e.Path].Exec && s.unmarked(e.Path) {
				if _, meta := u.Xattr[upperdir.XattrMetacopy]; meta {
					return fmt.Errorf("entry %+v lists a metadata-only change", e)
				}
			}
			applied[e.Path] = val(n)
		}
	}
	return nil
}

// Check requires that the dirty set of the upper, applied to the base leaves, gives the merged view.
func (s *Sim) Check() error {
	got, err := upperdir.Scan(context.Background(), s.Up, "", s.Lower, nil)
	if err != nil {
		return err
	}
	applied := map[string]string{}
	for p, e := range s.Lower.leaves() {
		applied[p] = val(snode{content: "base:" + p, exec: e.Exec, link: e.Symlink})
	}
	if err := s.Apply(applied, got); err != nil {
		return err
	}
	want := s.Merged()
	if fmt.Sprint(applied) != fmt.Sprint(want) {
		return fmt.Errorf("applied %v\nwant    %v\nentries %+v", applied, want, got)
	}
	return nil
}
