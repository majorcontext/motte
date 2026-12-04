package upperstore

import (
	"errors"
	"io/fs"
	"maps"
	"math"
	"slices"
	"strings"
)

// DirEntry is a name of a directory. A whiteout hides the entry of the base tree.
type DirEntry struct {
	Name     string
	Unode    uint64
	Kind     Kind
	Whiteout bool
}

// Attr is the state of a node. Origin names the base path whose blob is the content, or whose directory the
// node merges.
type Attr struct {
	Unode        uint64
	Kind         Kind
	Mode         uint32
	Size         int64
	Atime, Mtime int64
	Ctime        int64
	// AtimeSet, MtimeSet and CtimeSet say that the store recorded the time. An unset time is the time of the base
	// commit, and a recorded zero is the epoch.
	AtimeSet, MtimeSet, CtimeSet bool
	// FileID is the identity that the caller recorded when it made the node; zero when it recorded none.
	FileID uint64
	Origin string
	Target string
	Opaque bool
	// Copied is true when the content is a version file of the store and not the base blob.
	Copied bool
}

// NewNode describes the node that Create makes.
type NewNode struct {
	Kind           Kind
	Mode           uint32
	Origin, Target string
	// Opaque makes a new directory hide the base entries below it, in the same operation as its create.
	Opaque bool
	// FromBase says that the node is a promotion of an entry of the base tree. It keeps the base time, and the
	// store records none.
	FromBase bool
	// FileID is recorded with the node and read back by GetAttr.
	FileID uint64
}

// AttrUpdate lists the attributes that SetAttr changes. A change of Size to another value cuts or extends.
type AttrUpdate struct {
	Mode         *uint32
	Size         *int64
	Atime, Mtime *int64
}

// Step makes one node of a plan under Parent: an upper directory, or Pending(i) for the node of an earlier step.
type Step struct {
	Parent uint64
	Name   string
	New    NewNode
	// Pin pins the node as the group applies it, for a caller that holds the node open.
	Pin bool
}

const pendingBase = 1 << 62

// Pending names the node that step i of a plan makes, for the Parent of a later step and for the arguments of the
// call that carries the plan.
func Pending(i int) uint64 { return pendingBase + uint64(i) }

// Tx is a call with a plan: the steps make their nodes in the same operation group as the call, so a call that
// fails appends nothing, not even the steps.
type Tx struct {
	s    *Store
	plan []Step
	// Unodes holds the unode of each step after the call succeeded.
	Unodes []uint64
}

// Tx starts a call that makes the nodes of plan first.
func (s *Store) Tx(plan []Step) *Tx { return &Tx{s: s, plan: plan} }

func (t *Tx) resolve(u uint64) uint64 {
	if u >= pendingBase && int(u-pendingBase) < len(t.Unodes) {
		return t.Unodes[u-pendingBase]
	}
	return u
}

type undoCreate struct {
	dir   *node
	name  string
	prev  entry
	had   bool
	unode uint64
	mtime int64
	ctime int64
	have  uint8
}

// applyPlan puts the nodes of the plan into the index so that the call can read them, and returns their create
// records and the function that takes them out again. Commit applies the records for good.
func (t *Tx) applyPlan() ([]payload, func(), error) {
	ix, next := t.s.ix, t.s.ix.next
	var ps []payload
	var undo []undoCreate
	revert := func() {
		for i := len(undo) - 1; i >= 0; i-- {
			u := undo[i]
			delete(ix.nodes, u.unode)
			delete(u.dir.entries, u.name)
			u.dir.mtime, u.dir.ctime, u.dir.have = u.mtime, u.ctime, u.have
			if u.had {
				u.dir.entries[u.name] = u.prev
			}
		}
		ix.next = next
	}
	for _, st := range t.plan {
		d, err := ix.dir(t.resolve(st.Parent))
		var prev entry
		var had bool
		if err == nil {
			err = checkNew(st.Name, st.New)
		}
		if err == nil {
			if prev, had = d.entries[st.Name]; had && !prev.whiteout {
				err = fs.ErrExist
			}
		}
		if err == nil && st.New.Kind == KindFile && st.New.Origin != "" {
			_, err = t.s.baseSize(st.New.Origin)
		}
		if err != nil {
			revert()
			t.Unodes = nil
			return nil, nil, err
		}
		p := createP{Dir: d.unode, Name: st.Name, Unode: ix.next, Kind: st.New.Kind, Mode: st.New.Mode, Origin: st.New.Origin, Target: st.New.Target, FileID: st.New.FileID}
		var at int64
		if !st.New.FromBase && st.New.Origin == "" {
			at = t.s.now()
		}
		mtime, ctime, have := d.mtime, d.ctime, d.have
		if err := ix.applyCreate(p, at); err != nil {
			revert()
			t.Unodes = nil
			return nil, nil, err
		}
		undo = append(undo, undoCreate{dir: d, name: st.Name, prev: prev, had: had, unode: p.Unode, mtime: mtime, ctime: ctime, have: have})
		t.Unodes = append(t.Unodes, p.Unode)
		ps = append(ps, timed{p, at, st.Pin})
	}
	return ps, revert, nil
}

// mutate runs one operation in this order: take the lock, check, append every record, apply,
// release. A full segment is replaced before the lock is taken for good, so a group never spans segments.
func (t *Tx) mutate(prepare func() ([]payload, error)) error {
	s := t.s
	s.mu.RLock()
	full, closed := s.seg.size >= s.limit, s.closed
	s.mu.RUnlock()
	if closed {
		return ErrClosed
	}
	if full {
		if err := s.rotate(); err != nil {
			return err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	if err := s.failure(); err != nil {
		return err
	}
	var pre []payload
	var revert func()
	if len(t.plan) > 0 {
		var err error
		if pre, revert, err = t.applyPlan(); err != nil {
			return err
		}
	}
	ps, err := prepare()
	if revert != nil {
		revert()
	}
	if err != nil || len(ps) == 0 {
		t.Unodes = nil
		return err
	}
	if err := s.commit(append(pre, ps...)); err != nil {
		t.Unodes = nil
		return err
	}
	return nil
}

func timedIf(p payload, now int64) payload {
	if now == 0 {
		return p
	}
	return timed{p, now, false}
}

func (s *Store) now() int64 { return s.clk.Now().UnixNano() }

func (s *Store) Create(dir uint64, name string, nn NewNode) (uint64, error) {
	return s.Tx(nil).Create(dir, name, nn)
}

func (t *Tx) Create(dir uint64, name string, nn NewNode) (uint64, error) {
	var unode uint64
	s := t.s
	err := t.mutate(func() ([]payload, error) {
		dir := t.resolve(dir)
		d, err := s.ix.dir(dir)
		if err != nil {
			return nil, err
		}
		if err := checkNew(name, nn); err != nil {
			return nil, err
		}
		if e, ok := d.entries[name]; ok && !e.whiteout {
			return nil, fs.ErrExist
		}
		if nn.Kind == KindFile && nn.Origin != "" {
			if _, err := s.baseSize(nn.Origin); err != nil {
				return nil, err
			}
		}
		unode = s.ix.next
		var stamp int64
		if !nn.FromBase && nn.Origin == "" {
			stamp = s.now()
		}
		ps := []payload{timedIf(createP{Dir: dir, Name: name, Unode: unode, Kind: nn.Kind, Mode: nn.Mode, Origin: nn.Origin, Target: nn.Target, FileID: nn.FileID}, stamp)}
		if nn.Opaque && nn.Kind == KindDir {
			ps = append(ps, opaqueP{Dir: unode})
		}
		return ps, nil
	})
	return unode, err
}

func checkNew(name string, nn NewNode) error {
	switch {
	case len(name) > maxName || len(nn.Origin) > maxPath || len(nn.Target) > maxPath:
		return ErrTooBig
	case name == "" || nn.Kind < KindFile || nn.Kind > KindSpecial:
		return ErrInvalid
	}
	return nil
}

// Remove deletes an entry. With whiteout it also hides the entry of the base tree, and then the entry may be
// absent from the upper.
func (s *Store) Remove(dir uint64, name string, whiteout bool) error {
	return s.Tx(nil).Remove(dir, name, whiteout)
}

func (t *Tx) Remove(dir uint64, name string, whiteout bool) error {
	s := t.s
	return t.mutate(func() ([]payload, error) {
		dir := t.resolve(dir)
		d, err := s.ix.dir(dir)
		if err != nil {
			return nil, err
		}
		if len(name) > maxName {
			return nil, ErrTooBig
		}
		e, ok := d.entries[name]
		if !ok || e.whiteout {
			if !whiteout {
				return nil, fs.ErrNotExist
			}
		} else if e.kind == KindDir && s.ix.nodes[e.unode].hasEntries() {
			return nil, ErrNotEmpty
		}
		return []payload{timed{removeP{Dir: dir, Name: name, Whiteout: whiteout}, s.now(), false}}, nil
	})
}

func (n *node) hasEntries() bool {
	for _, e := range n.entries {
		if !e.whiteout {
			return true
		}
	}
	return false
}

// Rename moves an entry and replaces the target. When the old name is also in the base tree (inBase), the
// operation leaves a whiteout there, so the base entry does not show again.
func (s *Store) Rename(oldDir uint64, oldName string, newDir uint64, newName string, inBase bool) error {
	return s.Tx(nil).Rename(oldDir, oldName, newDir, newName, inBase)
}

func (t *Tx) Rename(oldDir uint64, oldName string, newDir uint64, newName string, inBase bool) error {
	return t.rename(oldDir, oldName, newDir, newName, nil, inBase)
}

// RenameBase moves an entry that only the base tree shows. In one operation it makes the entry in the upper at
// its old name (nn names the base path), moves it, replaces the target, and leaves a whiteout at the old name.
func (s *Store) RenameBase(oldDir uint64, oldName string, nn NewNode, newDir uint64, newName string) error {
	return s.Tx(nil).RenameBase(oldDir, oldName, nn, newDir, newName)
}

func (t *Tx) RenameBase(oldDir uint64, oldName string, nn NewNode, newDir uint64, newName string) error {
	return t.rename(oldDir, oldName, newDir, newName, &nn, true)
}

func (t *Tx) rename(oldDir uint64, oldName string, newDir uint64, newName string, promote *NewNode, inBase bool) error {
	s := t.s
	return t.mutate(func() ([]payload, error) {
		oldDir, newDir := t.resolve(oldDir), t.resolve(newDir)
		from, err := s.ix.dir(oldDir)
		if err != nil {
			return nil, err
		}
		to, err := s.ix.dir(newDir)
		if err != nil {
			return nil, err
		}
		if len(oldName) > maxName || len(newName) > maxName || newName == "" {
			return nil, ErrTooBig
		}
		src, ok := from.entries[oldName]
		var ps []payload
		switch {
		case promote != nil && (ok && src.whiteout):
			return nil, fs.ErrNotExist
		case promote != nil && ok:
			return nil, fs.ErrExist
		case promote != nil:
			if err := checkNew(oldName, *promote); err != nil {
				return nil, err
			}
			if promote.Kind == KindFile && promote.Origin != "" {
				if _, err := s.baseSize(promote.Origin); err != nil {
					return nil, err
				}
			}
			src = entry{kind: promote.Kind, unode: s.ix.next}
			ps = append(ps, createP{Dir: oldDir, Name: oldName, Unode: s.ix.next, Kind: promote.Kind, Mode: promote.Mode, Origin: promote.Origin, Target: promote.Target, FileID: promote.FileID})
		case !ok || src.whiteout:
			return nil, fs.ErrNotExist
		}
		if oldDir == newDir && oldName == newName {
			return nil, nil
		}
		if src.kind == KindDir && promote == nil && s.ix.within(newDir, src.unode) {
			return nil, ErrInvalid
		}
		var replaced uint64
		if dst, ok := to.entries[newName]; ok && !dst.whiteout {
			if err := s.ix.canReplace(src, dst); err != nil {
				return nil, err
			}
			replaced = dst.unode
		}
		ps = append(ps, timed{renameP{OldDir: oldDir, OldName: oldName, NewDir: newDir, NewName: newName, Replaced: replaced}, s.now(), false})
		if inBase {
			ps = append(ps, removeP{Dir: oldDir, Name: oldName, Whiteout: true})
		}
		return ps, nil
	})
}

func (ix *index) within(unode, ancestor uint64) bool {
	for ; unode != 0; unode = ix.nodes[unode].parent {
		if unode == ancestor {
			return true
		}
	}
	return false
}

func (ix *index) canReplace(src, dst entry) error {
	switch {
	case src.kind == KindDir && dst.kind != KindDir:
		return ErrNotDir
	case src.kind != KindDir && dst.kind == KindDir:
		return ErrNotFile
	case dst.kind == KindDir && ix.nodes[dst.unode].hasEntries():
		return ErrNotEmpty
	}
	return nil
}

// SetAttr changes attributes. A size change copies a base file up first, in the same operation.
func (s *Store) SetAttr(unode uint64, u AttrUpdate) error {
	return s.Tx(nil).SetAttr(unode, u)
}

func (t *Tx) SetAttr(unode uint64, u AttrUpdate) error {
	s := t.s
	return t.mutate(func() ([]payload, error) {
		unode := t.resolve(unode)
		n := s.ix.nodes[unode]
		if n == nil {
			return nil, fs.ErrNotExist
		}
		p := setattrP{Unode: unode}
		if u.Mode != nil {
			p.Fields, p.Mode = p.Fields|attrMode, *u.Mode
		}
		if u.Atime != nil {
			p.Fields, p.Atime = p.Fields|attrAtime, *u.Atime
		}
		if u.Mtime != nil {
			p.Fields, p.Mtime = p.Fields|attrMtime, *u.Mtime
		}
		var ps []payload
		if u.Size != nil {
			if n.kind != KindFile || *u.Size < 0 {
				return nil, ErrInvalid
			}
			if *u.Size > MaxFileSize {
				return nil, ErrTooBig
			}
			p.Fields, p.Size = p.Fields|attrSize, *u.Size
			if *u.Size != n.size && n.needsCopyUp() {
				cu, err := s.copyUp(n)
				if err != nil {
					return nil, err
				}
				ps = append(ps, cu)
			}
		}
		if p.Fields == 0 {
			return append(ps, p), nil
		}
		return append(ps, timed{p, s.now(), false}), nil
	})
}

// Write stores p at off. A write over 1 MiB is several records of one operation.
func (s *Store) Write(unode uint64, off int64, p []byte) error {
	return s.Tx(nil).Write(unode, off, p)
}

func (t *Tx) Write(unode uint64, off int64, p []byte) error {
	s := t.s
	return t.mutate(func() ([]payload, error) {
		unode := t.resolve(unode)
		n, err := s.ix.file(unode)
		if err != nil || len(p) == 0 {
			return nil, err
		}
		if off < 0 || off > math.MaxInt64-int64(len(p)) {
			return nil, ErrInvalid
		}
		if off+int64(len(p)) > MaxFileSize {
			return nil, ErrTooBig
		}
		var ps []payload
		if n.needsCopyUp() {
			cu, err := s.copyUp(n)
			if err != nil {
				return nil, err
			}
			ps = append(ps, cu)
		}
		stamp := s.now()
		size := n.size
		for rest := p; len(rest) > 0; {
			k := min(len(rest), MaxWrite)
			size = max(size, off+int64(k))
			ps = append(ps, timed{writeP{Unode: unode, Off: off, NewSize: size, Data: rest[:k]}, stamp, false})
			off, rest = off+int64(k), rest[k:]
		}
		return ps, nil
	})
}

func (s *Store) SetXattr(unode uint64, name string, value []byte) error {
	return s.Tx(nil).SetXattr(unode, name, value)
}

func (t *Tx) SetXattr(unode uint64, name string, value []byte) error {
	s := t.s
	return t.mutate(func() ([]payload, error) {
		unode := t.resolve(unode)
		if len(name) > maxName || len(value) > maxXattr {
			return nil, ErrTooBig
		}
		if s.ix.nodes[unode] == nil {
			return nil, fs.ErrNotExist
		}
		return []payload{timed{xattrP{Unode: unode, Name: name, Value: value}, s.now(), false}}, nil
	})
}

// ErrNoXattr is the answer for an extended attribute that the node lacks.
var ErrNoXattr = errors.New("upperstore: no such extended attribute")

// RemoveXattr deletes an extended attribute. A value that is empty is a value, not a removal.
func (s *Store) RemoveXattr(unode uint64, name string) error {
	return s.Tx(nil).RemoveXattr(unode, name)
}

func (t *Tx) RemoveXattr(unode uint64, name string) error {
	s := t.s
	return t.mutate(func() ([]payload, error) {
		unode := t.resolve(unode)
		n := s.ix.nodes[unode]
		switch {
		case len(name) > maxName:
			return nil, ErrTooBig
		case n == nil:
			return nil, fs.ErrNotExist
		}
		if _, ok := n.xattrs[name]; !ok {
			return nil, ErrNoXattr
		}
		return []payload{timed{xattrRemoveP{Unode: unode, Name: name}, s.now(), false}}, nil
	})
}

// ListXattr names the extended attributes of a node, sorted.
func (s *Store) ListXattr(unode uint64) ([]string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	n := s.ix.nodes[unode]
	if n == nil {
		return nil, fs.ErrNotExist
	}
	return slices.Sorted(maps.Keys(n.xattrs)), nil
}

// SetOpaque makes a directory hide the base entries below it.
func (s *Store) SetOpaque(dir uint64) error {
	return s.Tx(nil).mutate(func() ([]payload, error) {
		if _, err := s.ix.dir(dir); err != nil {
			return nil, err
		}
		return []payload{opaqueP{Dir: dir}}, nil
	})
}

// Lookup answers ErrDirGone when dir is removed or unknown, and fs.ErrNotExist when only the name is missing.
func (s *Store) Lookup(dir uint64, name string) (DirEntry, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	d, err := s.ix.dir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return DirEntry{}, ErrDirGone
	}
	if err != nil {
		return DirEntry{}, err
	}
	e, ok := d.entries[name]
	if !ok {
		return DirEntry{}, fs.ErrNotExist
	}
	return DirEntry{Name: name, Unode: e.unode, Kind: e.kind, Whiteout: e.whiteout}, nil
}

// ReadDir lists the upper entries of a directory by name.
func (s *Store) ReadDir(dir uint64) ([]DirEntry, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	d, err := s.ix.dir(dir)
	if err != nil {
		return nil, err
	}
	out := make([]DirEntry, 0, len(d.entries))
	for name, e := range d.entries {
		out = append(out, DirEntry{Name: name, Unode: e.unode, Kind: e.kind, Whiteout: e.whiteout})
	}
	slices.SortFunc(out, func(a, b DirEntry) int { return strings.Compare(a.Name, b.Name) })
	return out, nil
}

func (s *Store) GetAttr(unode uint64) (Attr, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	n := s.ix.nodes[unode]
	if n == nil {
		return Attr{}, fs.ErrNotExist
	}
	return n.attr(), nil
}

func (n *node) attr() Attr {
	return Attr{Unode: n.unode, Kind: n.kind, Mode: n.mode, Size: n.size, Atime: n.atime, Mtime: n.mtime, Ctime: n.ctime, FileID: n.fileID,
		AtimeSet: n.have&haveAtime != 0, MtimeSet: n.have&haveMtime != 0, CtimeSet: n.have&haveCtime != 0,
		Origin: n.origin, Target: n.target, Opaque: n.opaque, Copied: n.version != ""}
}

// GetXattr returns the value of an extended attribute and whether the node has it.
func (s *Store) GetXattr(unode uint64, name string) ([]byte, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	n := s.ix.nodes[unode]
	if n == nil {
		return nil, false, fs.ErrNotExist
	}
	v, ok := n.xattrs[name]
	return slices.Clone(v), ok, nil
}
