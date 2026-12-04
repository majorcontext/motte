package upperstore

import (
	"io/fs"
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
	Origin       string
	Target       string
	Opaque       bool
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
}

// AttrUpdate lists the attributes that SetAttr changes. A change of Size to another value cuts or extends.
type AttrUpdate struct {
	Mode         *uint32
	Size         *int64
	Atime, Mtime *int64
}

// mutate runs one operation in this order: take the lock, check, append every record, apply,
// release. A full segment is replaced before the lock is taken for good, so a group never spans segments.
func (s *Store) mutate(prepare func() ([]payload, error)) error {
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
	ps, err := prepare()
	if err != nil || len(ps) == 0 {
		return err
	}
	return s.commit(ps)
}

func (s *Store) Create(dir uint64, name string, nn NewNode) (uint64, error) {
	var unode uint64
	err := s.mutate(func() ([]payload, error) {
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
		ps := []payload{createP{Dir: dir, Name: name, Unode: unode, Kind: nn.Kind, Mode: nn.Mode, Origin: nn.Origin, Target: nn.Target}}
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
	return s.mutate(func() ([]payload, error) {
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
		return []payload{removeP{Dir: dir, Name: name, Whiteout: whiteout}}, nil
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
	return s.rename(oldDir, oldName, newDir, newName, nil, inBase)
}

// RenameBase moves an entry that only the base tree shows. In one operation it makes the entry in the upper at
// its old name (nn names the base path), moves it, replaces the target, and leaves a whiteout at the old name.
func (s *Store) RenameBase(oldDir uint64, oldName string, nn NewNode, newDir uint64, newName string) error {
	return s.rename(oldDir, oldName, newDir, newName, &nn, true)
}

func (s *Store) rename(oldDir uint64, oldName string, newDir uint64, newName string, promote *NewNode, inBase bool) error {
	return s.mutate(func() ([]payload, error) {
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
			src = entry{kind: promote.Kind}
			ps = append(ps, createP{Dir: oldDir, Name: oldName, Unode: s.ix.next, Kind: promote.Kind, Mode: promote.Mode, Origin: promote.Origin, Target: promote.Target})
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
		ps = append(ps, renameP{OldDir: oldDir, OldName: oldName, NewDir: newDir, NewName: newName, Replaced: replaced})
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
	return s.mutate(func() ([]payload, error) {
		n := s.ix.nodes[unode]
		if n == nil {
			return nil, fs.ErrNotExist
		}
		p := setattrP{Unode: unode}
		if u.Mode != nil {
			p.Fields, p.Mode = p.Fields|attrMode, *u.Mode
		}
		if u.Atime != nil || u.Mtime != nil {
			p.Fields, p.Atime, p.Mtime = p.Fields|attrTimes, n.atime, n.mtime
			if u.Atime != nil {
				p.Atime = *u.Atime
			}
			if u.Mtime != nil {
				p.Mtime = *u.Mtime
			}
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
		return append(ps, p), nil
	})
}

// Write stores p at off. A write over 1 MiB is several records of one operation.
func (s *Store) Write(unode uint64, off int64, p []byte) error {
	return s.mutate(func() ([]payload, error) {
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
		size := n.size
		for rest := p; len(rest) > 0; {
			k := min(len(rest), MaxWrite)
			size = max(size, off+int64(k))
			ps = append(ps, writeP{Unode: unode, Off: off, NewSize: size, Data: rest[:k]})
			off, rest = off+int64(k), rest[k:]
		}
		return ps, nil
	})
}

func (s *Store) SetXattr(unode uint64, name string, value []byte) error {
	return s.mutate(func() ([]payload, error) {
		if len(name) > maxName || len(value) > maxXattr {
			return nil, ErrTooBig
		}
		if s.ix.nodes[unode] == nil {
			return nil, fs.ErrNotExist
		}
		return []payload{xattrP{Unode: unode, Name: name, Value: value}}, nil
	})
}

// SetOpaque makes a directory hide the base entries below it.
func (s *Store) SetOpaque(dir uint64) error {
	return s.mutate(func() ([]payload, error) {
		if _, err := s.ix.dir(dir); err != nil {
			return nil, err
		}
		return []payload{opaqueP{Dir: dir}}, nil
	})
}

func (s *Store) Lookup(dir uint64, name string) (DirEntry, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	d, err := s.ix.dir(dir)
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
	return Attr{Unode: n.unode, Kind: n.kind, Mode: n.mode, Size: n.size, Atime: n.atime, Mtime: n.mtime,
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
