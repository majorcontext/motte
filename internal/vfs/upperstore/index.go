package upperstore

import (
	"fmt"
	"io/fs"
	"maps"
	"math"
	"slices"
)

const infinity = math.MaxInt64

// Bits of node.have: the time was recorded, so a zero is the epoch and not an absence.
const (
	haveAtime = 1 << iota
	haveMtime
	haveCtime
)

type node struct {
	unode, parent  uint64
	kind           Kind
	mode           uint32
	size           int64
	atime, mtime   int64
	ctime          int64
	have           uint8
	fileID         uint64
	origin, target string
	opaque         bool
	pins           int
	detached       bool
	xattrs         map[string][]byte
	version        string
	versionSize    int64
	versionCRC     uint32
	floor          int64
	cut            int64
	ext            extents
	entries        map[string]entry
}

type entry struct {
	unode    uint64
	kind     Kind
	whiteout bool
}

type location struct {
	seg uint64
	pos int64
}

type index struct {
	nodes    map[uint64]*node
	next     uint64
	seq      uint64
	baseSize func(origin string) (int64, error)
}

func newIndex(baseSize func(string) (int64, error)) *index {
	root := &node{unode: RootUnode, kind: KindDir, mode: 0o755, floor: infinity, cut: infinity, entries: map[string]entry{}}
	return &index{nodes: map[uint64]*node{RootUnode: root}, next: RootUnode + 1, baseSize: baseSize}
}

func (ix *index) dir(unode uint64) (*node, error) {
	n := ix.nodes[unode]
	switch {
	case n == nil:
		return nil, fs.ErrNotExist
	case n.detached:
		return nil, fs.ErrNotExist
	case n.kind != KindDir:
		return nil, ErrNotDir
	}
	return n, nil
}

func (ix *index) file(unode uint64) (*node, error) {
	n := ix.nodes[unode]
	switch {
	case n == nil:
		return nil, fs.ErrNotExist
	case n.kind != KindFile:
		return nil, ErrNotFile
	}
	return n, nil
}

// apply changes the index as the record p of sequence seq says. The live path and replay both call it.
func (ix *index) apply(p payload, seq uint64, loc location, at int64) error {
	var err error
	switch p := p.(type) {
	case createP:
		err = ix.applyCreate(p, at)
	case removeP:
		err = ix.applyRemove(p, at)
	case renameP:
		err = ix.applyRename(p, at)
	case setattrP:
		err = ix.applySetattr(p, at)
	case writeP:
		err = ix.applyWrite(p, loc, at)
	case copyupP:
		err = ix.applyCopyup(p)
	case xattrP:
		err = ix.applyXattr(p, at)
	case xattrRemoveP:
		err = ix.applyXattrRemove(p, at)
	case opaqueP:
		err = ix.applyOpaque(p)
	}
	if err != nil {
		return fmt.Errorf("upperstore: record %d does not fit the index: %w", seq, err)
	}
	ix.seq = seq
	return nil
}

// drop forgets a node that left its directory, unless a caller pinned it.
func (ix *index) drop(unode uint64) {
	if n := ix.nodes[unode]; n != nil && n.pins > 0 {
		n.detached = true
		return
	}
	delete(ix.nodes, unode)
}

func (ix *index) applyCreate(p createP, at int64) error {
	d, err := ix.dir(p.Dir)
	if err != nil {
		return err
	}
	if e, ok := d.entries[p.Name]; ok && !e.whiteout {
		return fs.ErrExist
	}
	n := &node{unode: p.Unode, parent: p.Dir, kind: p.Kind, mode: p.Mode, origin: p.Origin, target: p.Target, fileID: p.FileID, floor: infinity, cut: infinity}
	if p.Kind == KindDir {
		n.entries = map[string]entry{}
	}
	if p.Kind == KindFile && p.Origin != "" {
		if n.size, err = ix.baseSize(p.Origin); err != nil {
			return err
		}
	}
	if at != 0 {
		n.atime, n.have = at, haveAtime
		n.touch(at, true)
	}
	d.touch(at, true)
	d.entries[p.Name] = entry{unode: p.Unode, kind: p.Kind}
	ix.nodes[p.Unode] = n
	ix.next = max(ix.next, p.Unode+1)
	return nil
}

func (ix *index) applyRemove(p removeP, at int64) error {
	d, err := ix.dir(p.Dir)
	if err != nil {
		return err
	}
	if e, ok := d.entries[p.Name]; ok && !e.whiteout {
		ix.drop(e.unode)
	}
	delete(d.entries, p.Name)
	d.touch(at, true)
	if p.Whiteout {
		d.entries[p.Name] = entry{whiteout: true}
	}
	return nil
}

func (ix *index) applyRename(p renameP, at int64) error {
	from, err := ix.dir(p.OldDir)
	if err != nil {
		return err
	}
	to, err := ix.dir(p.NewDir)
	if err != nil {
		return err
	}
	e, ok := from.entries[p.OldName]
	if !ok || e.whiteout {
		return fs.ErrNotExist
	}
	if p.Replaced != 0 {
		ix.drop(p.Replaced)
	}
	delete(from.entries, p.OldName)
	from.touch(at, true)
	to.touch(at, true)
	to.entries[p.NewName] = e
	ix.nodes[e.unode].parent = p.NewDir
	ix.nodes[e.unode].touch(at, false)
	return nil
}

func (ix *index) applySetattr(p setattrP, at int64) error {
	n := ix.nodes[p.Unode]
	if n == nil {
		return nil
	}
	n.touch(at, p.Fields&attrSize != 0)
	if p.Fields&attrMode != 0 {
		n.mode = p.Mode
	}
	if p.Fields&attrTimes != 0 {
		n.atime, n.mtime, n.have = p.Atime, p.Mtime, n.have|haveAtime|haveMtime
	}
	if p.Fields&attrAtime != 0 {
		n.atime, n.have = p.Atime, n.have|haveAtime
	}
	if p.Fields&attrMtime != 0 {
		n.mtime, n.have = p.Mtime, n.have|haveMtime
	}
	if p.Fields&attrSize != 0 {
		if p.Size < n.size {
			n.ext = n.ext.cut(p.Size)
			n.cut = min(n.cut, p.Size)
			if n.version != "" {
				n.floor = min(n.floor, p.Size)
			}
		}
		n.size = p.Size
	}
	return nil
}

func (ix *index) applyWrite(p writeP, loc location, at int64) error {
	n := ix.nodes[p.Unode]
	if n == nil {
		return nil
	}
	data := loc.pos + recHeader + writeDataOff
	if at != 0 {
		data += 8
	}
	n.ext = n.ext.insert(extent{off: p.Off, n: int64(len(p.Data)), seg: loc.seg, pos: data})
	n.touch(at, true)
	n.size = p.NewSize
	return nil
}

func (ix *index) applyCopyup(p copyupP) error {
	n := ix.nodes[p.Unode]
	if n == nil {
		return nil
	}
	n.version, n.versionSize, n.versionCRC, n.floor = p.File, p.Size, p.CRC, infinity
	return nil
}

func (ix *index) applyXattr(p xattrP, at int64) error {
	n := ix.nodes[p.Unode]
	if n == nil {
		return nil
	}
	n.touch(at, false)
	if n.xattrs == nil {
		n.xattrs = map[string][]byte{}
	}
	n.xattrs[p.Name] = slices.Clone(p.Value)
	return nil
}

func (ix *index) applyXattrRemove(p xattrRemoveP, at int64) error {
	if n := ix.nodes[p.Unode]; n != nil {
		delete(n.xattrs, p.Name)
		n.touch(at, false)
	}
	return nil
}

// touch sets the ctime of a node to the time of the operation, and the mtime too when data changed. A record
// without a time changes neither.
func (n *node) touch(at int64, data bool) {
	if at == 0 {
		return
	}
	n.ctime, n.have = at, n.have|haveCtime
	if data {
		n.mtime, n.have = at, n.have|haveMtime
	}
}

func (ix *index) applyOpaque(p opaqueP) error {
	d := ix.nodes[p.Dir]
	if d == nil {
		return nil
	}
	d.opaque = true
	return nil
}

// copyOf is a copy of the node that later records do not change: the maps are cloned, and the extents are
// immutable.
func (n *node) copyOf() *node {
	c := *n
	c.entries, c.xattrs = maps.Clone(n.entries), maps.Clone(n.xattrs)
	return &c
}
