package upperstore

import (
	"slices"
	"strings"
)

// Snapshot is a copy of the index at one sequence. A later operation does not change it, so a caller reads it
// without any lock.
type Snapshot struct {
	Seq   uint64
	nodes map[uint64]*node
}

// Snapshot copies the index under the read lock.
func (s *Store) Snapshot() *Snapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()
	c := &Snapshot{Seq: s.ix.seq, nodes: make(map[uint64]*node, len(s.ix.nodes))}
	for u, n := range s.ix.nodes {
		if !n.detached {
			c.nodes[u] = n.copyOf()
		}
	}
	return c
}

// Entries lists the entries of a directory by name, whiteouts included.
func (c *Snapshot) Entries(dir uint64) []DirEntry {
	n := c.nodes[dir]
	if n == nil {
		return nil
	}
	out := make([]DirEntry, 0, len(n.entries))
	for name, e := range n.entries {
		out = append(out, DirEntry{Name: name, Unode: e.unode, Kind: e.kind, Whiteout: e.whiteout})
	}
	slices.SortFunc(out, func(a, b DirEntry) int { return strings.Compare(a.Name, b.Name) })
	return out
}

func (c *Snapshot) Attr(unode uint64) (Attr, bool) {
	n := c.nodes[unode]
	if n == nil {
		return Attr{}, false
	}
	return n.attr(), true
}

// Xattr returns the value of an extended attribute of a node.
func (c *Snapshot) Xattr(unode uint64, name string) ([]byte, bool) {
	n := c.nodes[unode]
	if n == nil {
		return nil, false
	}
	v, ok := n.xattrs[name]
	return v, ok
}

// Entry finds one name of a directory, whiteouts included.
func (c *Snapshot) Entry(dir uint64, name string) (DirEntry, bool) {
	n := c.nodes[dir]
	if n == nil {
		return DirEntry{}, false
	}
	e, ok := n.entries[name]
	return DirEntry{Name: name, Unode: e.unode, Kind: e.kind, Whiteout: e.whiteout}, ok
}
