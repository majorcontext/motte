package upperstore

import (
	"cmp"
	"errors"
	"fmt"
	"hash/crc32"
	"maps"
	"slices"
	"strconv"
	"strings"
)

const (
	snapMagic   = "MTS\x03"
	snapMagicV2 = "MTS\x02"
	snapMagicV1 = "MTS\x01"
)

var errBadSnapshot = errors.New("upperstore: snapshot fails its check")

func snapshotName(c uint64) string { return fmt.Sprintf("%016x.idx", c) }

func parseSnapshotName(name string) (uint64, bool) {
	c, err := strconv.ParseUint(strings.TrimSuffix(name, ".idx"), 16, 64)
	return c, err == nil && strings.HasSuffix(name, ".idx") && name == snapshotName(c)
}

// encodeSnapshot writes the index at sequence c. A node in crcs is stored with the version file that the
// checkpoint wrote for it, with its size and crc32c, and a floor of infinity: that file already holds the cuts and the holes at c.
func (ix *index) encodeSnapshot(c uint64, crcs map[uint64]uint32) []byte {
	var nodes []*node
	for _, n := range ix.nodes {
		if !n.detached {
			nodes = append(nodes, n)
		}
	}
	slices.SortFunc(nodes, func(a, b *node) int { return cmp.Compare(a.unode, b.unode) })
	e := (&enc{}).raw([]byte(snapMagic)).u64(c).u64(ix.next).u32(uint32(len(nodes)))
	for _, n := range nodes {
		version, vsize, vcrc, floor := n.version, n.versionSize, n.versionCRC, n.floor
		if crc, ok := crcs[n.unode]; ok {
			version, vsize, vcrc, floor = versionName(n.unode, c), n.size, crc, infinity
		}
		e.u64(n.unode).u64(n.parent).u8(uint8(n.kind)).u32(n.mode).u64(uint64(n.size)).u64(uint64(n.atime)).u64(uint64(n.mtime)).u64(uint64(n.ctime)).u64(n.fileID).u8(n.have)
		e.str(n.origin).str(n.target).bool(n.opaque).str(version).u64(uint64(vsize)).u32(vcrc).u64(uint64(floor))
		xs := slices.Sorted(maps.Keys(n.xattrs))
		e.u32(uint32(len(xs)))
		for _, x := range xs {
			e.str(x).str(string(n.xattrs[x]))
		}
		names := slices.Sorted(maps.Keys(n.entries))
		e.u32(uint32(len(names)))
		for _, name := range names {
			en := n.entries[name]
			e.str(name).u64(en.unode).u8(uint8(en.kind)).bool(en.whiteout)
		}
	}
	return e.u32(crc32.Checksum(e.b, castagnoli)).b
}

// snapshotOK reports whether b ends with the crc32c of the bytes before it.
func snapshotOK(b []byte) bool {
	n := len(b) - 4
	return n >= len(snapMagic) && slices.Contains([]string{snapMagic, snapMagicV2, snapMagicV1}, string(b[:len(snapMagic)])) &&
		crc32.Checksum(b[:n], castagnoli) == (&dec{b: b[n:]}).u32()
}

// decodeSnapshot rebuilds the index of a snapshot and returns its sequence.
func decodeSnapshot(b []byte, baseSize func(string) (int64, error)) (*index, uint64, error) {
	if !snapshotOK(b) {
		return nil, 0, errBadSnapshot
	}
	version := b[len(snapMagic)-1]
	d := &dec{b: b[len(snapMagic) : len(b)-4]}
	c, next, count := d.u64(), d.u64(), d.u32()
	ix := &index{nodes: map[uint64]*node{}, next: next, baseSize: baseSize}
	for i := uint32(0); i < count && !d.bad; i++ {
		n := &node{cut: infinity}
		n.unode, n.parent, n.kind, n.mode = d.u64(), d.u64(), Kind(d.u8()), d.u32()
		n.size, n.atime, n.mtime = int64(d.u64()), int64(d.u64()), int64(d.u64())
		switch {
		case version >= 3:
			n.ctime, n.fileID, n.have = int64(d.u64()), d.u64(), d.u8()
		case version == 2:
			n.ctime, n.fileID = int64(d.u64()), d.u64()
			n.have = presence(n)
		default:
			n.have = presence(n)
		}
		n.origin, n.target, n.opaque, n.version = d.str(), d.str(), d.bool(), d.str()
		n.versionSize, n.versionCRC, n.floor = int64(d.u64()), d.u32(), int64(d.u64())
		for j, k := d.u32(), uint32(0); k < j && !d.bad; k++ {
			if n.xattrs == nil {
				n.xattrs = map[string][]byte{}
			}
			name := d.str()
			n.xattrs[name] = []byte(d.str())
		}
		if n.kind == KindDir {
			n.entries = map[string]entry{}
		}
		for j, k := d.u32(), uint32(0); k < j && !d.bad; k++ {
			name := d.str()
			if n.entries == nil {
				d.bad = true
				break
			}
			n.entries[name] = entry{unode: d.u64(), kind: Kind(d.u8()), whiteout: d.bool()}
		}
		ix.nodes[n.unode] = n
	}
	if d.bad || len(d.b) != 0 || !ix.consistent() {
		return nil, 0, errBadSnapshot
	}
	return ix, c, nil
}

// consistent reports whether the root is a directory and every entry names a node.
func (ix *index) consistent() bool {
	if r := ix.nodes[RootUnode]; r == nil || r.kind != KindDir {
		return false
	}
	for _, n := range ix.nodes {
		for _, en := range n.entries {
			if !en.whiteout && ix.nodes[en.unode] == nil {
				return false
			}
		}
	}
	return true
}

// presence treats a time that an earlier snapshot holds as recorded when it is not zero.
func presence(n *node) uint8 {
	var have uint8
	for i, t := range []int64{n.atime, n.mtime, n.ctime} {
		if t != 0 {
			have |= 1 << i
		}
	}
	return have
}
