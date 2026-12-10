// Package nodeid maps FUSE node ids to positions in a tree and back, with an append-only log of the positions that
// a connection has issued.
package nodeid

import (
	"errors"
	"fmt"
)

// ID is the node id that the kernel holds for a file system object. Zero is invalid and one is the root.
type ID uint64

const (
	Root ID = 1

	RootSlot uint64 = 1

	indexBits = 24
	// MaxIndex is the largest entry index of a directory: the all-ones index is reserved.
	MaxIndex = 1<<indexBits - 2
	// MaxSlot is the largest directory slot.
	MaxSlot = 1<<38 - 1
)

var ErrInvalid = errors.New("nodeid: invalid node id")

// Ref is the position an ID stands for. A directory has Dir set and its Slot. Any other object is the entry Index of
// the directory with slot Parent.
type Ref struct {
	Dir    bool
	Slot   uint64
	Parent uint64
	Index  uint32
}

// DirID returns the id of the directory with slot s. The root has slot RootSlot and id Root.
func DirID(slot uint64) (ID, error) {
	switch {
	case slot == RootSlot:
		return Root, nil
	case slot < 2 || slot > MaxSlot:
		return 0, fmt.Errorf("%w: directory slot %d", ErrInvalid, slot)
	}
	return ID(slot << 1), nil
}

// EntryID returns the id of the object at entry index idx of the directory with slot parent.
func EntryID(parent uint64, idx uint32) (ID, error) {
	if parent < RootSlot || parent > MaxSlot || idx > MaxIndex {
		return 0, fmt.Errorf("%w: entry %d of directory %d", ErrInvalid, idx, parent)
	}
	return ID((parent<<indexBits|uint64(idx))<<1 | 1), nil
}

// Decode returns the position of id. It refuses an id that no encoder produces.
func Decode(id ID) (Ref, error) {
	switch {
	case id == 0:
		return Ref{}, fmt.Errorf("%w: zero", ErrInvalid)
	case id == Root:
		return Ref{Dir: true, Slot: RootSlot}, nil
	case id&1 == 0:
		s := uint64(id) >> 1
		if s < 2 || s > MaxSlot {
			return Ref{}, fmt.Errorf("%w: %d", ErrInvalid, id)
		}
		return Ref{Dir: true, Slot: s}, nil
	}
	v := uint64(id) >> 1
	p, i := v>>indexBits, v&(1<<indexBits-1)
	if p < RootSlot || p > MaxSlot || i > MaxIndex {
		return Ref{}, fmt.Errorf("%w: %d", ErrInvalid, id)
	}
	return Ref{Parent: p, Index: uint32(i)}, nil
}
