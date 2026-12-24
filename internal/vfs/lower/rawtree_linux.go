//go:build linux

package lower

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"time"

	"github.com/hanwen/go-fuse/v2/fuse"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/nodeid"
)

const (
	// TreeShift is where the number of a tree starts in a node id of a mount of several trees. The id of the raw bridge
	// is below it.
	TreeShift = 51
	// MaxTrees is the largest number of a tree.
	MaxTrees = 1<<(64-TreeShift) - 1
	// maxTreeSlot is the largest directory slot whose entries have an id below TreeShift.
	maxTreeSlot = 1<<(TreeShift-25) - 1
	// MaxTreeState bounds the state of one tree and of a mount: a takeover carries no larger one.
	MaxTreeState = maxHandoffBlob
)

func (b *rawFS) fits(id nodeid.ID) bool { return b.tag == 0 || uint64(id)>>TreeShift == 0 }

// TreeBridge is the raw bridge of a tree that is one of several in a mount. The caller removes the number of the tree
// from the node id of a request before it passes the request on; the bridge puts it into every id that it gives out.
type TreeBridge struct{ *rawFS }

// NewTreeBridge returns the bridge of the tree of v with the number n, from 1 to MaxTrees. With a state it continues the
// bridge that the state was taken from, and refuses the state of another tree.
func (v *VFS) NewTreeBridge(n uint64, ttl time.Duration, s *TreeState) (*TreeBridge, error) {
	if n == 0 || n > MaxTrees {
		return nil, fmt.Errorf("vfs: the tree number %d is not from 1 to %d", n, MaxTrees)
	}
	b := newRawFS(v, ttl, nil)
	b.tag = n << TreeShift
	if s != nil {
		if s.h.Base != [20]byte(v.base) {
			return nil, fmt.Errorf("%w: the node ids belong to the tree %s, not %s", ErrHandoffState, gitpack.SHA(s.h.Base), v.base)
		}
		if err := b.restore(s.h, s.tbl, nil); err != nil {
			return nil, err
		}
	}
	return &TreeBridge{b}, nil
}

// Root fills the entry of the root of the tree.
func (b *TreeBridge) Root(out *fuse.EntryOut) {
	b.fillEntry(nodeid.Root, "", &view{isDir: true, baseTree: b.v.rootTree}, out)
}

// TreeState is what a new process needs to continue a TreeBridge: the node table and the open files.
type TreeState struct {
	h   *handoffState
	tbl *nodeid.Table
}

// State returns the state of the bridge. The caller has drained the server.
func (b *TreeBridge) State() *TreeState {
	s := &TreeState{h: &handoffState{Base: [20]byte(b.v.base), Records: uint64(b.tbl.Len())}, tbl: b.tbl}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.handles(s.h)
	return s
}

// Release forgets an open file that the kernel released before the tree was opened again.
func (s *TreeState) Release(fh, id uint64) {
	for i, f := range s.h.Files {
		if f.Fh == fh && f.ID == id {
			s.h.Files = append(s.h.Files[:i:i], s.h.Files[i+1:]...)
			return
		}
	}
}

// ctxStride is how many directories of a table a takeover handles between two looks at its deadline.
const ctxStride = 4096

// Marshal returns the bytes that ParseTreeState reads, or the cause of ctx when it ends first.
func (s *TreeState) Marshal(ctx context.Context) ([]byte, error) {
	head, err := s.h.marshal()
	if err != nil {
		return nil, err
	}
	b := append(binary.AppendUvarint(nil, uint64(len(head))), head...)
	for slot := uint64(2); slot < s.h.Records+2; slot++ {
		if slot%ctxStride == 0 && ctx.Err() != nil {
			return nil, context.Cause(ctx)
		}
		k, _ := s.tbl.Lookup(slot)
		b = binary.AppendUvarint(binary.AppendUvarint(b, k.Parent), uint64(k.Index))
		if len(b) > MaxTreeState {
			return nil, fmt.Errorf("%w: %d directories", ErrHandoffTooLarge, s.h.Records)
		}
	}
	return b, nil
}

// ParseTreeState reads the state of a tree and checks the table and the handles, so that a bad one is refused before
// the tree is opened. It stops with the cause of ctx when ctx ends.
func ParseTreeState(ctx context.Context, p []byte) (*TreeState, error) {
	r := &blobReader{b: p}
	head := r.bytes(r.uvarint())
	if r.err != nil {
		return nil, r.err
	}
	h, err := parseHandoffState(head)
	if err != nil {
		return nil, err
	}
	if h.Records > uint64(len(r.b)/2) || h.Records >= maxTreeSlot {
		return nil, fmt.Errorf("%w: %d directories", ErrHandoffState, h.Records)
	}
	keys := make([]nodeid.Key, h.Records)
	for i := range keys {
		if i%ctxStride == 0 && ctx.Err() != nil {
			return nil, context.Cause(ctx)
		}
		parent, idx := r.uvarint(), r.uvarint()
		if idx > nodeid.MaxIndex {
			return nil, fmt.Errorf("%w: entry index %d", ErrHandoffState, idx)
		}
		keys[i] = nodeid.Key{Parent: parent, Index: uint32(idx)}
	}
	if r.err != nil || len(r.b) != 0 {
		return nil, fmt.Errorf("%w: the node table is truncated or has trailing bytes", ErrHandoffState)
	}
	tbl := nodeid.NewTable(nil)
	if err := tbl.Slots(keys, make([]uint64, len(keys))); err != nil {
		return nil, errors.Join(ErrHandoffState, err)
	}
	if uint64(tbl.Len()) != h.Records {
		return nil, fmt.Errorf("%w: the node table repeats a directory", ErrHandoffState)
	}
	if err := h.checkFiles(tbl); err != nil {
		return nil, err
	}
	return &TreeState{h: h, tbl: tbl}, nil
}
