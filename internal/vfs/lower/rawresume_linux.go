//go:build linux

package lower

import (
	"context"
	"errors"
	"time"

	"go.majorcontext.com/motte/internal/vfs/nodeid"
)

// rawHandoff is what a bridge gives to the one that takes its connection over: the identity and the committed end of
// the node log, and the incarnation that the next bridge continues from.
type rawHandoff struct {
	Header      nodeid.Header
	Boundary    int64
	Incarnation uint32
}

// release ends this bridge after its server drained: it closes the blob handles that it holds, and gives the node log
// up without cutting it, so that a later close of the VFS cannot erase an id that the next bridge issues. The caller
// stops all requests before it calls release. The kernel keeps its handle numbers; the next bridge answers them from
// the node.
func (b *rawFS) release(ctx context.Context) (rawHandoff, error) {
	if b.fileLog == nil {
		return rawHandoff{}, errors.New("lower: the bridge has no node log to hand over")
	}
	b.mu.Lock()
	files := b.files
	b.files = map[uint64]*openFile{}
	b.dirHandles = map[uint64]*dirHandle{}
	b.mu.Unlock()
	for _, f := range files {
		f.h.Release(ctx)
	}
	boundary, err := b.fileLog.Release()
	if err != nil {
		return rawHandoff{}, err
	}
	return rawHandoff{Header: b.hdr, Boundary: boundary, Incarnation: b.inc}, nil
}

// resumeRaw builds the bridge that continues the connection of a released one: the table comes from the node log up to
// the boundary, the log is adopted, the directories are rebuilt when an id first arrives, and handles are numbered
// from the next incarnation.
func (v *VFS) resumeRaw(path string, ttl time.Duration, h rawHandoff) (*rawFS, error) {
	if h.Header.Salt != v.cfg.InodeSalt || h.Header.Base != [20]byte(v.base) {
		return nil, errors.New("lower: the node log belongs to another tree")
	}
	if h.Incarnation == 0 || h.Incarnation >= 1<<24 {
		return nil, errors.New("lower: incarnation out of range")
	}
	l, tbl, err := nodeid.OpenFileLog(path, h.Header, h.Boundary)
	if err != nil {
		return nil, err
	}
	b := newRawFSOn(v, ttl, tbl, h.Incarnation+1)
	b.fileLog, b.hdr = l, h.Header
	v.nodeLog = l
	return b, nil
}
