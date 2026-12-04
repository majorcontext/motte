package fskit

import (
	"slices"
	"syscall"

	"github.com/majorcontext/motte/fskitwire"
	"github.com/majorcontext/motte/internal/vfs/merged"
)

var dataOps = []string{fskitwire.OpOpen, fskitwire.OpClose, fskitwire.OpRead, fskitwire.OpWrite, fskitwire.OpXattrGet,
	fskitwire.OpXattrSet, fskitwire.OpXattrList}

// data runs the ops that carry a body, the xattr ops, open and close.
func (c *conn) data(req fskitwire.Request, body []byte) (any, []byte) {
	if !slices.Contains(dataOps, req.Op) {
		return fail(req.ID, fskitwire.ENOTSUP, "unknown op "+req.Op), nil
	}
	if _, err := c.own(req.Node); err != nil {
		return failure(req.ID, err), nil
	}
	h, fs := merged.Handle(req.Node), c.s.fs
	switch req.Op {
	case fskitwire.OpOpen:
		return ack(req.ID, fs.Open(c.ctx, h, int(valueOf(req.Flags)))), nil
	case fskitwire.OpClose:
		return ack(req.ID, fs.Close(h)), nil
	case fskitwire.OpRead:
		if req.Length < 0 || req.Length > fskitwire.MaxBody {
			return failure(req.ID, syscall.EINVAL), nil
		}
		b, err := fs.Read(c.ctx, h, req.Offset, req.Length)
		if err != nil {
			return failure(req.ID, err), nil
		}
		return fskitwire.Answer{ID: req.ID}, b
	case fskitwire.OpWrite:
		n, err := fs.Write(c.ctx, h, req.Offset, body)
		if err != nil {
			return failure(req.ID, err), nil
		}
		return fskitwire.WriteAnswer{ID: req.ID, N: n}, nil
	case fskitwire.OpXattrGet:
		v, err := fs.GetXattr(c.ctx, h, string(req.Name))
		if err != nil {
			return failure(req.ID, err), nil
		}
		return fskitwire.Answer{ID: req.ID}, v
	case fskitwire.OpXattrSet:
		if req.Delete {
			return ack(req.ID, fs.RemoveXattr(c.ctx, h, string(req.Name))), nil
		}
		return ack(req.ID, fs.SetXattr(c.ctx, h, string(req.Name), body)), nil
	case fskitwire.OpXattrList:
		names, err := fs.ListXattr(c.ctx, h)
		if err != nil {
			return failure(req.ID, err), nil
		}
		out := fskitwire.NamesAnswer{ID: req.ID, Names: [][]byte{}}
		for _, n := range names {
			out.Names = append(out.Names, []byte(n))
		}
		return out, nil
	}
	return fail(req.ID, fskitwire.ENOTSUP, "unknown op "+req.Op), nil
}

func valueOf(p *uint32) uint32 {
	if p == nil {
		return 0
	}
	return *p
}
