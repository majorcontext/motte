package merged

import (
	"context"
	"fmt"
	"go.majorcontext.com/motte/internal/vfs/tel"
	"io/fs"
	"strings"

	"go.majorcontext.com/motte/internal/vfs/ctl"
	"go.majorcontext.com/motte/internal/vfs/lower"
	"go.majorcontext.com/motte/internal/vfs/upperdir"
	"go.majorcontext.com/motte/internal/vfs/upperstore"
)

// token is the change token: the journal sequence behind the boot ID that the caller names.
type token uint64

func (t token) String(boot string) string { return fmt.Sprintf("%s:%d", boot, uint64(t)) }

func (f *FS) BaseTree() string { return f.v.BaseTree() }

// InBase reports whether the base tree holds a node at path, as the merged path of the view, whatever the view shows.
func (f *FS) InBase(ctx context.Context, path string) (bool, error) {
	_, ok, err := f.v.UpperBase().Lookup(ctx, path)
	return ok, err
}

func (f *FS) Stats() ctl.Stats { return f.v.Stats() }

func (f *FS) CallStats() *tel.CallStats { return f.v.CallStats() }

func (f *FS) Token(_ []string) (ctl.Token, error) { return token(f.st.Seq()), nil }

type scanMemo struct {
	seq uint64
	es  []upperdir.Entry
}

// scan runs upperdir.Scan over a snapshot of the index. The result is kept for the last sequence, so repeated
// calls at one token cost nothing.
func (f *FS) scan(ctx context.Context) (*upperstore.Snapshot, []upperdir.Entry, error) {
	snap := f.st.Snapshot()
	f.memoMu.Lock()
	m := f.memo
	f.memoMu.Unlock()
	if m != nil && m.seq == snap.Seq {
		return snap, m.es, nil
	}
	es, err := upperdir.Scan(ctx, snapFS{f: f, s: snap}, "", f.v.UpperBase(), nil)
	if err != nil {
		return nil, nil, err
	}
	f.memoMu.Lock()
	f.memo = &scanMemo{snap.Seq, es}
	f.memoMu.Unlock()
	return snap, es, nil
}

// Dirty lists the paths that the merged view changes against the base tree.
func (f *FS) Dirty(ctx context.Context, _ []string) ([]ctl.DirtyEntry, ctl.Token, error) {
	snap, es, err := f.scan(ctx)
	if err != nil {
		return nil, nil, err
	}
	return lower.DirtyFromUpper(es), token(snap.Seq), nil
}

// optimisticPasses is the number of passes of Changes that run beside the writers before one holds them off.
const optimisticPasses = 3

// Changes lists the files that differ from the base tree, hashing the logical view of each file that the base
// also has. A write that lands while it hashes starts it again. After a few tries one pass holds the writers
// off, so the call always completes and the bytes and the token come from one sequence.
func (f *FS) Changes(ctx context.Context) ([]ctl.ChangeEntry, ctl.Token, error) {
	for range optimisticPasses {
		cs, seq, err := f.changesPass(ctx, PointHashing)
		if err != nil {
			return nil, nil, err
		}
		if f.st.Seq() == seq {
			return cs, token(seq), nil
		}
	}
	f.gate.Lock()
	defer f.gate.Unlock()
	cs, seq, err := f.changesPass(ctx, PointHeld)
	if err != nil {
		return nil, nil, err
	}
	return cs, token(seq), nil
}

func (f *FS) changesPass(ctx context.Context, p Point) ([]ctl.ChangeEntry, uint64, error) {
	snap, es, err := f.scan(ctx)
	if err != nil {
		return nil, 0, err
	}
	f.at(p)
	cs, err := f.v.ChangesOf(ctx, es, snapFS{f: f, s: snap})
	return cs, snap.Seq, err
}

// snapFS is the upper directory that the index shows to upperdir.Scan: the rules of overlayfs with
// redirect_dir and metacopy.
type snapFS struct {
	f *FS
	s *upperstore.Snapshot
}

type snapDir struct {
	v     snapFS
	unode uint64
	path  string
}

func (v snapFS) Open(p string) (upperdir.Dir, error) {
	d := snapDir{v: v, unode: upperstore.RootUnode}
	if p == "" {
		return d, nil
	}
	for _, name := range strings.Split(p, "/") {
		var err error
		if d, err = d.child(name); err != nil {
			return nil, err
		}
	}
	return d, nil
}

func (d snapDir) child(name string) (snapDir, error) {
	e, ok := d.v.s.Entry(d.unode, name)
	if !ok || e.Whiteout || e.Kind != upperstore.KindDir {
		return snapDir{}, fs.ErrNotExist
	}
	p := name
	if d.path != "" {
		p = d.path + "/" + name
	}
	return snapDir{v: d.v, unode: e.Unode, path: p}, nil
}

func (d snapDir) dirent(e upperstore.DirEntry) upperdir.Dirent {
	out := upperdir.Dirent{Name: e.Name, Ino: e.Unode}
	if e.Whiteout {
		out.Mode, out.Whiteout = fs.ModeDevice|fs.ModeCharDevice, true
		return out
	}
	a, _ := d.v.s.Attr(e.Unode)
	perm := fs.FileMode(a.Mode & 0o777)
	switch e.Kind {
	case upperstore.KindDir:
		out.Mode = fs.ModeDir | perm
	case upperstore.KindSymlink:
		out.Mode = fs.ModeSymlink | 0o777
	case upperstore.KindSpecial:
		out.Mode = fs.ModeNamedPipe | perm
	default:
		out.Mode, out.Size = perm, a.Size
	}
	return out
}

func (d snapDir) Entries() ([]upperdir.Dirent, error) {
	es := d.v.s.Entries(d.unode)
	out := make([]upperdir.Dirent, len(es))
	for i, e := range es {
		out[i] = d.dirent(e)
	}
	return out, nil
}

func (d snapDir) Stat() (upperdir.Dirent, error) {
	a, _ := d.v.s.Attr(d.unode)
	return upperdir.Dirent{Mode: fs.ModeDir | fs.FileMode(a.Mode&0o777), Ino: d.unode}, nil
}

func (d snapDir) Lstat(name string) (upperdir.Dirent, error) {
	e, ok := d.v.s.Entry(d.unode, name)
	if !ok {
		return upperdir.Dirent{}, fs.ErrNotExist
	}
	return d.dirent(e), nil
}

func (d snapDir) Open(name string) (upperdir.Dir, error) { return d.child(name) }

func (d snapDir) Close() error { return nil }

// Attr answers the overlay markers of the directory. A directory with no origin never merges the base, which
// the scan reads as opaque, and any other names its origin, because the view merges it also where the mount now leaves
// the origin out. The root has no marker.
func (d snapDir) Attr(attr string) (string, bool, error) {
	a, ok := d.v.s.Attr(d.unode)
	if !ok || d.unode == upperstore.RootUnode {
		return "", false, nil
	}
	switch attr {
	case upperdir.XattrOpaque:
		if a.Opaque || a.Origin == "" {
			return "y", true, nil
		}
	case upperdir.XattrRedirect:
		return "/" + a.Origin, a.Origin != "", nil
	}
	return "", false, nil
}

// Xattr answers the markers of a file whose content is a base blob.
func (d snapDir) Xattr(name, attr string) (string, bool, error) {
	e, ok := d.v.s.Entry(d.unode, name)
	if !ok || e.Whiteout {
		return "", false, fs.ErrNotExist
	}
	a, _ := d.v.s.Attr(e.Unode)
	if e.Kind != upperstore.KindFile || a.Origin == "" || a.Copied {
		return "", false, nil
	}
	switch attr {
	case upperdir.XattrMetacopy:
		return "", true, nil
	case upperdir.XattrRedirect:
		return "/" + a.Origin, true, nil
	}
	return "", false, nil
}

type snapFile struct {
	d    snapDir
	name string
}

func (f snapFile) Attr(attr string) (string, bool, error) { return f.d.Xattr(f.name, attr) }
func (f snapFile) Stat() (upperdir.Dirent, error)         { return f.d.Lstat(f.name) }
func (f snapFile) Close() error                           { return nil }

func (d snapDir) OpenAttrs(name string) (upperdir.FileAttrs, error) {
	if e, ok := d.v.s.Entry(d.unode, name); !ok || e.Whiteout || e.Kind != upperstore.KindFile {
		return nil, fs.ErrNotExist
	}
	return snapFile{d, name}, nil
}

// Read returns the logical bytes of a file, as a read of the whole file does, when they fit in limit.
func (d snapDir) Read(name string, limit int64) (upperdir.Blob, error) {
	e, ok := d.v.s.Entry(d.unode, name)
	if !ok || e.Whiteout {
		return upperdir.Blob{}, fs.ErrNotExist
	}
	a, _ := d.v.s.Attr(e.Unode)
	mode := d.dirent(e).Mode
	switch e.Kind {
	case upperstore.KindSymlink:
		return upperdir.Blob{Mode: mode, Size: int64(len(a.Target)), Data: []byte(a.Target), HasData: true, Read: int64(len(a.Target))}, nil
	case upperstore.KindFile:
	default:
		return upperdir.Blob{}, fs.ErrNotExist
	}
	if a.Size > limit {
		return upperdir.Blob{Mode: mode, Size: a.Size}, nil
	}
	b, err := d.v.f.st.Read(e.Unode, 0, int(a.Size))
	if err != nil {
		return upperdir.Blob{}, errno(err)
	}
	return upperdir.Blob{Mode: mode, Size: int64(len(b)), Data: b, HasData: true, Read: int64(len(b))}, nil
}
