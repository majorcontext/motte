package nfs

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"path"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	billy "github.com/go-git/go-billy/v5"

	"go.majorcontext.com/motte/internal/vfs/merged"
)

// FS shows merged.FS as a billy file system. Every call walks its path from the root, so it keeps no state that a
// restart could lose, and it records the file ID of each path that it shows in the handle table.
//
// A name that starts with ._ is an AppleDouble file, which the macOS client writes for extended attributes. One that
// neither the view nor the base tree holds is a side file: a host file under side, keyed by the file ID of its
// directory, that a lookup by name reaches and that no listing, dirty set or snapshot shows. Any other ._ file is
// ordinary.
//
// ns orders the walk of a path against a rename or a removal: a call walks and acts under the shared lock, and a
// rename or a removal holds it exclusively. No call holds ns across a fetch from the store. Each call first walks its
// path without the lock, which faults in the trees on the way, and then walks it again under the lock from the cache.
// Data I/O acts on the node and holds no lock. A handle names its node by a pin, the file ID that the last name of its
// path carries after a NUL byte; a walk that finds another node at a pinned name answers ESTALE.
type FS struct {
	m        *merged.FS
	tab      *table
	side     string
	uid, gid uint32
	ns       sync.RWMutex
}

var (
	_ billy.Filesystem = (*FS)(nil)
	_ billy.Change     = (*FS)(nil)
)

// pins maps the index of a name in a path to the file ID that the node at that name must have.
type pins map[int]uint64

func splitPinned(p string) ([]string, pins) {
	p = strings.Trim(path.Clean("/"+p), "/")
	if p == "" {
		return nil, nil
	}
	comps := strings.Split(p, "/")
	var pn pins
	for i, c := range comps {
		if name, rest, ok := strings.Cut(c, "\x00"); ok {
			if id, err := strconv.ParseUint(rest, 10, 64); err == nil {
				if pn == nil {
					pn = pins{}
				}
				comps[i], pn[i] = name, id
			}
		}
	}
	return comps, pn
}

// pin marks the last name of comps with the file ID of its node.
func pin(comps []string, id uint64) []string {
	if len(comps) == 0 {
		return nil
	}
	out := slices.Clone(comps)
	out[len(out)-1] += "\x00" + strconv.FormatUint(id, 10)
	return out
}

func pinOK(pn pins, i int, e merged.Entry) bool {
	id, ok := pn[i]
	return !ok || e.FileID == id
}

func join(comps []string) string { return strings.Join(comps, "/") }

func appleDouble(name string) bool { return strings.HasPrefix(name, "._") }

// refuseNew denies a directory or a link at an AppleDouble name that neither the view nor the base tree holds: a side
// file is only ever a regular file.
func (f *FS) refuseNew(d merged.Entry, comps []string) error {
	if !appleDouble(comps[len(comps)-1]) {
		return nil
	}
	e, err := f.m.Lookup(bg(), d.Handle, comps[len(comps)-1])
	if err == nil {
		f.forget(e.Handle)
		return nil
	}
	if !errors.Is(err, syscall.ENOENT) {
		return err
	}
	if ok, err := f.m.InBase(bg(), join(comps)); err != nil || ok {
		return err
	}
	return os.ErrPermission
}

func bg() context.Context { return context.Background() }

// walk returns the entry of comps with its handle held. The root handle needs no forget. A name that pn pins must
// hold the node of that file ID.
func (f *FS) walk(comps []string, pn pins) (merged.Entry, error) {
	cur := merged.RootHandle
	if len(comps) == 0 {
		a, err := f.m.GetAttr(bg(), cur)
		return merged.Entry{Handle: cur, Attr: a}, err
	}
	var e merged.Entry
	for i, c := range comps {
		n, err := f.m.Lookup(bg(), cur, c)
		f.forget(cur)
		if err != nil {
			return merged.Entry{}, err
		}
		if !pinOK(pn, i, n) {
			f.forget(n.Handle)
			return merged.Entry{}, syscall.ESTALE
		}
		e, cur = n, n.Handle
	}
	return e, nil
}

// warm walks comps without the lock, so that the trees on the way come from the store before a call takes the lock.
func (f *FS) warm(comps []string) {
	if e, err := f.walk(comps, nil); err == nil {
		f.forget(e.Handle)
	}
}

// warmDir also lists the directory at comps.
func (f *FS) warmDir(comps []string) {
	if e, err := f.walk(comps, nil); err == nil {
		_, _ = f.m.ReadDir(bg(), e.Handle)
		f.forget(e.Handle)
	}
}

func (f *FS) forget(h merged.Handle) {
	if h != merged.RootHandle {
		f.m.Forget(h)
	}
}

// parent walks to the directory of the last name of comps. create says that the caller makes that name, so refuseNew
// applies.
func (f *FS) parent(comps []string, pn pins, create bool) (merged.Entry, string, error) {
	if len(comps) == 0 {
		return merged.Entry{}, "", syscall.EINVAL
	}
	base := comps[len(comps)-1]
	d, err := f.walk(comps[:len(comps)-1], pn)
	if err != nil {
		return d, base, err
	}
	if create {
		if err := f.refuseNew(d, comps); err != nil {
			f.forget(d.Handle)
			return merged.Entry{}, base, err
		}
	}
	return d, base, nil
}

type info struct {
	name string
	a    merged.Attr
}

func (i info) Name() string { return i.name }
func (i info) Size() int64  { return i.a.Size }
func (i info) Mode() fs.FileMode {
	m := fs.FileMode(i.a.Mode & 0o777)
	switch i.a.Kind {
	case merged.KindDir:
		m |= fs.ModeDir
	case merged.KindSymlink:
		m |= fs.ModeSymlink
	case merged.KindSpecial:
		m |= fs.ModeSocket
	}
	return m
}
func (i info) ModTime() time.Time { return time.Unix(0, i.a.Mtime) }
func (i info) IsDir() bool        { return i.a.Kind == merged.KindDir }
func (i info) Sys() any {
	s := &syscall.Stat_t{Ino: i.a.FileID, Uid: i.a.UID, Gid: i.a.GID}
	s.Nlink = 1
	if i.a.Kind == merged.KindDir {
		s.Nlink = 2
	}
	return s
}

func (f *FS) Stat(name string) (os.FileInfo, error) {
	comps, pn := splitPinned(name)
	f.warm(comps)
	f.ns.RLock()
	defer f.ns.RUnlock()
	e, err := f.walk(comps, pn)
	if errors.Is(err, syscall.ENOENT) {
		if dir, ok, _ := f.sideFound(comps, pn); ok {
			fi, serr := f.sideStat(dir, comps[len(comps)-1])
			if serr == nil {
				f.tab.set(sideID(dir, comps[len(comps)-1]), join(comps))
			}
			return fi, serr
		}
	}
	if err != nil {
		return nil, err
	}
	f.forget(e.Handle)
	f.tab.set(e.FileID, join(comps))
	n := ""
	if len(comps) > 0 {
		n = comps[len(comps)-1]
	}
	return info{n, e.Attr}, nil
}

func (f *FS) Lstat(name string) (os.FileInfo, error) { return f.Stat(name) }

func (f *FS) ReadDir(name string) ([]os.FileInfo, error) {
	comps, pn := splitPinned(name)
	f.warmDir(comps)
	f.ns.RLock()
	defer f.ns.RUnlock()
	d, err := f.walk(comps, pn)
	if err != nil {
		return nil, err
	}
	defer f.forget(d.Handle)
	es, err := f.m.ReadDir(bg(), d.Handle)
	if err != nil {
		return nil, err
	}
	out := make([]os.FileInfo, 0, len(es))
	for _, e := range es {
		f.tab.set(e.FileID, join(append(comps[:len(comps):len(comps)], e.Name)))
		out = append(out, info{e.Name, e.Attr})
	}
	return out, nil
}

func (f *FS) OpenFile(name string, flag int, perm os.FileMode) (billy.File, error) {
	comps, pn := splitPinned(name)
	f.warm(comps)
	if h, ok, err := f.openSide(comps, pn, name, flag, perm); ok || err != nil {
		return h, err
	}
	e, err := f.open(comps, pn, flag, perm)
	if err != nil {
		return nil, err
	}
	if flag&os.O_TRUNC != 0 && e.Kind == merged.KindFile {
		z := int64(0)
		if _, err := f.m.SetAttr(bg(), e.Handle, merged.SetAttr{Size: &z}); err != nil {
			f.forget(e.Handle)
			return nil, err
		}
	}
	return &file{fs: f, h: e.Handle, name: name}, nil
}

func (f *FS) openSide(comps []string, pn pins, name string, flag int, perm os.FileMode) (billy.File, bool, error) {
	f.ns.RLock()
	defer f.ns.RUnlock()
	dir, ok, err := f.sideEntry(comps, pn)
	if !ok || err != nil {
		return nil, false, err
	}
	h, err := f.sideOpen(dir, comps[len(comps)-1], name, flag, perm)
	if err == nil {
		f.tab.set(sideID(dir, comps[len(comps)-1]), join(comps))
	}
	return h, true, err
}

// open finds or creates the node and records its name, under the shared lock. It returns the node with its handle held.
func (f *FS) open(comps []string, pn pins, flag int, perm os.FileMode) (merged.Entry, error) {
	f.ns.RLock()
	defer f.ns.RUnlock()
	d, base, err := f.parent(comps, pn, flag&os.O_CREATE != 0)
	if err != nil {
		return merged.Entry{}, err
	}
	defer f.forget(d.Handle)
	e, err := f.m.Lookup(bg(), d.Handle, base)
	switch {
	case errors.Is(err, syscall.ENOENT) && flag&os.O_CREATE != 0:
		e, err = f.m.Create(bg(), d.Handle, base, uint32(perm.Perm()))
	case err == nil && flag&os.O_CREATE != 0 && flag&os.O_EXCL != 0:
		f.forget(e.Handle)
		return merged.Entry{}, syscall.EEXIST
	}
	if err != nil {
		return merged.Entry{}, err
	}
	if !pinOK(pn, len(comps)-1, e) {
		f.forget(e.Handle)
		return merged.Entry{}, syscall.ESTALE
	}
	f.tab.set(e.FileID, join(comps))
	return e, nil
}

func (f *FS) Create(name string) (billy.File, error) {
	return f.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o666)
}
func (f *FS) Open(name string) (billy.File, error) { return f.OpenFile(name, os.O_RDONLY, 0) }

func (f *FS) Rename(from, to string) error {
	oc, opn := splitPinned(from)
	nc, npn := splitPinned(to)
	f.warm(oc)
	f.warmDir(nc)
	f.ns.Lock()
	defer f.ns.Unlock()
	od, on, err := f.parent(oc, opn, false)
	if err != nil {
		return err
	}
	defer f.forget(od.Handle)
	nd, nn, err := f.parent(nc, npn, false)
	if err != nil {
		return err
	}
	defer f.forget(nd.Handle)
	fromSide, err := f.onSide(od, oc)
	if err != nil {
		return err
	}
	toSide, err := f.onSide(nd, nc)
	if err != nil {
		return err
	}
	switch {
	case fromSide && toSide:
		if err := f.sideMove(od.FileID, on, nd.FileID, nn); err != nil {
			return err
		}
		f.tab.move(join(oc), join(nc))
		return nil
	case fromSide:
		return os.ErrPermission
	case toSide:
		return f.toSide(od, on, nd.FileID, nn, oc)
	}
	if err := f.m.Rename(bg(), od.Handle, on, nd.Handle, nn); err != nil {
		return err
	}
	f.tab.move(join(oc), join(nc))
	return nil
}

// toSide renames a view file to a side name: the bytes move to the side file and the view loses the file, so the
// view never holds an AppleDouble file that the base tree lacks.
func (f *FS) toSide(od merged.Entry, on string, dir uint64, nn string, oc []string) error {
	e, err := f.m.Lookup(bg(), od.Handle, on)
	if err != nil {
		return err
	}
	defer f.forget(e.Handle)
	if e.Kind != merged.KindFile {
		return os.ErrPermission
	}
	h, err := f.sideOpen(dir, nn, nn, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, fs.FileMode(e.Mode&0o777))
	if err != nil {
		return err
	}
	const chunk = 1 << 20
	for off := int64(0); off < e.Size; off += chunk {
		b, err := f.m.Read(bg(), e.Handle, off, chunk)
		if err == nil {
			_, err = h.Write(b)
		}
		if err != nil {
			return errors.Join(err, h.Close())
		}
	}
	if err := h.Close(); err != nil {
		return err
	}
	if err := f.m.Unlink(bg(), od.Handle, on); err != nil {
		return err
	}
	f.tab.del(join(oc))
	return nil
}

func (f *FS) Remove(name string) error {
	comps, pn := splitPinned(name)
	f.warmDir(comps)
	f.ns.Lock()
	defer f.ns.Unlock()
	d, base, err := f.parent(comps, pn, false)
	if err != nil {
		return err
	}
	defer f.forget(d.Handle)
	if side, err := f.onSide(d, comps); side || err != nil {
		if err != nil {
			return err
		}
		if id, pinned := pn[len(comps)-1]; pinned && id != sideID(d.FileID, base) {
			return syscall.ESTALE
		}
		if err := os.Remove(f.sidePath(d.FileID, base)); err != nil {
			return err
		}
		f.tab.del(join(comps))
		return nil
	}
	e, err := f.m.Lookup(bg(), d.Handle, base)
	if err != nil {
		return err
	}
	f.forget(e.Handle)
	if e.Kind == merged.KindDir {
		err = f.m.Rmdir(bg(), d.Handle, base)
	} else {
		err = f.m.Unlink(bg(), d.Handle, base)
	}
	if err != nil {
		return err
	}
	f.tab.del(join(comps))
	if e.Kind == merged.KindDir {
		return f.sideDrop(e.FileID)
	}
	if err := os.Remove(f.sidePath(d.FileID, "._"+base)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}

func (f *FS) Join(elem ...string) string { return path.Join(elem...) }

func (f *FS) MkdirAll(name string, perm os.FileMode) error {
	comps, pn := splitPinned(name)
	f.warm(comps)
	f.ns.RLock()
	defer f.ns.RUnlock()
	cur := merged.RootHandle
	for i, c := range comps {
		e, err := f.m.Lookup(bg(), cur, c)
		if errors.Is(err, syscall.ENOENT) {
			if appleDouble(c) {
				if ok, berr := f.m.InBase(bg(), join(comps[:i+1])); berr != nil || !ok {
					f.forget(cur)
					if berr == nil {
						berr = os.ErrPermission
					}
					return berr
				}
			}
			e, err = f.m.Mkdir(bg(), cur, c, uint32(perm.Perm()))
		}
		f.forget(cur)
		if err != nil {
			return err
		}
		if !pinOK(pn, i, e) {
			f.forget(e.Handle)
			return syscall.ESTALE
		}
		cur = e.Handle
		f.tab.set(e.FileID, join(comps[:i+1]))
	}
	f.forget(cur)
	return nil
}

func (f *FS) Symlink(target, link string) error {
	comps, pn := splitPinned(link)
	f.warm(comps)
	f.ns.RLock()
	defer f.ns.RUnlock()
	d, base, err := f.parent(comps, pn, true)
	if err != nil {
		return err
	}
	defer f.forget(d.Handle)
	e, err := f.m.Symlink(bg(), d.Handle, base, target)
	if err != nil {
		return err
	}
	f.forget(e.Handle)
	f.tab.set(e.FileID, join(comps))
	return nil
}

// node finds the node at name and holds its handle. The caller acts on the handle without the lock.
func (f *FS) node(name string) (merged.Entry, error) {
	comps, pn := splitPinned(name)
	f.warm(comps)
	f.ns.RLock()
	defer f.ns.RUnlock()
	return f.walk(comps, pn)
}

func (f *FS) Readlink(link string) (string, error) {
	e, err := f.node(link)
	if err != nil {
		return "", err
	}
	defer f.forget(e.Handle)
	return f.m.ReadLink(bg(), e.Handle)
}

func (f *FS) TempFile(string, string) (billy.File, error) { return nil, billy.ErrNotSupported }
func (f *FS) Chroot(string) (billy.Filesystem, error)     { return nil, billy.ErrNotSupported }
func (f *FS) Root() string                                { return "/" }
func (f *FS) Capabilities() billy.Capability {
	return billy.ReadCapability | billy.WriteCapability | billy.ReadAndWriteCapability | billy.SeekCapability | billy.TruncateCapability
}

// sideAt returns the host path of the side file at name, when name is one.
func (f *FS) sideAt(name string) (string, bool, error) {
	comps, pn := splitPinned(name)
	f.ns.RLock()
	defer f.ns.RUnlock()
	dir, ok, err := f.sideFound(comps, pn)
	if !ok || err != nil {
		return "", false, err
	}
	return f.sidePath(dir, comps[len(comps)-1]), true, nil
}

func (f *FS) set(name string, a merged.SetAttr) error {
	e, err := f.node(name)
	if errors.Is(err, syscall.ENOENT) {
		if p, ok, serr := f.sideAt(name); ok || serr != nil {
			if serr != nil {
				return serr
			}
			if a.Mode != nil {
				return os.Chmod(p, fs.FileMode(*a.Mode))
			}
			return nil
		}
	}
	if err != nil {
		return err
	}
	defer f.forget(e.Handle)
	_, err = f.m.SetAttr(bg(), e.Handle, a)
	return err
}

func (f *FS) Chmod(name string, mode os.FileMode) error {
	m := uint32(mode.Perm())
	return f.set(name, merged.SetAttr{Mode: &m})
}
func (f *FS) Lchown(string, int, int) error { return syscall.EPERM }
func (f *FS) Chown(string, int, int) error  { return syscall.EPERM }

// Chtimes keeps no access time. The client flushes an access time with a call that also names the modification time
// that the file already has, so a call that sets nothing new changes nothing and does not dirty a file that was read.
func (f *FS) Chtimes(name string, _, mtime time.Time) error {
	if mtime.IsZero() {
		return nil
	}
	e, err := f.node(name)
	if errors.Is(err, syscall.ENOENT) {
		if p, ok, serr := f.sideAt(name); ok || serr != nil {
			if serr != nil {
				return serr
			}
			return os.Chtimes(p, mtime, mtime)
		}
	}
	if err != nil {
		return err
	}
	defer f.forget(e.Handle)
	n := mtime.UnixNano()
	if e.Mtime == n {
		return nil
	}
	_, err = f.m.SetAttr(bg(), e.Handle, merged.SetAttr{Mtime: &n})
	return err
}

type file struct {
	fs   *FS
	h    merged.Handle
	name string
	pos  int64
}

func (f *file) Name() string { return f.name }

func (f *file) ReadAt(p []byte, off int64) (int, error) {
	b, err := f.fs.m.Read(bg(), f.h, off, len(p))
	n := copy(p, b)
	if err == nil && n < len(p) {
		err = io.EOF
	}
	return n, err
}

func (f *file) Read(p []byte) (int, error) {
	n, err := f.ReadAt(p, f.pos)
	f.pos += int64(n)
	return n, err
}

func (f *file) Write(p []byte) (int, error) {
	n, err := f.fs.m.Write(bg(), f.h, f.pos, p)
	f.pos += int64(n)
	return n, err
}

func (f *file) Seek(off int64, whence int) (int64, error) {
	switch whence {
	case io.SeekStart:
		f.pos = off
	case io.SeekCurrent:
		f.pos += off
	case io.SeekEnd:
		a, err := f.fs.m.GetAttr(bg(), f.h)
		if err != nil {
			return 0, err
		}
		f.pos = a.Size + off
	}
	return f.pos, nil
}

func (f *file) Close() error  { f.fs.forget(f.h); return nil }
func (f *file) Lock() error   { return nil }
func (f *file) Unlock() error { return nil }
func (f *file) Truncate(size int64) error {
	_, err := f.fs.m.SetAttr(bg(), f.h, merged.SetAttr{Size: &size})
	return err
}

// handleID returns the file ID that a path shows, recording it.
func (f *FS) handleID(comps []string) (uint64, bool) {
	comps, _ = splitPinned(join(comps))
	f.warm(comps)
	f.ns.RLock()
	defer f.ns.RUnlock()
	key := join(comps)
	if id, ok := f.tab.id(key); ok {
		return id, true
	}
	e, err := f.walk(comps, nil)
	if errors.Is(err, syscall.ENOENT) {
		if dir, ok, _ := f.sideFound(comps, nil); ok {
			id := sideID(dir, comps[len(comps)-1])
			f.tab.set(id, key)
			return id, true
		}
	}
	if err != nil {
		return 0, false
	}
	f.forget(e.Handle)
	f.tab.set(e.FileID, key)
	return e.FileID, true
}

// resolve returns the path that a file ID names now, with its last name pinned to the file ID, or false when the node
// at that path is another one.
func (f *FS) resolve(id uint64) ([]string, bool) {
	if p, ok := f.tab.path(id); ok {
		comps, _ := splitPinned(p)
		f.warm(comps)
	}
	f.ns.RLock()
	defer f.ns.RUnlock()
	p, ok := f.tab.path(id)
	if !ok {
		return nil, false
	}
	comps, _ := splitPinned(p)
	if isSideID(id) {
		dir, ok, _ := f.sideFound(comps, nil)
		return pin(comps, id), ok && sideID(dir, comps[len(comps)-1]) == id
	}
	e, err := f.walk(comps, nil)
	if err != nil {
		return nil, false
	}
	f.forget(e.Handle)
	return pin(comps, id), e.FileID == id
}
