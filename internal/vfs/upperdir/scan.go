package upperdir

import (
	"context"
	"io/fs"
	"sort"
	"strings"
	"time"
)

// dirCtx describes how a merged directory relates to the base tree.
type dirCtx struct {
	origin    string // the base directory that the kernel merges below this one
	hasOrigin bool
	plain     bool // the origin is this path and the base keeps it, so unlisted base entries stay unchanged
}

type scanner struct {
	ctx  context.Context
	base BaseTree
	skip Skip
	out  []Entry
	tok  Token
	torn bool
	// statCtime is the change time of the descriptor stat of the last readMarks, and zero when that stat
	// did not happen: an entry carries a time only from that stat.
	statCtime int64
	// stamps holds the stamp of every upper entry that the scan counts, when the caller asks for them. It is nil
	// after MaxStateEntries entries, so a large upper directory costs no more than the walk.
	stamps map[string]Stamp
}

func (s *scanner) count(p string, e Dirent) {
	s.tok.add(e)
	if len(s.stamps) >= MaxStateEntries {
		s.stamps = nil
	}
	if s.stamps != nil {
		s.stamps[p] = Stamp{Ino: e.Ino, Ctime: e.Ctime, Size: e.Size, Mode: e.Mode, Whiteout: e.Whiteout}
	}
}

// Scan lists the paths of the merged view that differ from the base tree, sorted by path. root is the
// upper directory in fsys.
func Scan(ctx context.Context, fsys FS, root string, base BaseTree, skip Skip) ([]Entry, error) {
	es, _, err := walkScan(ctx, fsys, root, base, skip, false)
	return es, err
}

// Stamp is what the scan read of one upper entry: the fields of its token, its mode and whether it is a
// whiteout.
type Stamp struct {
	Ino      uint64
	Ctime    int64
	Size     int64
	Mode     fs.FileMode
	Whiteout bool
}

// Walk is the result of one scan: the dirty entries, the token of the entries that the scan read, and, when
// asked, the stamp of each upper entry by merged path.
type Walk struct {
	Entries []Entry
	Token   Token
	Stamps  map[string]Stamp
}

// ScanPrint is Scan that also returns the fingerprint of the entries that it read. The token is unsettled
// when the scan found an entry gone that it had listed. now is the start of the walk, as for Fingerprint.
func ScanPrint(ctx context.Context, fsys FS, root string, base BaseTree, now time.Time, skip Skip) ([]Entry, Token, error) {
	w, err := scanWalk(ctx, fsys, root, base, now, skip, false)
	return w.Entries, w.Token, err
}

func scanWalk(ctx context.Context, fsys FS, root string, base BaseTree, now time.Time, skip Skip, stamps bool) (Walk, error) {
	es, s, err := walkScan(ctx, fsys, root, base, skip, stamps)
	if err != nil {
		return Walk{}, err
	}
	w := Walk{Entries: es, Stamps: s.stamps}
	if s.torn {
		w.Token = unsettledToken(s.tok.Entries)
	} else {
		w.Token = s.tok.settle(now)
	}
	return w, nil
}

// walkScan marks the scan torn when an entry that it had listed or opened is gone when it reads it again, so
// the list may show a state that no token shows.
func walkScan(ctx context.Context, fsys FS, root string, base BaseTree, skip Skip, stamps bool) ([]Entry, *scanner, error) {
	d, err := fsys.Open(root)
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = d.Close() }()
	st, err := d.Stat()
	if err != nil {
		return nil, nil, err
	}
	s := &scanner{ctx: ctx, base: base, skip: skip, tok: Token{Ctime: st.Ctime, SkipID: skip.id()}}
	if stamps {
		s.stamps = map[string]Stamp{}
	}
	if _, err := s.dir(d, "", dirCtx{hasOrigin: true, plain: true}); err != nil {
		return nil, nil, err
	}
	sort.Slice(s.out, func(i, j int) bool { return s.out[i].Path < s.out[j].Path })
	return s.out, s, nil
}

// dir walks the open upper directory d of the merged path m and returns how many entries the merged
// directory has.
func (s *scanner) dir(d Dir, m string, c dirCtx) (int, error) {
	ents, err := d.Entries()
	if err != nil {
		if notExist(err) {
			s.torn = true
			return 0, nil
		}
		return 0, err
	}
	sort.Slice(ents, func(i, j int) bool { return ents[i].Name < ents[j].Name })
	shadow := make(map[string]bool, len(ents))
	n := 0
	for _, e := range ents {
		shadow[e.Name] = true
		if reserved(m, e.Name) {
			continue
		}
		p := join(m, e.Name)
		switch {
		case e.Whiteout:
			s.count(p, e)
			err = s.whiteout(p, c)
		case e.Mode.IsDir() && s.skip.has(p):
			s.count(p, e)
			n++
		case e.Mode.IsDir():
			n++
			err = s.child(d, p, e, c)
		case e.Mode.IsRegular() || e.Mode&fs.ModeSymlink != 0:
			n++
			err = s.leaf(d, p, e, c)
		default:
			s.count(p, e)
			err = s.whiteout(p, c)
		}
		if err != nil {
			return 0, err
		}
	}
	if !c.hasOrigin || c.plain {
		return n, nil
	}
	be, err := s.base.List(s.ctx, c.origin)
	if err != nil {
		return 0, err
	}
	for _, b := range be {
		if shadow[b.Name] || reserved(m, b.Name) {
			continue
		}
		n++
		if err := s.listBase(b, join(m, b.Name), join(c.origin, b.Name)); err != nil {
			return 0, err
		}
	}
	return n, nil
}

// whiteout deletes the base path p. A special file at p does the same: the workspace does not track it, and
// the base entry is gone from the merged view.
func (s *scanner) whiteout(p string, c dirCtx) error {
	if !c.plain {
		return nil
	}
	if _, ok, err := s.base.Lookup(s.ctx, p); err != nil || !ok {
		return err
	}
	s.out = append(s.out, Entry{Path: p, Kind: KindDeleted})
	return nil
}

// resolve turns a redirect value into a base path: absolute from the root, or one name relative to the
// origin of the parent. It rejects what the kernel rejects: an empty, "." or ".." component.
func resolve(c dirCtx, r string) (string, bool) {
	if strings.HasPrefix(r, "/") {
		for _, comp := range strings.Split(r[1:], "/") {
			if comp == "" || comp == "." || comp == ".." {
				return "", false
			}
		}
		return r[1:], true
	}
	if !c.hasOrigin || r == "" || r == "." || r == ".." || strings.Contains(r, "/") {
		return "", false
	}
	return join(c.origin, r), true
}

// child handles an upper directory p inside a merged directory with context c.
func (s *scanner) child(d Dir, p string, e Dirent, c dirCtx) error {
	cd, err := d.Open(e.Name)
	if notExist(err) {
		s.count(p, e)
		s.torn = true
		return nil
	}
	if err != nil {
		return err
	}
	defer func() { _ = cd.Close() }()
	opq, _, err := cd.Attr(XattrOpaque)
	if err != nil {
		return err
	}
	var cc dirCtx
	if opq != "y" {
		r, ok, err := cd.Attr(XattrRedirect)
		if err != nil {
			return err
		}
		switch o, valid := resolve(c, r); {
		case ok && valid:
			cc.origin, cc.hasOrigin = o, true
		case !ok && c.hasOrigin:
			cc.origin, cc.hasOrigin = join(c.origin, e.Name), true
		}
		if cc.hasOrigin {
			b, found, err := s.base.Lookup(s.ctx, cc.origin)
			if err != nil {
				return err
			}
			cc.hasOrigin = found && b.Dir
		}
	}
	st, err := cd.Stat()
	if err != nil {
		return err
	}
	s.count(p, st)
	var present, merges bool
	if c.plain {
		b, found, err := s.base.Lookup(s.ctx, p)
		if err != nil {
			return err
		}
		present = found
		merges = found && b.Dir && cc.hasOrigin && cc.origin == p
	}
	if present && !merges {
		s.out = append(s.out, Entry{Path: p, Kind: KindDir, Opaque: true})
	}
	cc.plain = merges
	n, err := s.dir(cd, p, cc)
	if err != nil {
		return err
	}
	if n == 0 && !present {
		st, err := d.Lstat(e.Name)
		if notExist(err) || err == nil && !st.Mode.IsDir() {
			s.torn = true
			return nil
		}
		if err != nil {
			return err
		}
		s.out = append(s.out, Entry{Path: p, Kind: KindDir})
	}
	return nil
}

// leaf handles a regular file or a symlink of the upper directory.
func (s *scanner) leaf(d Dir, p string, e Dirent, c dirCtx) error {
	ent := Entry{Path: p, Kind: KindFile}
	switch {
	case e.Mode&fs.ModeSymlink != 0:
		s.count(p, e)
		ent.Kind = KindSymlink
	case e.Mode.IsRegular():
		marked, same, origin, err := s.metacopy(d, p, &e, c)
		if err != nil || same {
			return err
		}
		ent.Exec = e.Mode&0o100 != 0
		ent.Origin, ent.NoContent = origin, marked && origin == ""
		if !marked {
			ent.Ctime = s.statCtime
		}
	default:
		s.count(p, e)
	}
	s.out = append(s.out, ent)
	return nil
}

// readMarks takes the mode of e from the stamp, so the executable bit and the token come from one stat.
func (s *scanner) readMarks(d Dir, p string, e *Dirent) (marked bool, r string, hasRedirect bool, err error) {
	s.statCtime = 0
	fa, err := d.OpenAttrs(e.Name)
	if notExist(err) {
		s.count(p, *e)
		s.torn = true
		return false, "", false, nil
	}
	if err != nil {
		return false, "", false, err
	}
	defer func() { _ = fa.Close() }()
	if _, marked, err = fa.Attr(XattrMetacopy); err != nil {
		return s.attrErr(p, *e, false, err)
	}
	if marked {
		if r, hasRedirect, err = fa.Attr(XattrRedirect); err != nil {
			return s.attrErr(p, *e, true, err)
		}
	}
	st, err := fa.Stat()
	if err != nil {
		return marked, r, hasRedirect, err
	}
	s.count(p, st)
	e.Mode, s.statCtime = st.Mode, st.Ctime
	return marked, r, hasRedirect, nil
}

func (s *scanner) attrErr(p string, e Dirent, marked bool, err error) (bool, string, bool, error) {
	if !notExist(err) {
		return marked, "", false, err
	}
	s.count(p, e)
	s.torn = true
	return false, "", false, nil
}

// metacopy reads the metacopy marker of the regular file p. origin is the base file whose content the file
// stands for: the redirect, else the name in the base directory that the parent merges. It is empty when the
// file holds its data, or when the marker names no base file. marked reports the marker. same reports a file
// at its own base path that holds only the metadata of the base file.
func (s *scanner) metacopy(d Dir, p string, e *Dirent, c dirCtx) (marked, same bool, origin string, err error) {
	marked, r, hasRedirect, err := s.readMarks(d, p, e)
	if err != nil || !marked {
		return false, false, "", err
	}
	var o string
	switch v, valid := resolve(c, r); {
	case hasRedirect && valid:
		o = v
	case !hasRedirect && c.hasOrigin:
		o = join(c.origin, e.Name)
	default:
		return true, false, "", nil
	}
	b, found, err := s.base.Lookup(s.ctx, o)
	if err != nil || !found || b.Dir || b.Symlink {
		return true, false, "", err
	}
	return true, c.plain && o == p && b.Exec == (e.Mode&0o100 != 0), o, nil
}

// listBase lists the base entry b, and every leaf below it, at the merged path m.
func (s *scanner) listBase(b BaseEntry, m, o string) error {
	if !b.Dir {
		d := Entry{Path: m, Kind: KindFile, Exec: b.Exec, Origin: o}
		if b.Symlink {
			d.Kind, d.Exec = KindSymlink, false
		}
		s.out = append(s.out, d)
		return nil
	}
	kids, err := s.base.List(s.ctx, o)
	if err != nil {
		return err
	}
	for _, k := range kids {
		if err := s.listBase(k, join(m, k.Name), join(o, k.Name)); err != nil {
			return err
		}
	}
	return nil
}
