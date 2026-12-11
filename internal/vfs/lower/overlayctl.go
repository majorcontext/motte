package lower

import (
	"context"
	"errors"
	"io/fs"
	"maps"
	"slices"
	"time"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/ctl"
	"go.majorcontext.com/motte/internal/vfs/store"
	"go.majorcontext.com/motte/internal/vfs/upperdir"
)

func (v *VFS) now() time.Time { return v.clk.Now() }

// ReadFile reads a regular file of the base tree, or answers fs.ErrNotExist.
func (v *VFS) ReadFile(ctx context.Context, name string) ([]byte, error) {
	got, errno := v.resolve(ctx, name)
	if errno != 0 || got.isDir || got.isLink {
		return nil, fs.ErrNotExist
	}
	return v.c.ReadBlob(ctx, got.be)
}

// Time is the time that every entry of the mount shows.
func (v *VFS) Time() time.Time { return v.mtime }

// BaseTree is the root tree of the mount commit.
func (v *VFS) BaseTree() string { return v.base.String() }

// Token is the change token of the upper directory.
func (v *VFS) Token(skip []string) (ctl.Token, error) {
	if v.upperFS == nil {
		return upperdir.Token{}, ErrNoUpper
	}
	sk, err := v.skipSet(context.Background(), skip)
	if err != nil {
		return upperdir.Token{}, err
	}
	return upperdir.Fingerprint(v.upperFS, "", v.now(), sk)
}

// skipSet keeps the paths of skip that the base tree lacks. The base tree decides, not the caller, so no path
// that the base holds is ever left out of the token or the dirty set.
func (v *VFS) skipSet(ctx context.Context, skip []string) (upperdir.Skip, error) {
	var keep []string
	for _, p := range skip {
		_, found, err := v.baseEntry(ctx, v.rootTree, p)
		if err != nil {
			return nil, err
		}
		if !found {
			keep = append(keep, p)
		}
	}
	return upperdir.NewSkip(keep), nil
}

// Dirty is the dirty set of the upper directory against the base tree.
func (v *VFS) Dirty(ctx context.Context, skip []string) ([]ctl.DirtyEntry, ctl.Token, error) {
	es, tok, _, err := v.DirtySince(ctx, skip, nil)
	return es, tok, err
}

func (v *VFS) DirtySince(ctx context.Context, skip []string, same func(ctl.Token) bool) ([]ctl.DirtyEntry, ctl.Token, bool, error) {
	if v.upperFS == nil {
		return nil, upperdir.Token{}, false, ErrNoUpper
	}
	sk, err := v.skipSet(ctx, skip)
	if err != nil {
		return nil, upperdir.Token{}, false, err
	}
	var accept func(upperdir.Token) bool
	if same != nil {
		accept = func(t upperdir.Token) bool { return same(t) }
	}
	es, tok, unchanged, err := upperdir.ScanStableIf(ctx, v.upperFS, "", UpperBase(v.c, v.base), v.now, sk, accept)
	if err != nil {
		return nil, tok, false, err
	}
	return DirtyFromUpper(es), tok, unchanged, nil
}

const relStates = 2

// DirtyRel answers like DirtySince, and, when RelDirty is on and the walk of rel.Match is still held, lists
// only the paths that changed since that walk, against rel.Tree. Any other case gives the whole dirty set
// against the base tree of the mount.
func (v *VFS) DirtyRel(ctx context.Context, skip []string, same func(ctl.Token) bool, rel ctl.RelBase) (ctl.RelDirty, error) {
	if !v.cfg.RelDirty {
		es, tok, unchanged, err := v.DirtySince(ctx, skip, same)
		return ctl.RelDirty{Entries: es, Token: tok, Unchanged: unchanged}, err
	}
	if v.upperFS == nil {
		return ctl.RelDirty{}, ErrNoUpper
	}
	sk, err := v.skipSet(ctx, skip)
	if err != nil {
		return ctl.RelDirty{}, err
	}
	var accept func(upperdir.Token) bool
	if same != nil {
		accept = func(t upperdir.Token) bool { return same(t) }
	}
	mount := UpperBase(v.c, v.base)
	w, unchanged, err := upperdir.ScanStableWalk(ctx, v.upperFS, "", mount, v.now, sk, accept)
	if err != nil || unchanged {
		return ctl.RelDirty{Token: w.Token, Unchanged: unchanged}, err
	}
	out := ctl.RelDirty{Entries: DirtyFromUpper(w.Entries), Token: w.Token}
	var prev *upperdir.State
	if rel.Match != nil {
		prev = v.relState(rel.Match)
	}
	v.keepState(upperdir.NewState(w))
	if prev == nil {
		return out, nil
	}
	tree, err := gitpack.ParseSHA(rel.Tree)
	if err != nil {
		return out, nil
	}
	if _, err := v.c.Tree(ctx, tree); err != nil {
		return out, nil
	}
	es, ok, err := upperdir.Relative(ctx, prev, w, mount, UpperBase(v.c, tree))
	if err != nil || !ok {
		return out, nil
	}
	out.Entries, out.BaseTree, out.MountTree = DirtyFromUpper(es), rel.Tree, v.base.String()
	return out, nil
}

func (v *VFS) relState(match func(ctl.Token) bool) *upperdir.State {
	v.relMu.Lock()
	defer v.relMu.Unlock()
	for _, s := range v.relStates {
		if match(s.Token) {
			return s
		}
	}
	return nil
}

const relAmbiguous = 64

// keepState holds the state of a walk for a later relative answer. A token that two walks showed over
// different content names no walk, so it stays unusable: a later walk with the same token must not seed it
// again. Past relAmbiguous such tokens the daemon forgets them and every state with them.
func (v *VFS) keepState(s *upperdir.State) {
	if s == nil {
		return
	}
	v.relMu.Lock()
	defer v.relMu.Unlock()
	if _, bad := v.relBad[s.Token]; bad {
		return
	}
	var rest []*upperdir.State
	for _, o := range v.relStates {
		if o.Token == s.Token && !o.Same(s) {
			if len(v.relBad) >= relAmbiguous {
				v.relBad, v.relStates = nil, nil
				return
			}
			if v.relBad == nil {
				v.relBad = map[upperdir.Token]struct{}{}
			}
			v.relBad[s.Token] = struct{}{}
			for _, k := range v.relStates {
				if k.Token != s.Token {
					rest = append(rest, k)
				}
			}
			v.relStates = rest
			return
		}
	}
	kept := []*upperdir.State{s}
	for _, o := range v.relStates {
		if o.Token != s.Token && len(kept) < relStates {
			kept = append(kept, o)
		}
	}
	v.relStates = kept
}

// Stats returns the counters of the node cache.
func (v *VFS) Stats() ctl.Stats {
	st := ctl.Stats{BlobHits: v.c.BlobHits.Load(), BlobMisses: v.c.BlobMisses.Load(), TreeCalls: v.c.TreeMisses.Load()}
	if totals := v.calls.Totals(); len(totals) > 0 {
		st.Calls = make(map[string]ctl.CallTotal, len(totals))
		for _, w := range totals {
			st.Calls[w.Kind] = ctl.CallTotal{Count: w.Count, TotalUS: w.Total.Microseconds(), MaxUS: w.Max.Microseconds()}
		}
	}
	return st
}

// Cache is the node cache of the mount.
func (v *VFS) Cache() *store.Cache { return v.c }

// Changes lists the files of the upper directory that differ from the base tree.
func (v *VFS) Changes(ctx context.Context) ([]ctl.ChangeEntry, ctl.Token, error) {
	return v.upperChanges(ctx)
}

// upperChanges lists every file of the merged view that differs from the base tree, with the base blob and the
// blob of the upper file, from one walk of the upper directory. A file of an upper entry is hashed only when the
// base has its path.
func (v *VFS) upperChanges(ctx context.Context) ([]ctl.ChangeEntry, ctl.Token, error) {
	if v.upperFS == nil {
		return nil, upperdir.Token{}, ErrNoUpper
	}
	es, tok, err := upperdir.ScanStable(ctx, v.upperFS, "", UpperBase(v.c, v.base), v.now, nil)
	if err != nil {
		return nil, tok, err
	}
	cs, err := v.ChangesOf(ctx, es, v.upperFS)
	return cs, tok, err
}

// UpperBase is the base tree of the mount for upperdir.Scan.
func (v *VFS) UpperBase() upperdir.BaseTree { return UpperBase(v.c, v.base) }

// ChangesOf lists the files of the dirty entries es that differ from the base tree, with the blob that the
// upper directory fsys holds for each.
func (v *VFS) ChangesOf(ctx context.Context, es []upperdir.Entry, fsys upperdir.FS) ([]ctl.ChangeEntry, error) {
	olds := map[string]store.Entry{}
	for _, e := range es {
		be, ok, err := v.baseEntry(ctx, v.rootTree, e.Path)
		if err != nil {
			return nil, err
		}
		switch {
		case !ok:
		case !be.IsDir():
			olds[e.Path] = be
		case e.Kind != upperdir.KindDir || e.Opaque:
			if err := v.baseLeaves(ctx, be.SHA, e.Path, olds); err != nil {
				return nil, err
			}
		}
	}
	news, err := v.upperNews(ctx, es, olds, fsys)
	if err != nil {
		return nil, err
	}
	return diffEntries(olds, news), nil
}

// upperNews finds the blob of each file and symlink entry in the merged view. An entry with an Origin takes
// the blob of the base and touches no upper file. The others are read through their parent directory, opened
// once for all its entries: a file the base has is hashed (at most 2 MiB each and 64 MiB in all), a symlink is
// read, and any other file only gets its mode and size.
func (v *VFS) upperNews(ctx context.Context, es []upperdir.Entry, olds map[string]store.Entry, fsys upperdir.FS) (map[string]store.Entry, error) {
	news := map[string]store.Entry{}
	byDir := map[string][]upperdir.Entry{}
	for _, e := range es {
		if e.Kind != upperdir.KindFile && e.Kind != upperdir.KindSymlink {
			continue
		}
		if e.Origin != "" {
			n, ok, err := v.originBlob(ctx, e)
			if err != nil {
				return nil, err
			}
			if ok {
				news[e.Path] = n
				continue
			}
			e.NoContent = true
		}
		par, _ := split(e.Path)
		byDir[par] = append(byDir[par], e)
	}
	var hashed int64
	for _, par := range slices.Sorted(maps.Keys(byDir)) {
		d, err := fsys.Open(par)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, err
		}
		err = v.readDir(d, byDir[par], olds, news, &hashed)
		_ = d.Close()
		if err != nil {
			return nil, err
		}
	}
	return news, nil
}

func (v *VFS) readDir(d upperdir.Dir, es []upperdir.Entry, olds, news map[string]store.Entry, hashed *int64) error {
	for _, e := range es {
		_, name := split(e.Path)
		limit := int64(-1)
		if _, inBase := olds[e.Path]; inBase {
			limit = min(maxHashedFile, maxHashedTotal-*hashed)
		}
		b, err := readEntry(d, e, name, limit)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		*hashed += b.Read
		n := store.Entry{Mode: 0o100644, Size: b.Size}
		switch {
		case b.Mode&fs.ModeSymlink != 0:
			n.Mode = 0o120000
		case b.Mode&0o100 != 0:
			n.Mode = 0o100755
		}
		if b.HasData {
			n.SHA = gitpack.Hash(gitpack.Blob, b.Data)
		}
		news[e.Path] = n
	}
	return nil
}

// readEntry reads the entry e of d. A file that the base lacks, or whose bytes are no content, gets only its
// mode and size from one lstat. An entry of any other type is gone.
func readEntry(d upperdir.Dir, e upperdir.Entry, name string, limit int64) (upperdir.Blob, error) {
	if e.Kind != upperdir.KindFile || limit >= 0 && !e.NoContent {
		return d.Read(name, limit)
	}
	st, err := d.Lstat(name)
	switch {
	case err != nil:
		return upperdir.Blob{}, err
	case st.Mode&fs.ModeSymlink != 0:
		return d.Read(name, limit)
	case !st.Mode.IsRegular():
		return upperdir.Blob{}, fs.ErrNotExist
	}
	return upperdir.Blob{Mode: st.Mode, Size: st.Size}, nil
}

// originBlob is the blob of the base file that an entry stands for, with the mode of the upper entry. ok is
// false when the base has no file at the origin.
func (v *VFS) originBlob(ctx context.Context, e upperdir.Entry) (n store.Entry, ok bool, err error) {
	b, found, err := v.baseEntry(ctx, v.rootTree, e.Origin)
	if err != nil || !found || b.IsDir() {
		return n, false, err
	}
	n = store.Entry{Mode: 0o100644, SHA: b.SHA, Size: b.Size}
	switch {
	case e.Kind == upperdir.KindSymlink:
		n.Mode = 0o120000
	case e.Exec:
		n.Mode = 0o100755
	}
	return n, true, nil
}
