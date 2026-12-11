package upperdir

import (
	"context"
	"sort"
	"strings"
)

// MaxStateEntries bounds the memory of a kept walk to about 25 MiB: past it a walk keeps no stamp and the
// answer is the whole one. The count includes the entries that a redirect expands.
const MaxStateEntries = 65536

type stateEntry struct {
	entry Entry
	stamp Stamp
	has   bool
}

// State is what a settled walk showed: the dirty entries with the stamp of the upper entry behind each. It
// lets a later walk list only the paths that changed since.
type State struct {
	Token Token
	ents  map[string]stateEntry
}

// NewState keeps the dirty entries of a settled walk that read stamps, or nil when the walk is unsettled, has
// none, or read more than MaxStateEntries upper entries.
func NewState(w Walk) *State {
	if !w.Token.Settled || w.Stamps == nil || len(w.Entries) > MaxStateEntries {
		return nil
	}
	s := &State{Token: w.Token, ents: make(map[string]stateEntry, len(w.Entries))}
	for _, e := range w.Entries {
		st, has := w.Stamps[e.Path]
		s.ents[e.Path] = stateEntry{e, st, has}
	}
	return s
}

// Relative lists the paths of the merged view that changed since prev, so that the list applied to the tree of
// prev gives the merged view that w read. mount is the base tree of the mount, which the dirty entries of
// both walks are against; rel is the tree that the caller built from prev. ok is false when the list cannot be
// given, and the caller answers with the whole dirty set of w.
//
// An entry that is the same as in prev and has the same stamp holds what rel holds, unless rel lacks its path:
// the caller never tracked it, and the caller finds ignored roots in the list.
func Relative(ctx context.Context, prev *State, w Walk, mount, rel BaseTree) (out []Entry, ok bool, err error) {
	if w.Stamps == nil || !w.Token.Settled || prev.Token.SkipID != w.Token.SkipID {
		return nil, false, nil
	}
	cur := make(map[string]struct{}, len(w.Entries))
	for _, e := range w.Entries {
		cur[e.Path] = struct{}{}
		st, has := w.Stamps[e.Path]
		if old, held := prev.ents[e.Path]; !held || old.entry != e || old.has != has || old.stamp != st {
			out = append(out, e)
			continue
		}
		if _, tracked, err := rel.Lookup(ctx, e.Path); err != nil {
			return nil, false, err
		} else if !tracked {
			out = append(out, e)
		}
	}
	for p, old := range prev.ents {
		if _, listed := cur[p]; listed {
			continue
		}
		if st, inUpper := w.Stamps[p]; inUpper {
			if old.entry.Kind == KindDir && !old.entry.Opaque && !st.Whiteout && st.Mode.IsDir() {
				continue
			}
			return nil, false, nil
		}
		b, inBase, err := mount.Lookup(ctx, p)
		if err != nil {
			return nil, false, err
		}
		inBase = inBase && !hiddenBy(w.Entries, cur, p)
		switch {
		case inBase && b.Dir:
			return nil, false, nil
		case inBase && b.Symlink:
			out = append(out, Entry{Path: p, Kind: KindSymlink})
		case inBase:
			out = append(out, Entry{Path: p, Kind: KindFile, Exec: b.Exec})
		default:
			if _, tracked, err := rel.Lookup(ctx, p); err != nil {
				return nil, false, err
			} else if tracked {
				out = append(out, Entry{Path: p, Kind: KindDeleted})
			}
		}
	}
	out = withSubtrees(w.Entries, out)
	sort.Slice(out, func(i, j int) bool { return out[i].Path < out[j].Path })
	return out, true, nil
}

// hiddenBy reports whether a listed entry above p replaces or removes the directory that holds p, so the
// merged view has nothing at p whatever the base holds there.
func hiddenBy(es []Entry, cur map[string]struct{}, p string) bool {
	for a := parent(p); a != ""; a = parent(a) {
		if _, ok := cur[a]; !ok {
			continue
		}
		i := sort.Search(len(es), func(i int) bool { return es[i].Path >= a })
		if e := es[i]; e.Kind != KindDir || e.Opaque {
			return true
		}
	}
	return false
}

// withSubtrees adds, for each opaque directory in out, every entry of es below it: a caller applies an opaque
// directory as the replacement of its subtree, so the list must carry what stays in it.
func withSubtrees(es, out []Entry) []Entry {
	have := make(map[string]struct{}, len(out))
	for _, e := range out {
		have[e.Path] = struct{}{}
	}
	n := len(out)
	for _, e := range out[:n] {
		if e.Kind != KindDir || !e.Opaque {
			continue
		}
		prefix := e.Path + "/"
		for i := sort.Search(len(es), func(i int) bool { return es[i].Path >= prefix }); i < len(es) && strings.HasPrefix(es[i].Path, prefix); i++ {
			if _, ok := have[es[i].Path]; !ok {
				have[es[i].Path] = struct{}{}
				out = append(out, es[i])
			}
		}
	}
	return out
}

// Same reports whether two states hold the same entries with the same stamps.
func (s *State) Same(o *State) bool {
	if len(s.ents) != len(o.ents) {
		return false
	}
	for p, e := range s.ents {
		if f, ok := o.ents[p]; !ok || f != e {
			return false
		}
	}
	return true
}
