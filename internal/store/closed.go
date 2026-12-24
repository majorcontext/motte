package store

import (
	"context"
	"fmt"
	"maps"
	"slices"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/gitproto"
	"go.majorcontext.com/motte/internal/midx"
)

// MissingError is a pack of a copy from another server that names Object, which neither the pack nor the repository
// holds as the type that the name needs. It is also an ErrInvalid.
type MissingError struct{ Object gitpack.SHA }

func (e *MissingError) Error() string {
	return fmt.Sprintf("store: the copy lacks the object %s", e.Object)
}

func (e *MissingError) Unwrap() error { return ErrInvalid }

// closedBatch bounds the names that one lookup of a closure check holds.
const closedBatch = 16384

// types is the set of types that a named object can have, one bit for each.
type types uint8

const anyType = ^types(0)

func typeBit(t gitpack.Type) types { return 1 << t }

// ReceiveClosed stores a pack of a copy from another server, and only when the pack or the repo holds each object that
// the trees, the commits and the tags of the pack name, with a type that a walk can follow. So a copied object always
// comes after all that it reaches, and a check needs no memory of the packs before it. When the pack holds want, want
// must be a commit or a tag of one.
func (s *Service) ReceiveClosed(ctx context.Context, repo Repo, pack []byte, want gitpack.SHA, held func(int64) error) error {
	return s.receivePack(ctx, repo, pack, held, func(v *view, objs []gitpack.Object) error {
		own := make(map[gitpack.SHA]gitpack.Object, len(objs))
		for _, o := range objs {
			own[gitpack.Hash(o.Type, o.Data)] = o
		}
		rd := newReader(v)
		if err := closed(own, func(names map[gitpack.SHA]types) error { return rd.holdsAs(ctx, names) }); err != nil {
			return err
		}
		return rd.peels(ctx, own, want)
	})
}

// peels follows the tags of want to its commit, as the walk of the home does.
func (r *Reader) peels(ctx context.Context, own map[gitpack.SHA]gitpack.Object, want gitpack.SHA) error {
	o, ok := own[want]
	for range gitproto.CopyTags {
		if !ok || o.Type != gitpack.Tag {
			break
		}
		if want, ok = gitproto.TagTarget(o.Data); !ok {
			return ErrInvalid
		}
		if o, ok = own[want]; !ok {
			t, data, err := r.Get(ctx, want)
			if err != nil {
				return err
			}
			o, ok = gitpack.Object{Type: t, Data: data}, true
		}
	}
	if ok && o.Type != gitpack.Commit {
		return &MissingError{want}
	}
	return nil
}

func closed(own map[gitpack.SHA]gitpack.Object, holds func(map[gitpack.SHA]types) error) error {
	ask := map[gitpack.SHA]types{}
	for _, o := range own {
		err := eachNamed(o, func(sha gitpack.SHA, need types) error {
			if o, ok := own[sha]; ok {
				if need&typeBit(o.Type) == 0 {
					return &MissingError{sha}
				}
				return nil
			}
			if had, ok := ask[sha]; ok {
				need &= had
			}
			if ask[sha] = need; len(ask) < closedBatch {
				return nil
			}
			err := holds(ask)
			clear(ask)
			return err
		})
		if err != nil {
			return err
		}
	}
	return holds(ask)
}

// holdsAs answers a MissingError for a name that the repo does not hold as one of its types. It reads an object only for
// a name that needs a type, and the object cache keeps the trees and the commits of the packs before.
func (r *Reader) holdsAs(ctx context.Context, names map[gitpack.SHA]types) error {
	all := slices.Collect(maps.Keys(names))
	held, err := r.Has(ctx, all)
	if err != nil {
		return err
	}
	if i := slices.Index(held, false); i >= 0 {
		return &MissingError{all[i]}
	}
	typed := slices.DeleteFunc(all, func(sha gitpack.SHA) bool { return names[sha] == anyType })
	return r.prefetchSlices(ctx, typed, prefetchBatch, func(batch []gitpack.SHA) error {
		for _, sha := range batch {
			t, _, err := r.Get(ctx, sha)
			if err != nil {
				return err
			}
			if names[sha]&typeBit(t) == 0 {
				return &MissingError{sha}
			}
		}
		return nil
	})
}

// eachNamed calls fn with each object that o names, except the commits of submodules, and the types that the walk of
// the home takes there. It reads o as that walk does, so it refuses no history that the walk can send.
func eachNamed(o gitpack.Object, fn func(gitpack.SHA, types) error) error {
	switch o.Type {
	case gitpack.Tree:
		var failed error
		err := gitproto.EachEntry(o.Data, func(mode uint32, sha gitpack.SHA) {
			switch {
			case mode == 0o160000 || failed != nil:
			case mode == 0o40000:
				failed = fn(sha, typeBit(gitpack.Tree))
			default:
				failed = fn(sha, anyType)
			}
		})
		if err != nil {
			return ErrInvalid
		}
		return failed
	case gitpack.Commit:
		n, ok := midx.ParseCommit(midx.SHA{}, o.Data)
		if !ok {
			return ErrInvalid
		}
		for _, p := range n.Parents {
			if err := fn(gitpack.SHA(p), typeBit(gitpack.Commit)); err != nil {
				return err
			}
		}
		return fn(gitpack.SHA(n.Tree), typeBit(gitpack.Tree))
	case gitpack.Tag:
		sha, ok := gitproto.TagTarget(o.Data)
		if !ok {
			return ErrInvalid
		}
		return fn(sha, anyType)
	}
	return nil
}
