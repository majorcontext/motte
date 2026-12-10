package store

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"io"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/meta/smallstore"
)

const (
	SmallGit      = "git"
	maxInlineHops = 3
)

func WithOptions(opts []Option) Option {
	return func(s *Service) {
		for _, o := range opts {
			o(s)
		}
	}
}

func WithSmall(st smallstore.Store) Option { return func(s *Service) { s.small = st } }

type inlineObject struct {
	t    gitpack.Type
	data []byte
}

func (o inlineObject) size() (int64, error)          { return int64(len(o.data)), nil }
func (o inlineObject) footprint(bool) (int64, error) { return int64(len(o.data)), nil }

func (o inlineObject) get(*Stats, func(int64) error) (gitpack.Type, []byte, error) {
	return o.t, o.data, nil
}

func (o inlineObject) stream(context.Context) (gitpack.Type, int64, io.ReadCloser, error) {
	return o.t, int64(len(o.data)), io.NopCloser(bytes.NewReader(o.data)), nil
}

func inlineKey(sha gitpack.SHA) smallstore.Key {
	return smallstore.Key{Kind: SmallGit, ID: hex.EncodeToString(sha[:])}
}

func decodeInline(data []byte) (inlineObject, bool) {
	if len(data) == 0 {
		return inlineObject{}, false
	}
	return inlineObject{t: gitpack.Type(data[0]), data: data[1:]}, true
}

func (v *view) locateInline(ctx context.Context, sha gitpack.SHA) (object, error) {
	if v.s.small == nil || v.pending == 0 {
		return nil, ErrNotFound
	}
	sv, err := v.s.small.SmallRead(ctx, v.repo.String(), "", []smallstore.Key{inlineKey(sha)})
	if err != nil {
		return nil, err
	}
	if len(sv.Hits) > 0 {
		if o, ok := decodeInline(sv.Hits[0].Data); ok {
			return o, nil
		}
	}
	if sv.Generation == v.gen {
		return nil, ErrNotFound
	}
	nv, err := v.s.view(ctx, v.repo)
	if err != nil {
		return nil, err
	}
	return nv.locate(ctx, sha)
}

func (r *Reader) inlineHas(ctx context.Context, absent []gitpack.SHA) ([]gitpack.SHA, error) {
	if r.v.s.small == nil || r.v.pending == 0 || len(absent) == 0 {
		return absent, nil
	}
	keys := make([]smallstore.Key, len(absent))
	for i, sha := range absent {
		keys[i] = inlineKey(sha)
	}
	sv, err := r.v.s.small.SmallRead(ctx, r.v.repo.String(), "", keys)
	if err != nil {
		return nil, err
	}
	found := make(map[string]bool, len(sv.Hits))
	for _, h := range sv.Hits {
		found[h.ID] = true
	}
	var rest []gitpack.SHA
	for i, sha := range absent {
		if !found[keys[i].ID] {
			rest = append(rest, sha)
		}
	}
	if len(rest) == 0 || sv.Generation == r.v.gen {
		return rest, nil
	}
	nv, err := r.v.s.view(ctx, r.v.repo)
	if err != nil {
		return nil, err
	}
	have, err := newReader(nv).Has(ctx, rest)
	if err != nil {
		return nil, err
	}
	var still []gitpack.SHA
	for i, sha := range rest {
		if !have[i] {
			still = append(still, sha)
		}
	}
	return still, nil
}

func (s *Service) GetOpIn(ctx context.Context, repo Repo, ws string, kind OpKind, id string) ([]byte, error) {
	key, err := opKey(ws, kind, id)
	if err != nil {
		return nil, err
	}
	if v, ok := s.opcache.get(key); ok {
		return v.([]byte), nil
	}
	if s.small == nil {
		return s.GetOp(ctx, ws, kind, id)
	}
	type inline struct {
		view smallstore.View
		err  error
	}
	got := make(chan inline, 1)
	go func() {
		v, err := s.small.SmallRead(ctx, repo.String(), ws, []smallstore.Key{{Workspace: true, Kind: string(kind), ID: id}})
		got <- inline{v, err}
	}()
	data, err := s.GetOp(ctx, ws, kind, id)
	in := <-got
	if err == nil {
		return data, nil
	}
	if !errors.Is(err, ErrNotFound) {
		return nil, err
	}
	if in.err != nil {
		return nil, in.err
	}
	if len(in.view.Hits) > 0 {
		return in.view.Hits[0].Data, nil
	}
	return s.GetOp(ctx, ws, kind, id)
}

func References(t gitpack.Type, data []byte) ([]gitpack.SHA, error) {
	switch t {
	case gitpack.Blob:
		return nil, nil
	case gitpack.Commit:
		var out []gitpack.SHA
		for len(data) > 0 {
			line, rest, _ := bytes.Cut(data, []byte("\n"))
			if len(line) == 0 {
				return out, nil
			}
			for _, p := range [...]string{"tree ", "parent "} {
				if h, ok := bytes.CutPrefix(line, []byte(p)); ok {
					sha, err := gitpack.ParseSHA(string(h))
					if err != nil {
						return nil, ErrInvalid
					}
					out = append(out, sha)
				}
			}
			data = rest
		}
		return out, nil
	case gitpack.Tree:
		var out []gitpack.SHA
		for len(data) > 0 {
			nul := bytes.IndexByte(data, 0)
			if nul < 0 || len(data) < nul+21 {
				return nil, ErrInvalid
			}
			if !bytes.HasPrefix(data, []byte("160000 ")) {
				out = append(out, gitpack.SHA(data[nul+1:nul+21]))
			}
			data = data[nul+21:]
		}
		return out, nil
	case gitpack.Tag:
		line, _, _ := bytes.Cut(data, []byte("\n"))
		h, ok := bytes.CutPrefix(line, []byte("object "))
		if !ok {
			return nil, ErrInvalid
		}
		sha, err := gitpack.ParseSHA(string(h))
		if err != nil {
			return nil, ErrInvalid
		}
		return []gitpack.SHA{sha}, nil
	}
	return nil, ErrInvalid
}

func EncodeInline(t gitpack.Type, data []byte) []byte {
	return append([]byte{byte(t)}, data...)
}

func ValidOpID(id string) bool { return opID.MatchString(id) }
