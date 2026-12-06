package ctl

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"

	"github.com/majorcontext/motte/api"
	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/vfs/store"
)

const maxObjects = 4096

func tooMany() failure { return invalid("ctl: more than %d objects in one request", maxObjects) }

// parseSHAs returns the names as SHAs. At most maxObjects names are allowed.
func parseSHAs(names []string) ([]gitpack.SHA, *failure) {
	if len(names) > maxObjects {
		f := tooMany()
		return nil, &f
	}
	shas := make([]gitpack.SHA, len(names))
	for i, n := range names {
		var err error
		if shas[i], err = gitpack.ParseSHA(n); err != nil {
			f := invalid("ctl: %v", err)
			return nil, &f
		}
	}
	return shas, nil
}

func serveHas(ctx context.Context, s store.HasStore, names []string) any {
	shas, bad := parseSHAs(names)
	if bad != nil {
		return *bad
	}
	present, err := s.Has(ctx, shas)
	if err != nil {
		return storeFail(err)
	}
	return presentAnswer{nonNil(present)}
}

// serveWorkspace answers workspace: rq.SHA is the head operation, rq.Commit the commit of the mount and rq.Generation
// the op-heads generation of the swap that set the operation.
func serveWorkspace(ctx context.Context, s store.WorkspaceStore, rq request) any {
	ctx, cancel := context.WithTimeout(ctx, store.OpHeadsBudget)
	defer cancel()
	if err := s.PutWorkspace(ctx, rq.SHA, rq.Commit, rq.Generation); err != nil {
		return storeFail(err)
	}
	return empty{}
}

// serveOp stores or reads one object of the op log: Type is the kind ("operations" or "views") and SHA the ID.
func serveOp(ctx context.Context, s store.OpObjectStore, rq request) any {
	if rq.Op == "getop" {
		data, err := s.GetOp(ctx, rq.Type, rq.SHA)
		if err != nil {
			return storeFail(err)
		}
		return dataAnswer{base64.StdEncoding.EncodeToString(data)}
	}
	data, err := base64.StdEncoding.DecodeString(rq.Data)
	if err != nil {
		return invalid("ctl: data is not base64: %v", err)
	}
	if err := s.PutOp(ctx, rq.Type, rq.SHA, data); err != nil {
		return storeFail(err)
	}
	return empty{}
}

// objects serves get, put and putbatch. The names of put objects are computed here, so a client cannot name an
// object it did not write.
func (s *Server) objects(ctx context.Context, rq request) any {
	switch rq.Op {
	case "get":
		shas, bad := parseSHAs([]string{rq.SHA})
		if bad != nil {
			return *bad
		}
		if o, ok := s.known.get(shas[0]); ok {
			return objectAnswer{o.t.String(), base64.StdEncoding.EncodeToString(o.data)}
		}
		t, data, err := s.Store.Object(ctx, shas[0])
		if err != nil {
			return storeFail(err)
		}
		s.known.add(shas[0], t, data)
		return objectAnswer{t.String(), base64.StdEncoding.EncodeToString(data)}
	case "put":
		shas, err := s.putObjects(ctx, []api.Object{{Type: rq.Type, Data: rq.Data}})
		if err != nil {
			return err
		}
		return shaAnswer{shas[0]}
	}
	shas, err := s.putObjects(ctx, rq.Objects)
	if err != nil {
		return err
	}
	return shasAnswer{shas}
}

func (s *Server) putObjects(ctx context.Context, in []api.Object) ([]string, *failure) {
	if len(in) > maxObjects {
		f := tooMany()
		return nil, &f
	}
	objs := make([]gitpack.Object, len(in))
	names := make([]gitpack.SHA, len(in))
	shas := make([]string, len(in))
	for i, o := range in {
		t := gitpack.ParseType(o.Type)
		if t == 0 {
			f := invalid("ctl: object type %q", o.Type)
			return nil, &f
		}
		data, err := base64.StdEncoding.DecodeString(o.Data)
		if err != nil {
			f := invalid("ctl: data is not base64: %v", err)
			return nil, &f
		}
		if len(data) > gitpack.MaxObjectBytes {
			f := newFailure(CodeObjectTooLarge, fmt.Sprintf("ctl: an object is over %d bytes", gitpack.MaxObjectBytes))
			return nil, &f
		}
		objs[i] = gitpack.Object{Type: t, Data: data}
		names[i] = gitpack.Hash(t, data)
		shas[i] = names[i].String()
	}
	if len(objs) > 0 {
		if err := s.Store.PutObjects(ctx, objs); err != nil {
			f := storeFail(err)
			return nil, &f
		}
	}
	for i, o := range objs {
		if o.Type != gitpack.Blob {
			s.known.add(names[i], o.Type, o.Data)
		}
	}
	return shas, nil
}

const (
	defaultWalk = 1000
	maxWalk     = 2000
)

// walk answers the commit and its ancestors in one reply and keeps them, so that the reads that follow need no store
// round trip. The store bounds the count and the bytes; a shorter answer than the limit is valid.
func (s *Server) walk(ctx context.Context, w store.CommitWalker, rq request) any {
	shas, bad := parseSHAs([]string{rq.SHA})
	if bad != nil {
		return *bad
	}
	limit := rq.Limit
	if limit == 0 {
		limit = defaultWalk
	}
	if limit < 1 || limit > maxWalk {
		return invalid("ctl: limit %d is not from 1 to %d", rq.Limit, maxWalk)
	}
	commits, err := w.CommitWalk(ctx, shas[0], limit)
	if errors.Is(err, store.ErrNoCommitWalk) {
		return newFailure(CodeUnknownOp, "unknown op")
	}
	if err != nil {
		return storeFail(err)
	}
	out := walkAnswer{Objects: make([]api.Object, len(commits))}
	for i, c := range commits {
		s.known.add(gitpack.Hash(gitpack.Commit, c.Data), gitpack.Commit, c.Data)
		out.Objects[i] = api.Object{Type: gitpack.Commit.String(), Data: base64.StdEncoding.EncodeToString(c.Data)}
	}
	return out
}
