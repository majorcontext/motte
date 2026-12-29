package ctl

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"sync/atomic"
	"time"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/store"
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

func (s *Server) has(ctx context.Context, names []string) any {
	shas, bad := parseSHAs(names)
	if bad != nil {
		return *bad
	}
	present, err := s.present(ctx, shas)
	if err != nil {
		return storeFail(err)
	}
	return presentAnswer{present}
}

// present reports which objects the repository of this mount has. It asks the store, in one question, only for the names
// that have no proof yet.
func (s *Server) present(ctx context.Context, shas []gitpack.SHA) ([]bool, error) {
	gen := s.knownPresent.generation()
	present := make([]bool, len(shas))
	var rest []gitpack.SHA
	var at []int
	for i, sha := range shas {
		if present[i] = s.knownPresent.has(sha); !present[i] {
			rest, at = append(rest, sha), append(at, i)
		}
	}
	if len(rest) == 0 {
		return present, nil
	}
	st, ok := s.Store.(store.HasStore)
	if !ok {
		return nil, errors.New("ctl: the store cannot say which objects it holds")
	}
	got, err := st.Has(ctx, rest)
	if err != nil {
		return nil, err
	}
	if len(got) != len(rest) {
		return nil, fmt.Errorf("ctl: store answered %d of %d names", len(got), len(rest))
	}
	for j, i := range at {
		if present[i] = got[j]; got[j] {
			s.knownPresent.add(gen, rest[j])
		}
	}
	return present, nil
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

// serveOp stores one object of the op log: Type is the kind ("operations" or "views") and SHA the ID.
func serveOp(ctx context.Context, s store.OpObjectStore, rq request) any {
	data, err := base64.StdEncoding.DecodeString(rq.Data)
	if err != nil {
		return invalid("ctl: data is not base64: %v", err)
	}
	if err := s.PutOp(ctx, rq.Type, rq.SHA, data); err != nil {
		return storeFail(err)
	}
	return empty{}
}

// objectReadBudget bounds a store read that outlives its callers, so a stalled store cannot hold the name of an object.
const objectReadBudget = 30 * time.Second

// fromCache reports for each blob whether the node cache may answer for it. The repositories of a node share the blobs of
// the cache, so a held blob needs the word of the store that the repository of this mount has it. Without that word the
// blob is a miss, and the read of the store that follows gives the error.
func (s *Server) fromCache(ctx context.Context, shas []gitpack.SHA) []bool {
	may := make([]bool, len(shas))
	var held []gitpack.SHA
	var at []int
	for i, sha := range shas {
		if f, ok := s.Cache.OpenHeld(sha); ok {
			f.Close()
			held, at = append(held, sha), append(at, i)
		}
	}
	got, err := s.present(ctx, held)
	if err != nil {
		return may
	}
	for j, i := range at {
		may[i] = got[j]
	}
	return may
}

func (s *Server) openHeld(sha gitpack.SHA, may bool) (store.BlobFile, bool) {
	if !may {
		return store.BlobFile{}, false
	}
	return s.Cache.OpenHeld(sha)
}

// heldObject reads a blob or a tree from the node cache. A blob that does not hash to its name is a miss, because the
// cache checks neither the hash nor the size of a held blob.
func (s *Server) heldObject(ctx context.Context, sha gitpack.SHA) (gitpack.Type, []byte, bool) {
	may := s.fromCache(ctx, []gitpack.SHA{sha})
	if f, ok := s.openHeld(sha, may[0]); ok {
		defer f.Close()
		if f.N > gitpack.MaxObjectBytes {
			return 0, nil, false
		}
		data := make([]byte, f.N)
		if _, err := io.ReadFull(io.NewSectionReader(f.F, f.Off, f.N), data); err == nil && gitpack.Hash(gitpack.Blob, data) == sha {
			return gitpack.Blob, data, true
		}
	}
	if t := s.Cache.CachedTree(context.Background(), sha); t != nil {
		data := store.EncodeTree(t.Entries)
		if gitpack.Hash(gitpack.Tree, data) == sha {
			return gitpack.Tree, data, true
		}
	}
	return 0, nil, false
}

// fetchObject reads one object from the store, once for all the callers that ask for it at the same time. The read does
// not end with the request that began it.
func (s *Server) fetchObject(ctx context.Context, sha gitpack.SHA) (cachedObject, error) {
	ch := s.flight.DoChan(sha.String(), func() (any, error) {
		gen, largeGen := s.knownPresent.generation(), s.large.generation()
		rctx, cancel := context.WithTimeout(store.WithSizeRefusal(context.WithoutCancel(ctx)), objectReadBudget)
		defer cancel()
		t, data, err := s.Store.Object(rctx, sha)
		if err != nil {
			if StoreCode(err) == CodeObjectTooLarge {
				s.large.add(largeGen, sha)
			}
			return nil, err
		}
		if h := gitpack.Hash(t, data); h != sha {
			return nil, fmt.Errorf("ctl: store answered %s for the object %s", h, sha)
		}
		s.known.add(sha, t, data)
		s.knownPresent.add(gen, sha)
		return cachedObject{t, data}, nil
	})
	select {
	case r := <-ch:
		if r.Err != nil {
			return cachedObject{}, r.Err
		}
		return r.Val.(cachedObject), nil
	case <-ctx.Done():
		return cachedObject{}, ctx.Err()
	}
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
		if s.large.has(shas[0]) {
			return newFailure(CodeObjectTooLarge, fmt.Sprintf("ctl: the blob is over %d bytes", gitpack.MaxObjectBytes))
		}
		if t, data, ok := s.heldObject(ctx, shas[0]); ok {
			return objectAnswer{t.String(), base64.StdEncoding.EncodeToString(data)}
		}
		if h := s.history(); h != nil {
			if t, data, ok := h.Object(shas[0]); ok && gitpack.Hash(t, data) == shas[0] {
				s.known.add(shas[0], t, data)
				return objectAnswer{t.String(), base64.StdEncoding.EncodeToString(data)}
			}
		}
		o, err := s.fetchObject(ctx, shas[0])
		if err != nil {
			return storeFail(err)
		}
		return objectAnswer{o.t.String(), base64.StdEncoding.EncodeToString(o.data)}
	case "put":
		shas, err := s.putObjects(ctx, []api.Object{{Type: rq.Type, Data: rq.Data}})
		if err != nil {
			return *err
		}
		return shaAnswer{shas[0]}
	}
	shas, err := s.putObjects(ctx, rq.Objects)
	if err != nil {
		return *err
	}
	return shasAnswer{shas}
}

func (s *Server) putObjects(ctx context.Context, in []api.Object) ([]string, *failure) {
	gen := s.knownPresent.generation()
	objs, names, shas, bad := decodeObjects(in)
	if bad != nil {
		return nil, bad
	}
	// Only its own name proves an object: a commit that is present says nothing of its tree, so each object is looked up.
	var missing []gitpack.Object
	for i, o := range objs {
		if !s.knownPresent.has(names[i]) {
			missing = append(missing, o)
		}
	}
	// A has request for the rest would cost more than the uploads that it saves: a name that the store lacks is its
	// slowest answer, and most of these objects are new.
	if len(missing) > 0 {
		if err := s.Store.PutObjects(ctx, missing); err != nil {
			f := storeFail(err)
			return nil, &f
		}
	}
	s.keepObjects(gen, objs, names)
	return shas, nil
}

func decodeObjects(in []api.Object) ([]gitpack.Object, []gitpack.SHA, []string, *failure) {
	if len(in) > maxObjects {
		f := tooMany()
		return nil, nil, nil, &f
	}
	objs := make([]gitpack.Object, len(in))
	names := make([]gitpack.SHA, len(in))
	shas := make([]string, len(in))
	for i, o := range in {
		t := gitpack.ParseType(o.Type)
		if t == 0 {
			f := invalid("ctl: object type %q", o.Type)
			return nil, nil, nil, &f
		}
		data, err := base64.StdEncoding.DecodeString(o.Data)
		if err != nil {
			f := invalid("ctl: data is not base64: %v", err)
			return nil, nil, nil, &f
		}
		if len(data) > gitpack.MaxObjectBytes {
			f := newFailure(CodeObjectTooLarge, fmt.Sprintf("ctl: an object is over %d bytes", gitpack.MaxObjectBytes))
			return nil, nil, nil, &f
		}
		objs[i] = gitpack.Object{Type: t, Data: data}
		names[i] = gitpack.Hash(t, data)
		shas[i] = names[i].String()
	}
	return objs, names, shas, nil
}

func (s *Server) keepObjects(gen uint64, objs []gitpack.Object, names []gitpack.SHA) {
	var blobNames []gitpack.SHA
	var blobs [][]byte
	for i, o := range objs {
		if o.Type != gitpack.Blob {
			s.known.add(names[i], o.Type, o.Data)
			continue
		}
		blobNames, blobs = append(blobNames, names[i]), append(blobs, o.Data)
	}
	s.knownPresent.add(gen, names...)
	if s.Cache != nil {
		_ = s.Cache.KeepVerified(blobNames, blobs)
	}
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
	if h := s.history(); h != nil {
		if held, ok := h.Walk(shas[0], limit); ok {
			return s.walkReply(held)
		}
	}
	commits, err := w.CommitWalk(ctx, shas[0], limit)
	if errors.Is(err, store.ErrNoCommitWalk) {
		return newFailure(CodeUnknownOp, "unknown op")
	}
	if err != nil {
		return storeFail(err)
	}
	return s.walkReply(commits)
}

func (s *Server) walkReply(commits []gitpack.Object) walkAnswer {
	out := walkAnswer{Objects: make([]api.Object, len(commits))}
	for i, c := range commits {
		s.known.add(gitpack.Hash(gitpack.Commit, c.Data), gitpack.Commit, c.Data)
		out.Objects[i] = api.Object{Type: gitpack.Commit.String(), Data: base64.StdEncoding.EncodeToString(c.Data)}
	}
	return out
}

const (
	treesReplyBytes   = 16 << 20
	treesReplyBudget  = 96 << 20
	treesReplyFactor  = 3
	treesRootFloor    = 1 << 20
	treesWait         = 3 * time.Second
	treesEntriesBound = store.DefaultPrefetchTreeEntries
)

// treeReplies counts the bytes that the replies of trees hold in this process, whatever the number of servers.
var treeReplies atomic.Int64

// treesAnswer is the answer of trees. The server calls release after it has written the answer, so that the budget
// covers the bytes until they leave the daemon.
type treesAnswer struct {
	walkAnswer
	release func()
}

// trees answers the tree objects below one root tree in breadth-first order, each tree once, as many as fit in the
// reply bound and at least the root, and keeps them for get. The daemon reads them with one tree index request, or
// in bulk when the store has no index, so a client that walks a whole tree needs no store read for each directory.
// A tree that the reply leaves out stays for get. The work is an optimisation for the client, so it is short: the
// request fails as busy when the reply budget is taken or the prefetch takes more than treesWait, and the client
// reads the trees one at a time. Replies share one memory budget that counts the base64 text and the encoder buffer
// of each, and holds it until the server has written the reply.
func (s *Server) trees(ctx context.Context, rq request) any {
	shas, bad := parseSHAs([]string{rq.SHA})
	if bad != nil {
		return *bad
	}
	if s.Cache == nil {
		return newFailure(CodeUnknownOp, "unknown op")
	}
	bound := int64(treesReplyBytes)
	if rq.MaxSize > 0 && rq.MaxSize < bound {
		bound = rq.MaxSize
	}
	held := max(bound, treesRootFloor) * treesReplyFactor
	if treeReplies.Add(held) > treesReplyBudget {
		treeReplies.Add(-held)
		return newFailure(CodeBusy, "ctl: the trees replies in flight hold the memory budget")
	}
	done := false
	defer func() {
		if !done {
			treeReplies.Add(-held)
		}
	}()
	ctx, cancel := context.WithTimeout(ctx, treesWait)
	defer cancel()
	var datas [][]byte
	var names []gitpack.SHA
	for prefetched := false; ; prefetched = true {
		var hole bool
		var fail *failure
		datas, names, hole, fail = s.collectTrees(ctx, shas[0], bound, &held, !prefetched)
		if fail != nil {
			return *fail
		}
		if !hole {
			break
		}
		if _, err := s.Cache.PrefetchTrees(ctx, shas[0], treesEntriesBound); err != nil {
			if errors.Is(err, context.DeadlineExceeded) {
				return newFailure(CodeBusy, "ctl: the trees prefetch is busy")
			}
			return storeFail(err)
		}
	}
	if len(datas) == 0 {
		return newFailure(CodeInternal, "ctl: the root tree does not hash to its name")
	}
	out := walkAnswer{Objects: make([]api.Object, len(datas))}
	for i, data := range datas {
		s.known.add(names[i], gitpack.Tree, data)
		out.Objects[i] = api.Object{Type: gitpack.Tree.String(), Data: base64.StdEncoding.EncodeToString(data)}
	}
	done = true
	return treesAnswer{out, func() { treeReplies.Add(-held) }}
}

func (s *Server) collectTrees(ctx context.Context, root gitpack.SHA, bound int64, held *int64, stopAtHole bool) (datas [][]byte, names []gitpack.SHA, hole bool, fail *failure) {
	var total int64
	queue := []gitpack.SHA{root}
	seen := map[gitpack.SHA]struct{}{root: {}}
	for len(queue) > 0 {
		if err := ctx.Err(); err != nil {
			f := newFailure(CodeBusy, "ctl: the trees request ended")
			return nil, nil, false, &f
		}
		sha := queue[0]
		queue = queue[1:]
		data, kids, ok := s.heldTree(sha)
		if !ok {
			if stopAtHole {
				return nil, nil, true, nil
			}
			continue
		}
		size := int64(len(data))
		if len(datas) > 0 && total+size > bound {
			break
		}
		if len(datas) == 0 {
			if need := size * treesReplyFactor; need > *held {
				if treeReplies.Add(need-*held) > treesReplyBudget {
					treeReplies.Add(-(need - *held))
					f := newFailure(CodeBusy, "ctl: the trees replies in flight hold the memory budget")
					return nil, nil, false, &f
				}
				*held = need
			}
		}
		total += size
		datas, names = append(datas, data), append(names, sha)
		for _, k := range kids {
			if _, dup := seen[k]; !dup {
				seen[k] = struct{}{}
				queue = append(queue, k)
			}
		}
	}
	return datas, names, false, nil
}

func (s *Server) heldTree(sha gitpack.SHA) ([]byte, []gitpack.SHA, bool) {
	if o, ok := s.known.get(sha); ok && o.t == gitpack.Tree && gitpack.Hash(gitpack.Tree, o.data) == sha {
		if kids, ok := treeDirs(o.data); ok {
			return o.data, kids, true
		}
	}
	t := s.Cache.CachedTree(context.Background(), sha)
	if t == nil {
		return nil, nil, false
	}
	data := store.EncodeTree(t.Entries)
	if gitpack.Hash(gitpack.Tree, data) != sha {
		return nil, nil, false
	}
	var kids []gitpack.SHA
	for _, e := range t.Entries {
		if e.IsDir() {
			kids = append(kids, e.SHA)
		}
	}
	return data, kids, true
}

func treeDirs(data []byte) ([]gitpack.SHA, bool) {
	var kids []gitpack.SHA
	for len(data) > 0 {
		sp := bytes.IndexByte(data, ' ')
		if sp < 0 {
			return nil, false
		}
		nul := bytes.IndexByte(data[sp:], 0)
		if nul < 0 || len(data) < sp+nul+1+len(gitpack.SHA{}) {
			return nil, false
		}
		rest := data[sp+nul+1:]
		if string(data[:sp]) == "40000" {
			kids = append(kids, gitpack.SHA(rest[:len(gitpack.SHA{})]))
		}
		data = rest[len(gitpack.SHA{}):]
	}
	return kids, true
}
