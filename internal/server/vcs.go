package server

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/internal/bucket"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/refname"
	"go.majorcontext.com/motte/internal/store"
	"go.majorcontext.com/motte/meta"
)

const (
	smallBodyMax = 1 << 20
	blobsMax     = 4096
	treeDefault  = 4096
	opBodyMax    = store.MaxOpBytes*4/3 + 1024
	packBodyMax  = (store.MaxPackBytes+store.MaxIdxBytes)*4/3 + 4096
)

func (s *Server) registerStorePlane(mux *http.ServeMux) {
	reader := []grant.Scope{grant.ScopeNode, grant.ScopeRead}
	refs := []grant.Scope{grant.ScopeNode, grant.ScopeRead, grant.ScopeMerge}
	refWriter := []grant.Scope{grant.ScopeNode, grant.ScopeMerge}
	node := []grant.Scope{grant.ScopeNode}
	s.handle(mux, "GET /v1/vcs/commits/{sha}", s.fromHome(s.getCommit, pathCommit), reader...)
	s.handle(mux, "GET /v1/vcs/trees/{sha}", s.getTrees, reader...)
	s.handle(mux, "GET /v1/vcs/commit-walk/{sha}", s.fromHome(s.getCommitWalk, pathCommit), reader...)
	s.handle(mux, "GET /v1/vcs/tree-index/{sha}", s.getTreeIndex, reader...)
	s.handle(mux, "GET /v1/vcs/objects/{sha}", s.getObject, reader...)
	s.handle(mux, "POST /v1/vcs/blobs/batch", s.getBlobs, reader...)
	s.handle(mux, "GET /v1/vcs/refs", s.listRefs, refs...)
	s.handle(mux, "GET /v1/vcs/refs/{name...}", s.getRef, refs...)
	s.handle(mux, "POST /v1/vcs/objects/has", s.hasObjects, grant.ScopeNode, grant.ScopeRead, grant.ScopeImport)
	s.handle(mux, "POST /v1/vcs/objects", s.putObjects, node...)
	s.handle(mux, "PUT /v1/vcs/ops/{kind}/{id}", s.putOp, node...)
	s.handle(mux, "GET /v1/vcs/ops/{kind}/{id}", s.getOp, node...)
	s.handle(mux, "GET /v1/vcs/op-heads", s.getOpHeads, node...)
	s.handle(mux, "PUT /v1/vcs/op-heads", s.swapOpHeads, node...)
	s.handle(mux, "PUT /v1/vcs/workspace", s.setWorkspace, node...)
	s.handle(mux, "GET /v1/vcs/layers", s.listLayers, reader...)
	s.handle(mux, "GET /v1/vcs/layers/{key}", s.getLayer, reader...)
	s.handle(mux, "PUT /v1/vcs/layers/{key}", s.putLayer, node...)
	s.handle(mux, "POST /v1/vcs/layers/{key}/chunks", s.claimLayerChunks, node...)
	s.handle(mux, "GET /v1/vcs/layers/{key}/chunks", s.getLayerChunks, reader...)
	s.handle(mux, "PUT /v1/vcs/layers/{key}/chunks", s.putLayerChunks, node...)
	s.handle(mux, "GET /v1/vcs/layer-chunks/{name}", s.getLayerChunk, reader...)
	s.handle(mux, "PUT /v1/vcs/layer-chunks/{name}", s.putLayerChunk, node...)
	s.handle(mux, "PUT /v1/vcs/refs/{name...}", s.swapRef, refWriter...)
	s.handle(mux, "DELETE /v1/vcs/refs/{name...}", s.deleteRef, refWriter...)
	s.handle(mux, "PUT /v1/vcs/packs/{pack_id}", s.importPack, grant.ScopeImport)
	s.handle(mux, "GET /v1/vcs/upstream/{branch...}", s.getUpstream, grant.ScopeImport)
	s.handle(mux, "PUT /v1/vcs/upstream/{branch...}", s.setUpstream, grant.ScopeImport)
	s.handle(mux, "GET /v1/vcs/history-mark", s.getHistoryMark, grant.ScopeImport)
	s.handle(mux, "PUT /v1/vcs/history-mark", s.setHistoryMark, grant.ScopeImport)
	s.handle(mux, "PUT /v1/vcs/blobs/{sha}", s.putBlob, grant.ScopeNode, grant.ScopeImport)
	s.handle(mux, "GET /v1/vcs/blobs/{sha}", s.getBlob, reader...)
	s.handle(mux, "POST /v1/vcs/blobs/stream", s.streamBlobs, reader...)
	s.handle(mux, "POST /v1/vcs/copy", s.sendCopy)
	if s.search {
		s.handle(mux, "POST /v1/vcs/search", s.fromHome(s.searchTree, bodyCommit), reader...)
	}
	if s.historyPack {
		s.handle(mux, "GET /v1/vcs/history-pack/{sha}", s.fromHome(s.getHistoryPack, pathCommit), reader...)
	}
	if s.small != nil {
		s.noLive["POST /v1/vcs/commit-small"] = true
		s.handle(mux, "POST /v1/vcs/commit-small", s.commitSmall, node...)
		s.handle(mux, "GET /v1/vcs/commit-small/{id}", s.smallOutcome, node...)
		s.handle(mux, "POST /v1/vcs/drain", s.drainHint, node...)
	}
	if s.history {
		s.handle(mux, "GET /v1/vcs/diff", s.fromHome(s.getDiff, queryCommits), reader...)
		s.handle(mux, "GET /v1/vcs/log/{sha}", s.fromHome(s.getLog, pathCommit), reader...)
		s.handle(mux, "POST /v1/vcs/merge-base", s.fromHome(s.postMergeBase, bodyCommits), reader...)
	}
}

func b64(data []byte) string { return base64.StdEncoding.EncodeToString(data) }

func unb64(s string) ([]byte, error) {
	b, err := base64.StdEncoding.DecodeString(s)
	if err != nil {
		return nil, store.ErrInvalid
	}
	return b, nil
}

func parseSHA(s string) (gitpack.SHA, error) {
	sha, err := gitpack.ParseSHA(s)
	if err != nil {
		return sha, store.ErrInvalid
	}
	return sha, nil
}

func parseSHAs(in []string) ([]gitpack.SHA, error) {
	if len(in) > blobsMax {
		return nil, store.ErrTooLarge
	}
	return storedSHAs(in)
}

// storedSHAs is parseSHAs for names that do not come from one request, so nothing bounds their number here.
func storedSHAs(in []string) ([]gitpack.SHA, error) {
	out := make([]gitpack.SHA, len(in))
	for i, h := range in {
		var err error
		if out[i], err = parseSHA(h); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// lowerHex reports whether s is lowercase hex of lo to hi digits.
func lowerHex(s string, lo, hi int) bool {
	if len(s) < lo || len(s) > hi {
		return false
	}
	for _, c := range s {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func refName(r *http.Request) (string, error) {
	name := r.PathValue("name")
	if !refname.Valid(name) {
		return "", store.ErrInvalid
	}
	return name, nil
}

func (s *Server) getCommit(w http.ResponseWriter, r *http.Request, c call) error {
	release, err := s.reserve(r, reserveRead)
	if err != nil {
		return err
	}
	hold := s.holding(r, reserveRead, release)
	defer hold.drop()
	sha, err := parseSHA(r.PathValue("sha"))
	if err != nil {
		return err
	}
	info, err := s.objects.Commit(r.Context(), c.repo, sha, func(size int64) error { return hold.grow(readCost(size, 3)) })
	if err != nil {
		return err
	}
	parents := make([]string, len(info.Parents))
	for i, p := range info.Parents {
		parents[i] = p.String()
	}
	s.writeJSON(w, http.StatusOK, api.Commit{Tree: info.Tree.String(), Time: info.Time.Format(time.RFC3339), Parents: parents})
	return nil
}

// Bounds of one commit walk: the most commits, and the bytes that it returns. A walk that reaches the byte bound returns
// what it has. The reservation grows with the commit data that the walk holds (the raw commits, their base64 and the buffer of the
// answer) plus the footprint of the next read, and it grows again to cover the answer before the answer is built.
const (
	maxCommitWalk      = 2000
	defaultCommitWalk  = store.WalkDefaultLimit
	maxCommitWalkBytes = store.WalkDefaultBytes
	commitWalkCost     = 5
)

func (s *Server) getCommitWalk(w http.ResponseWriter, r *http.Request, c call) error {
	release, err := s.reserve(r, s.limits.TreeReserve)
	if err != nil {
		return err
	}
	hold := s.holding(r, s.limits.TreeReserve, release)
	defer hold.drop()
	sha, err := parseSHA(r.PathValue("sha"))
	if err != nil {
		return err
	}
	limit := defaultCommitWalk
	if v := r.URL.Query().Get("limit"); v != "" {
		if limit, err = strconv.Atoi(v); err != nil || limit < 1 || limit > maxCommitWalk {
			return store.ErrInvalid
		}
	}
	cost := func(held, footprint int64) int64 { return readCost(footprint, 3) + commitWalkCost*held }
	grow := func(held, footprint int64) error { return hold.grow(cost(held, footprint)) }
	near := &store.Near{
		Tips: func(ctx context.Context) []gitpack.SHA { return s.walkTips(ctx, c.repo) },
		Room: func(held, footprint int64) bool { return hold.tryGrow(cost(held, footprint)) },
	}
	commits, err := s.objects.CommitWalkNear(r.Context(), c.repo, sha, limit, maxCommitWalkBytes, grow, near)
	if err != nil {
		return err
	}
	var held int64
	for _, cm := range commits {
		held += int64(len(cm.Data))
	}
	if err := hold.grow(commitWalkCost * held); err != nil {
		return err
	}
	out := api.CommitWalk{Commits: make([]api.Object, len(commits))}
	for i, cm := range commits {
		out.Commits[i] = api.Object{Type: gitpack.Commit.String(), Data: b64(cm.Data)}
	}
	s.writeJSON(w, http.StatusOK, out)
	return nil
}

func (s *Server) getTrees(w http.ResponseWriter, r *http.Request, c call) error {
	release, err := s.reserve(r, s.limits.TreeReserve)
	if err != nil {
		return err
	}
	hold := s.holding(r, s.limits.TreeReserve, release)
	defer hold.drop()
	first := true
	grow := func(treeBytes int64) error {
		if treeBytes > s.limits.LayerBulkBytes && !first {
			return store.ErrBulkStop
		}
		first = false
		return hold.grow(s.treeCost(treeBytes))
	}
	sha, err := parseSHA(r.PathValue("sha"))
	if err != nil {
		return err
	}
	limit := treeDefault
	if v := r.URL.Query().Get("max_entries"); v != "" {
		if limit, err = strconv.Atoi(v); err != nil || limit < 1 || limit > s.limits.LayerBulk {
			return store.ErrInvalid
		}
	}
	trees, err := s.objects.TreeBulk(r.Context(), c.repo, sha, limit, grow)
	if err != nil {
		return err
	}
	out := api.Trees{Trees: make([]api.Tree, 0, len(trees))}
	for _, t := range trees {
		vt := api.Tree{SHA: t.SHA.String(), Entries: make([]api.TreeEntry, 0, len(t.Entries))}
		for _, e := range t.Entries {
			vt.Entries = append(vt.Entries, api.TreeEntry{Name: b64([]byte(e.Name)), Mode: strconv.FormatUint(uint64(e.Mode), 8), SHA: e.SHA.String(), Size: e.Size})
		}
		out.Trees = append(out.Trees, vt)
	}
	s.writeJSON(w, http.StatusOK, out)
	return nil
}

func (s *Server) getTreeIndex(w http.ResponseWriter, r *http.Request, c call) error {
	release, err := s.reserve(r, reserveRead)
	if err != nil {
		return err
	}
	hold := s.holding(r, reserveRead, release)
	defer hold.drop()
	sha, err := parseSHA(r.PathValue("sha"))
	if err != nil {
		return err
	}
	b, err := s.objects.TreeIndex(r.Context(), c.repo, sha, hold.grow, hold.drop)
	if err != nil {
		return err
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.Itoa(len(b)))
	_, err = w.Write(b)
	return err
}

func (s *Server) getBlobs(w http.ResponseWriter, r *http.Request, c call) error {
	var req api.BlobsRequest
	if err := s.decodeBody(w, r, smallBodyMax, &req); err != nil {
		return err
	}
	shas, err := parseSHAs(req.SHAs)
	if err != nil {
		return err
	}
	ctx, line := r.Context(), laneSmall
	if len(shas) > smallBlobs {
		ctx, line = bucket.WithBulk(ctx, true), laneBulk
	}
	hold, err := s.holdIn(r, line, reserveBlobs)
	if err != nil {
		return err
	}
	defer hold.drop()
	blobs, err := s.objects.Blobs(ctx, c.repo, shas, func(size int64) error { return hold.grow(readCost(size, 5) + store.ReadAheadBytes) })
	if err != nil {
		return err
	}
	out := api.Blobs{Blobs: make([]string, len(blobs))}
	for i, b := range blobs {
		out.Blobs[i] = b64(b)
	}
	s.writeJSON(w, http.StatusOK, out)
	return nil
}

func (s *Server) streamBlobs(w http.ResponseWriter, r *http.Request, c call) error {
	var req api.BlobsRequest
	if err := s.decodeBody(w, r, smallBodyMax, &req); err != nil {
		return err
	}
	shas, err := parseSHAs(req.SHAs)
	if err != nil {
		return err
	}
	// The first blob of a long stream is the one that a reader waits for, and the others are read ahead for it. So only
	// the others wait with the bulk requests, and only they need memory for the read-ahead.
	pool, line, ahead := store.BlobPool{}, laneSmall, int64(store.ReadAheadBytes)
	long := len(shas) > smallBlobs
	if long {
		line, ahead = laneHead, 0
	}
	hold, err := s.holdIn(r, line, reserveRead+ahead)
	if err != nil {
		return err
	}
	defer func() { hold.drop() }()
	out := bufio.NewWriterSize(w, 64<<10)
	rc := http.NewResponseController(w)
	started := false
	start := func() {
		if !started {
			w.Header().Set("Content-Type", api.BlobStreamType)
			w.WriteHeader(http.StatusOK)
			started = true
		}
	}
	if len(shas) == 0 {
		start()
	}
	first, pending := true, 0
	send := func(sha gitpack.SHA, data []byte) error {
		start()
		if err := api.WriteBlobFrame(out, sha, data); err != nil {
			return err
		}
		if pending += len(data) + 25; !first && pending < 32<<10 {
			return nil
		}
		first, pending = false, 0
		if err := out.Flush(); err != nil {
			return err
		}
		_ = rc.Flush()
		return nil
	}
	if long {
		pool.AfterFirst = func(ctx context.Context) (_ context.Context, err error) {
			hold.drop()
			ahead = store.ReadAheadBytes
			hold, err = s.holdIn(r, laneBulk, reserveRead+ahead)
			return bucket.WithBulk(ctx, true), err
		}
	}
	err = s.objects.BlobsEachWith(r.Context(), c.repo, shas, func(size int64) error { return hold.grow(readCost(size, 3) + ahead) }, pool, send)
	if err != nil && !started {
		return err
	}
	if err != nil {
		if clientCanceled(r, err) {
			panic(http.ErrAbortHandler)
		}
		_ = api.WriteErrorFrame(out, s.streamError(r, err))
	} else {
		_ = api.WriteEndFrame(out)
	}
	_ = out.Flush()
	_ = rc.Flush()
	return nil
}

func (s *Server) hasObjects(w http.ResponseWriter, r *http.Request, c call) error {
	var req api.HasRequest
	if err := s.decodeBody(w, r, smallBodyMax, &req); err != nil {
		return err
	}
	release, err := s.reserve(r, reserveHas)
	if err != nil {
		return err
	}
	defer release()
	shas, err := parseSHAs(req.SHAs)
	if err != nil {
		return err
	}
	trace.SpanFromContext(r.Context()).SetAttributes(attribute.Int("shas", len(shas)))
	present, err := s.objects.Has(r.Context(), c.repo, shas)
	if err != nil {
		return err
	}
	s.writeJSON(w, http.StatusOK, api.Has{Present: present})
	return nil
}

// aheadReader hands the decoder short reads and fails with store.ErrTooLarge when the decoder holds more than
// the decode window of unparsed text, so one huge element cannot grow its buffer.
type aheadReader struct {
	r      io.Reader
	dec    *json.Decoder
	n      int64
	window int64
	// failed makes the refusal stick, because the decoder can read again after an error.
	failed bool
}

func (a *aheadReader) Read(p []byte) (int, error) {
	if a.failed {
		return 0, store.ErrTooLarge
	}
	n, err := a.r.Read(p[:min(len(p), 64<<10)])
	a.n += int64(n)
	if a.n-a.dec.InputOffset() > a.window {
		a.failed = true
		return 0, store.ErrTooLarge
	}
	return n, err
}

func decodeFailure(err error) error {
	if errors.Is(err, store.ErrTooLarge) {
		return store.ErrTooLarge
	}
	return store.ErrInvalid
}

// decodeObjects reads {"objects":[...]} one object at a time, so a body full
// of empty objects is refused at the object limit before it is decoded.
func decodeObjects(body []byte, l Limits) ([]gitpack.Object, error) {
	ahead := &aheadReader{r: bytes.NewReader(body), window: l.DecodeWindow}
	dec := json.NewDecoder(ahead)
	ahead.dec = dec
	var objs []gitpack.Object
	if t, err := dec.Token(); err != nil || t != json.Delim('{') {
		return nil, decodeFailure(err)
	}
	for dec.More() {
		key, err := dec.Token()
		if err != nil {
			return nil, decodeFailure(err)
		}
		if key != "objects" {
			var skip json.RawMessage
			if err := dec.Decode(&skip); err != nil {
				return nil, decodeFailure(err)
			}
			continue
		}
		if t, err := dec.Token(); err != nil || t != json.Delim('[') {
			return nil, decodeFailure(err)
		}
		for dec.More() {
			if len(objs) >= store.MaxBatch {
				return nil, store.ErrInvalid
			}
			var o api.Object
			if err := dec.Decode(&o); err != nil {
				return nil, decodeFailure(err)
			}
			data, err := unb64(o.Data)
			if err != nil {
				return nil, err
			}
			if len(data) > l.Object {
				return nil, store.ErrTooLarge
			}
			objs = append(objs, gitpack.Object{Type: gitpack.ParseType(o.Type), Data: data})
		}
		if _, err := dec.Token(); err != nil {
			return nil, decodeFailure(err)
		}
	}
	if t, err := dec.Token(); err != nil || t != json.Delim('}') {
		return nil, decodeFailure(err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, decodeFailure(err)
	}
	return objs, nil
}

func (s *Server) putObjects(w http.ResponseWriter, r *http.Request, c call) error {
	body, release, err := s.receive(w, r, packBodyMax, objectsCost)
	if err != nil {
		return err
	}
	defer release()
	objs, err := decodeObjects(body, s.limits)
	if err != nil {
		return err
	}
	names, err := s.objects.PutObjects(r.Context(), c.repo, objs)
	if err != nil {
		return err
	}
	out := api.PutObjectsResponse{SHAs: make([]string, len(names))}
	for i, n := range names {
		out.SHAs[i] = n.String()
	}
	s.writeJSON(w, http.StatusOK, out)
	return nil
}

func (s *Server) getObject(w http.ResponseWriter, r *http.Request, c call) error {
	release, err := s.reserve(r, reserveRead)
	if err != nil {
		return err
	}
	hold := s.holding(r, reserveRead, release)
	defer hold.drop()
	sha, err := parseSHA(r.PathValue("sha"))
	if err != nil {
		return err
	}
	rd, err := s.objects.Reader(r.Context(), c.repo)
	if err != nil {
		return err
	}
	t, data, err := rd.GetSized(r.Context(), sha, func(size int64) error { return hold.grow(readCost(size, 5)) })
	if err != nil {
		return err
	}
	s.writeJSON(w, http.StatusOK, api.Object{Type: t.String(), Data: b64(data)})
	return nil
}

func (s *Server) importPack(w http.ResponseWriter, r *http.Request, c call) error {
	if err := s.takesObjects(r.Context(), c); err != nil {
		return err
	}
	body, release, err := s.receive(w, r, packBodyMax, packCost)
	if err != nil {
		return err
	}
	defer release()
	var req api.ImportPackRequest
	if err := decodeJSON(body, &req); err != nil {
		return err
	}
	idx, err := unb64(req.Index)
	if err != nil {
		return err
	}
	pack, err := unb64(req.Pack)
	if err != nil {
		return err
	}
	if c.fromServer() {
		if err := s.objects.ImportWhole(r.Context(), c.repo, r.PathValue("pack_id"), idx, pack); err != nil {
			return err
		}
		s.writeJSON(w, http.StatusOK, api.ImportedPack{Whole: true})
		return nil
	}
	if err := s.objects.ImportPack(r.Context(), c.repo, r.PathValue("pack_id"), idx, pack); err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

func (s *Server) getOp(w http.ResponseWriter, r *http.Request, c call) error {
	span := trace.SpanFromContext(r.Context())
	kind, id := store.OpKind(r.PathValue("kind")), r.PathValue("id")
	start := time.Now()
	data, done, err := s.objects.CachedOp(r.Context(), c.claims.WS, kind, id)
	if err != nil {
		return err
	}
	span.SetAttributes(attribute.Bool("op_cached", done != nil))
	if done != nil {
		defer done()
		span.SetAttributes(attribute.Int64("reserve_wait_us", time.Since(start).Microseconds()))
		start = time.Now()
		writeOp(w, data)
	} else {
		start = time.Now()
		release, err := s.reserve(r, reserveOp)
		span.SetAttributes(attribute.Int64("reserve_wait_us", time.Since(start).Microseconds()))
		if err != nil {
			return err
		}
		defer release()
		start = time.Now()
		data, err = s.objects.GetOpIn(r.Context(), c.repo, c.claims.WS, kind, id)
		span.SetAttributes(attribute.Int64("get_us", time.Since(start).Microseconds()))
		if err != nil {
			return err
		}
		start = time.Now()
		s.writeJSON(w, http.StatusOK, api.OpObject{Data: b64(data)})
	}
	span.SetAttributes(attribute.Int("op_bytes", len(data)), attribute.Int64("write_us", time.Since(start).Microseconds()))
	return nil
}

// writeOp writes the JSON of api.OpObject that writeJSON writes, with the base64 text encoded straight into w and no
// copy of data. The buffer makes each write a whole chunk, so the stall deadline of a chunk still bounds a slow reader.
func writeOp(w http.ResponseWriter, data []byte) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	bw := bufio.NewWriterSize(w, writeChunk)
	_, _ = bw.WriteString(`{"data":"`)
	enc := base64.NewEncoder(base64.StdEncoding, bw)
	_, _ = enc.Write(data)
	_ = enc.Close()
	_, _ = bw.WriteString("\"}\n")
	_ = bw.Flush()
}

func (s *Server) putOp(w http.ResponseWriter, r *http.Request, c call) error {
	body, release, err := s.receive(w, r, opBodyMax, opCost)
	if err != nil {
		return err
	}
	defer release()
	var req api.OpObject
	if err := decodeJSON(body, &req); err != nil {
		return err
	}
	data, err := unb64(req.Data)
	if err != nil {
		return err
	}
	live := func(ctx context.Context) error {
		if err := s.fenced(c.claims).Live(ctx, c.claims.WS, c.claims.Epoch, c.claims.Repo); errors.Is(err, meta.ErrRepoDeleted) {
			return err
		}
		return nil
	}
	if err := s.objects.PutOpLive(r.Context(), c.claims.WS, store.OpKind(r.PathValue("kind")), r.PathValue("id"), data, live); err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

func (s *Server) getOpHeads(w http.ResponseWriter, r *http.Request, c call) error {
	h, err := s.index.OpHeads(r.Context(), c.claims.WS)
	if err != nil {
		return err
	}
	s.writeJSON(w, http.StatusOK, opHeadsView(h))
	return nil
}

func (s *Server) swapOpHeads(w http.ResponseWriter, r *http.Request, c call) error {
	var req api.SwapOpHeadsRequest
	if err := s.decodeBody(w, r, smallBodyMax, &req); err != nil {
		return err
	}
	if len(req.Heads) == 0 || req.ExpectGeneration < 0 {
		return store.ErrInvalid
	}
	h, err := s.fenced(c.claims).SwapOpHeads(r.Context(), c.claims.WS, c.claims.Epoch, c.claims.Repo, req.ExpectGeneration, req.Heads)
	if err != nil {
		return err
	}
	s.writeJSON(w, http.StatusOK, opHeadsView(h))
	return nil
}

func (s *Server) setWorkspace(w http.ResponseWriter, r *http.Request, c call) error {
	var req api.SetWorkspaceRequest
	if err := s.decodeBody(w, r, smallBodyMax, &req); err != nil {
		return err
	}
	if !lowerHex(req.Op, 16, 128) || (len(req.Commit) != 40 && len(req.Commit) != 64) || !lowerHex(req.Commit, 40, 64) || req.Generation <= 0 {
		return store.ErrInvalid
	}
	if err := s.fenced(c.claims).Report(r.Context(), c.claims.WS, c.claims.Epoch, c.claims.Repo, req.Generation, "", req.Op, req.Commit); err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

func (s *Server) listRefs(w http.ResponseWriter, r *http.Request, c call) error {
	refs, err := s.index.Refs(r.Context(), c.claims.Repo)
	closed, err := s.closedRefs(r, c, err)
	if closed != nil {
		s.writeJSON(w, http.StatusOK, api.Refs{Refs: closed})
		return nil
	}
	hr, err := s.homeOf(r.Context(), c.repo, err)
	if hr != nil {
		return s.listHomeRefs(w, r, hr)
	}
	mine, err := s.openingRefs(r.Context(), c, err)
	if mine != nil {
		s.writeJSON(w, http.StatusOK, api.Refs{Refs: mine})
		return nil
	}
	if err != nil {
		return err
	}
	out := api.Refs{Refs: make([]api.Ref, len(refs))}
	for i, ref := range refs {
		out.Refs[i] = refView(ref)
	}
	s.writeJSON(w, http.StatusOK, out)
	return nil
}

func (s *Server) getRef(w http.ResponseWriter, r *http.Request, c call) error {
	name, err := refName(r)
	if err != nil {
		return err
	}
	ref, err := s.index.Ref(r.Context(), c.claims.Repo, name)
	closed, err := s.closedRefs(r, c, err)
	if closed != nil {
		return s.writeRefOf(w, closed, name, map[string]any{"closed": true})
	}
	hr, err := s.homeOf(r.Context(), c.repo, err)
	if hr != nil {
		return s.getHomeRef(w, r, c, hr, name)
	}
	mine, err := s.openingRefs(r.Context(), c, err)
	if mine != nil {
		return s.writeRefOf(w, mine, name, nil)
	}
	if c.fromServer() && (err == nil || errors.Is(err, meta.ErrNotFound)) {
		return s.getRefFromServer(w, r, c, name, ref, err)
	}
	if err != nil {
		return err
	}
	s.writeJSON(w, http.StatusOK, refView(ref))
	return nil
}

// getRefFromServer answers a read of the key of another server, and says whether a write of that key would be refused,
// so that the other server sends no commit for nothing.
func (s *Server) getRefFromServer(w http.ResponseWriter, r *http.Request, c call, name string, ref meta.Ref, missing error) error {
	rules, err := s.index.RefRules(r.Context(), c.claims.Repo)
	if err != nil {
		return err
	}
	_, upstream := upstreamBranch(name)
	out := refView(ref)
	out.Protected = upstream || refname.MatchAny(rules.Protected, name)
	if missing == nil {
		out.Fixed = refname.MatchAny(rules.Fixed, name)
		s.writeJSON(w, http.StatusOK, out)
		return nil
	}
	if !out.Protected {
		return missing
	}
	s.writeError(w, api.CodeNotFound, "not found", map[string]any{"protected": true})
	return nil
}

func (s *Server) swapRef(w http.ResponseWriter, r *http.Request, c call) error {
	name, err := refName(r)
	if err != nil {
		return err
	}
	var req api.SwapRefRequest
	if err := s.decodeBody(w, r, smallBodyMax, &req); err != nil {
		return err
	}
	if req.Expect < 0 || !lowerHex(req.Commit, 40, 40) {
		return store.ErrInvalid
	}
	ref, err := s.writeRefOrHome(r, c, refWrite{Name: name, Expect: req.Expect, SHA: req.Commit})
	if err != nil {
		return err
	}
	s.writeJSON(w, http.StatusOK, refView(ref))
	return nil
}

func (s *Server) deleteRef(w http.ResponseWriter, r *http.Request, c call) error {
	name, err := refName(r)
	if err != nil {
		return err
	}
	expect, err := strconv.ParseInt(r.URL.Query().Get("expect"), 10, 64)
	if err != nil || expect < 1 {
		return store.ErrInvalid
	}
	if _, err := s.writeRefOrHome(r, c, refWrite{Name: name, Expect: expect, Remove: true}); err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}
