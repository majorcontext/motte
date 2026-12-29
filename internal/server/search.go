package server

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"runtime"
	"strconv"
	"sync"
	"time"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/internal/clock"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/store"
	"go.majorcontext.com/motte/internal/treeindex"
	"go.majorcontext.com/motte/search"
	"go.majorcontext.com/motte/search/scan"
	"go.majorcontext.com/motte/search/trigram"
)

const (
	searchScanFiles   = 20000
	searchDeadline    = 10 * time.Second
	searchPathMax     = 4096
	searchEnvelope    = 512
	searchEntryCost   = 160
	searchWindowCost  = search.WindowBytes + search.WindowFiles*96
	searchBlobBound   = 3*gitpack.MaxObjectBytes + store.ReadAheadBytes
	searchBlobPool    = 4 * reserveRead
	searchVerifyBound = searchBlobBound + searchBlobPool
	searchWorkers     = 4
	searchAttempts    = 4
	searchAnswerBytes = 2 * search.MaxAnswerBytes
)

var searchPool = store.BlobPool{Workers: searchWorkers, Bytes: searchBlobPool, Cost: func(size int64) int64 { return readCost(size, 3) }}

// searchRegexes is how many searches of one key run a regular expression at one time: half of the processors, so that
// one key leaves the others to the rest.
func searchRegexes() int64 { return int64(max(runtime.GOMAXPROCS(0)/2, 1)) }

var errSearchMore = errors.New("server: the search needs a larger reservation")

type searchHold struct {
	s        *Server
	held     int64
	fixed    int64
	releases []func()
	need     int64
	resume   int64
}

func (h *searchHold) take(ctx context.Context, n int64) error {
	rel, ok := h.s.objects.TryReserve(n)
	if !ok {
		var err error
		if rel, err = h.s.objects.Reserve(ctx, n); err != nil {
			return err
		}
	}
	h.releases, h.held = []func(){rel}, n
	return nil
}

func (h *searchHold) grow(need int64) error {
	if need <= h.held {
		return nil
	}
	rel, ok := h.s.objects.TryReserve(need - h.held)
	if !ok {
		h.need = max(h.need, need)
		return errSearchMore
	}
	h.releases = append(h.releases, rel)
	h.held = need
	return nil
}

func (h *searchHold) drop() {
	for _, rel := range h.releases {
		rel()
	}
	h.releases, h.held = nil, 0
}

type searchFrame struct {
	entries []treeindex.Entry
	next    int
	plen    int
}

type searchPaths struct {
	byID  map[gitpack.SHA][]treeindex.Entry
	stack []searchFrame
	path  []byte
	out   []search.Candidate
}

func newSearchPaths(trees []treeindex.Tree, root gitpack.SHA) *searchPaths {
	byID := make(map[gitpack.SHA][]treeindex.Entry, len(trees))
	for _, t := range trees {
		byID[t.ID] = t.Entries
	}
	return &searchPaths{byID: byID, stack: []searchFrame{{entries: byID[root]}}, path: make([]byte, 0, searchPathMax)}
}

func (p *searchPaths) step(file func(e treeindex.Entry, plen int) bool) {
	for len(p.stack) > 0 {
		f := &p.stack[len(p.stack)-1]
		if f.next == len(f.entries) {
			p.stack = p.stack[:len(p.stack)-1]
			continue
		}
		e := f.entries[f.next]
		f.next++
		if e.IsDir() {
			p.stack = append(p.stack, searchFrame{entries: p.byID[e.ID], plen: f.plen + len(e.Name) + 1})
			p.path = append(p.path[:f.plen], e.Name...)
			p.path = append(p.path, '/')
			continue
		}
		p.path = append(p.path[:f.plen], e.Name...)
		if !file(e, f.plen+len(e.Name)) {
			return
		}
	}
}

func countFiles(trees []treeindex.Tree, root gitpack.SHA) (files, longest int) {
	p := newSearchPaths(trees, root)
	p.path = nil
	p.stackCount(func(e treeindex.Entry, plen int) {
		if e.Mode == 0o100644 || e.Mode == 0o100755 {
			files++
		}
		longest = max(longest, plen)
	})
	return files, longest
}

func (p *searchPaths) stackCount(file func(e treeindex.Entry, plen int)) {
	for len(p.stack) > 0 {
		f := &p.stack[len(p.stack)-1]
		if f.next == len(f.entries) {
			p.stack = p.stack[:len(p.stack)-1]
			continue
		}
		e := f.entries[f.next]
		f.next++
		if e.IsDir() {
			p.stack = append(p.stack, searchFrame{entries: p.byID[e.ID], plen: f.plen + len(e.Name) + 1})
			continue
		}
		file(e, f.plen+len(e.Name))
	}
}

func (p *searchPaths) Files(context.Context, string) (search.Stream, error) { return p, nil }

func (p *searchPaths) Next(context.Context) ([]search.Candidate, error) {
	p.out = p.out[:0]
	size := 0
	p.step(func(e treeindex.Entry, plen int) bool {
		c := search.Candidate{Entry: search.Entry{Path: string(p.path), Blob: e.ID.String(), Size: e.Size}, Unsearched: e.Mode != 0o100644 && e.Mode != 0o100755}
		size += search.WindowCost(c)
		p.out = append(p.out, c)
		return len(p.out) < search.WindowFiles && size+searchPathMax+64 <= search.WindowBytes
	})
	return p.out, nil
}

func (p *searchPaths) Close() { p.stack, p.out, p.byID, p.path = nil, nil, nil, nil }

type searchBlobs struct {
	s    *Server
	repo store.Repo
	pool store.BlobPool
}

func (b searchBlobs) Blobs(ctx context.Context, ids []string, fn func(int, []byte) error) error {
	shas, err := parseSHAs(ids)
	if err != nil {
		return err
	}
	i := 0
	return b.s.objects.BlobsEachWith(ctx, b.repo, shas, func(size int64) error {
		if readCost(size, 3)+store.ReadAheadBytes > searchBlobBound {
			return store.ErrTooLarge
		}
		return nil
	}, b.pool, func(_ gitpack.SHA, data []byte) error {
		err := fn(i, data)
		i++
		return err
	})
}

type searchFailure struct {
	code  api.Code
	msg   string
	det   map[string]any
	retry int
}

func (f *searchFailure) Error() string { return f.msg }

func (s *Server) searchTree(w http.ResponseWriter, r *http.Request, c call) error {
	deadline := s.clock.Now().Add(s.limits.SearchDeadline)
	ctx, cancel := clock.WithTimeout(r.Context(), s.clock, s.limits.SearchDeadline, "search")
	defer cancel()
	var mu sync.Mutex
	reading := true
	stop := context.AfterFunc(ctx, func() {
		mu.Lock()
		defer mu.Unlock()
		if reading {
			_ = http.NewResponseController(w).SetReadDeadline(time.Now())
		}
	})
	defer stop()
	r = r.WithContext(ctx)
	var req api.SearchRequest
	err := decodeBody(w, r, smallBodyMax, &req)
	mu.Lock()
	reading = false
	mu.Unlock()
	if err != nil {
		if ctx.Err() != nil {
			w.Header().Set("Connection", "close")
			s.writeError(w, api.CodeSearchUnavailable, "the request body did not arrive before the deadline of the search", nil)
			return nil
		}
		if errors.Is(err, errBody) {
			s.writeError(w, api.CodeSearchInvalid, "the request is not the JSON of a search", nil)
			return nil
		}
		return err
	}
	commit, err := gitpack.ParseSHA(req.Commit)
	if err != nil {
		s.writeError(w, api.CodeSearchInvalid, "commit is no SHA-1", nil)
		return nil
	}
	sreq := search.Request{Pattern: req.Pattern, Regex: req.Regex, IgnoreCase: req.IgnoreCase, Path: req.Path, Exclude: req.Exclude, Limit: req.Limit, MaxBytes: search.MaxAnswerBytes - searchEnvelope}
	if len(sreq.Pattern) > search.MaxPatternBytes || len(sreq.Path) > search.MaxPatternBytes || len(sreq.Exclude) > search.MaxExclude {
		_, err := search.Compile(sreq)
		s.writeError(w, api.CodeSearchInvalid, err.Error(), nil)
		return nil
	}
	leave := func() {}
	if sreq.Regexp() {
		if leave, err = s.regexes.enter(ctx, bulkOwner(c.claims), 1); err != nil {
			s.writeError(w, api.CodeSearchUnavailable, "the other searches of this key did not end before the deadline of this one", nil)
			return nil
		}
		leave = sync.OnceFunc(leave)
		defer leave()
	}
	hold := &searchHold{s: s, fixed: search.CompileBytes(sreq)}
	defer hold.drop()
	if err := hold.take(ctx, hold.fixed); err != nil {
		if ctx.Err() != nil {
			s.writeError(w, api.CodeSearchUnavailable, "the search found no memory before its deadline", nil)
			return nil
		}
		return err
	}
	if _, err := compileSearch(ctx, sreq); err != nil {
		if ctx.Err() != nil {
			s.writeError(w, api.CodeSearchUnavailable, "the search verified no file before its deadline", nil)
			return nil
		}
		s.writeError(w, api.CodeSearchInvalid, err.Error(), nil)
		return nil
	}
	var out api.SearchResponse
	for attempt := 0; ; attempt++ {
		out, err = s.searchOnce(ctx, c, commit, sreq, hold, deadline)
		if !errors.Is(err, errSearchMore) || attempt+1 == searchAttempts {
			break
		}
		need := max(hold.need, hold.fixed+reserveRead+searchAnswerBytes+searchWindowCost+searchVerifyBound)
		hold.drop()
		hold.need = 0
		if need > store.MemoryBudget {
			err = s.unindexed(ctx, c.repo, commit, "the tree needs more memory than the service has to scan it")
			break
		}
		if err = hold.take(ctx, need); err != nil {
			break
		}
	}
	var fail *searchFailure
	switch {
	case errors.As(err, &fail):
		if fail.retry > 0 {
			w.Header().Set("Retry-After", strconv.Itoa(fail.retry))
		}
		s.writeError(w, fail.code, fail.msg, fail.det)
		return nil
	case errors.Is(err, errSearchMore):
		return store.ErrBusy
	case err != nil && errors.Is(ctx.Err(), context.DeadlineExceeded):
		s.writeError(w, api.CodeSearchUnavailable, "the search found nothing before its deadline", nil)
		return nil
	case err != nil:
		return err
	}
	leave()
	s.writeJSON(w, http.StatusOK, out)
	return nil
}

func compileSearch(ctx context.Context, r search.Request) (*search.Query, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return search.Compile(r)
}

func (s *Server) searchOnce(ctx context.Context, c call, commit gitpack.SHA, sreq search.Request, hold *searchHold, deadline time.Time) (api.SearchResponse, error) {
	base := hold.fixed + reserveRead
	const rest = searchAnswerBytes + searchWindowCost + searchVerifyBound
	var peak int64
	grow := func(n int64) error {
		peak = max(peak, n)
		err := hold.grow(n)
		if errors.Is(err, errSearchMore) {
			hold.need = max(hold.need, n+rest)
		}
		return err
	}
	if err := grow(base); err != nil {
		return api.SearchResponse{}, err
	}
	info, err := s.objects.Commit(ctx, c.repo, commit, func(size int64) error { return grow(base + readCost(size, 3)) })
	if err != nil {
		return api.SearchResponse{}, err
	}
	six, st, ref, err := s.searchIndexOf(ctx, c.repo, info.Tree)
	if err != nil {
		return api.SearchResponse{}, err
	}
	if six != nil {
		out, opened, err := s.searchIndexed(ctx, c, commit, info.Tree, six, st, sreq, hold, base, grow, &peak, deadline)
		var damage *indexDamage
		if !errors.As(err, &damage) && (opened || !isIndexDamage(err)) {
			return out, err
		}
		s.logger.WarnContext(ctx, "a search index failed its check; the request scans", "repo", c.repo.String(), "ref", ref, "error", err.Error())
		keys := make([]string, len(st.Layers))
		for i, l := range st.Layers {
			keys[i] = l.Key
		}
		s.repairSearch(ctx, c.repo, ref, trigram.Damage{Generation: st.Generation, Keys: keys})
	}
	idle := func() {
		hold.resume = max(hold.resume, hold.held)
		hold.drop()
	}
	ensure := func(n int64) error {
		if hold.held == 0 && hold.resume > 0 {
			if err := hold.take(ctx, hold.resume); err != nil {
				return err
			}
			hold.resume = 0
		}
		return grow(base + 3*n)
	}
	raw, err := s.objects.TreeIndex(ctx, c.repo, info.Tree, ensure, idle)
	if errors.Is(err, store.ErrNotFound) {
		has, herr := s.objects.Has(ctx, c.repo, []gitpack.SHA{info.Tree})
		if herr != nil {
			return api.SearchResponse{}, herr
		}
		if len(has) == 1 && !has[0] {
			return api.SearchResponse{}, store.ErrNotFound
		}
		return api.SearchResponse{}, &searchFailure{code: api.CodeSearchUnindexed, msg: "the tree has no index: it is too large, or the repository lacks one of its trees", det: map[string]any{"state": "absent"}}
	}
	if err != nil {
		return api.SearchResponse{}, err
	}
	ix, err := treeindex.Open(raw)
	if err != nil {
		return api.SearchResponse{}, err
	}
	entries := int64(ix.NumEntries())
	trees, err := ix.Trees(info.Tree, func(names int64) error {
		return grow(base + 3*int64(len(raw)) + 2*names + entries*searchEntryCost)
	})
	if err != nil {
		return api.SearchResponse{}, err
	}
	if err := hold.grow(peak + rest); err != nil {
		return api.SearchResponse{}, err
	}
	q, err := compileSearch(ctx, sreq)
	if err != nil {
		return api.SearchResponse{}, err
	}
	files, longest := countFiles(trees, info.Tree)
	if files > s.limits.SearchFiles || longest > searchPathMax {
		return api.SearchResponse{}, s.unindexed(ctx, c.repo, commit, fmt.Sprintf("the tree has %d files, the longest path has %d bytes, and it has no index; a scan reads at most %d files with paths of at most %d bytes", files, longest, s.limits.SearchFiles, searchPathMax))
	}
	if _, err := s.askSearchJob(ctx, c.repo, commit); err != nil {
		return api.SearchResponse{}, err
	}
	stream, err := scan.New(newSearchPaths(trees, info.Tree)).Candidates(ctx, info.Tree.String(), q)
	if err != nil {
		return api.SearchResponse{}, err
	}
	return s.verifySearch(ctx, c, commit, info.Tree, "", stream, q, deadline)
}

func (s *Server) searchIndexed(ctx context.Context, c call, commit, tree gitpack.SHA, ix *trigram.Index, st trigram.State, sreq search.Request, hold *searchHold, base int64, grow func(int64) error, peak *int64, deadline time.Time) (api.SearchResponse, bool, error) {
	var held int64
	ix.Charge = func(n int64) error {
		if n > 0 {
			if err := grow(base + held + n); err != nil {
				return err
			}
		}
		held = max(held+n, 0)
		return nil
	}
	q, err := compileSearch(ctx, sreq)
	if err != nil {
		return api.SearchResponse{}, true, err
	}
	stream, err := ix.CandidatesOf(ctx, st, q)
	if err != nil {
		return api.SearchResponse{}, false, err
	}
	if err := hold.grow(*peak + searchAnswerBytes + searchVerifyBound); err != nil {
		stream.Close()
		return api.SearchResponse{}, true, err
	}
	out, err := s.verifySearch(ctx, c, commit, tree, st.Tree, damageStream{stream}, q, deadline)
	return out, true, err
}

func (s *Server) verifySearch(ctx context.Context, c call, commit, tree gitpack.SHA, indexTree string, stream search.Stream, q *search.Query, deadline time.Time) (api.SearchResponse, error) {
	var read int64
	res, err := search.Verify(ctx, countedBlobs{src: searchBlobs{s: s, repo: c.repo, pool: searchPool}, bytes: &read}, s.clock, stream, q, deadline)
	if err != nil {
		return api.SearchResponse{}, err
	}
	if res.Reason == search.ReasonDeadline && res.Verified == 0 {
		return api.SearchResponse{}, &searchFailure{code: api.CodeSearchUnavailable, msg: "the search verified no file before its deadline"}
	}
	src := "scan"
	if indexTree != "" {
		src = "index"
	}
	s.searches.observe(src, res.Verified, read, s.clock.Now().Sub(deadline.Add(-s.limits.SearchDeadline)))
	out := api.SearchResponse{Commit: commit.String(), Tree: tree.String(), IndexTree: indexTree, Files: make([]api.SearchFile, len(res.Files)), Skipped: res.Skipped, Complete: res.Complete, Reason: string(res.Reason)}
	for i, f := range res.Files {
		sf := api.SearchFile{Path: f.Path, Blob: f.Blob, LinesCut: f.LinesCut, Lines: make([]api.SearchLine, len(f.Lines))}
		for j, l := range f.Lines {
			sf.Lines[j] = api.SearchLine(l)
		}
		out.Files[i] = sf
	}
	return out, nil
}
