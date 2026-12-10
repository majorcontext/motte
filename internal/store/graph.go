package store

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"
	"weak"

	"go.opentelemetry.io/otel/attribute"
	"golang.org/x/sync/errgroup"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/midx"
)

// commitRecord reads the tree, the parents and the commit time of a commit object, line by line. Gen is left at 0. A
// commit with more parents than a graph holds is not recorded.
func commitRecord(sha gitpack.SHA, data []byte) (midx.Commit, bool) {
	c, ok := midx.ParseCommit(sha, data)
	return c, ok && len(c.Parents) <= midx.MaxGraphParents
}

// CommitParents reads the parents of a commit object as the commit graph does: the leading tree and parent headers, and
// no check of the identity headers and no limit on the parents.
func CommitParents(data []byte) (parents []gitpack.SHA, ok bool) {
	c, ok := midx.ParseCommit(gitpack.SHA{}, data)
	if !ok {
		return nil, false
	}
	parents = make([]gitpack.SHA, len(c.Parents))
	for i, p := range c.Parents {
		parents[i] = p
	}
	return parents, true
}

// graphOf returns the graph records of the commits of objs, named by names, with generations.
func (s *Service) graphOf(ctx context.Context, repo Repo, objs []gitpack.Object, names []gitpack.SHA) []midx.Commit {
	var commits []midx.Commit
	for i, o := range objs {
		if o.Type != gitpack.Commit {
			continue
		}
		if c, ok := commitRecord(names[i], o.Data); ok {
			commits = append(commits, c)
		}
	}
	return s.withGenerations(ctx, repo, commits)
}

// withGenerations sets the generations of commits. A parent that commits lacks gets its generation from the graphs of
// repo.
func (s *Service) withGenerations(ctx context.Context, repo Repo, commits []midx.Commit) []midx.Commit {
	if len(commits) == 0 {
		return nil
	}
	v, _ := s.view(ctx, repo)
	setGenerations(commits, func(sha gitpack.SHA) uint32 {
		if v == nil {
			return 0
		}
		if c, ok, err := v.graphCommit(ctx, sha); err == nil && ok {
			return c.Gen
		}
		return 0
	})
	return commits
}

// setGenerations sets Gen of each commit to 1 more than the largest Gen of its parents, and to 1 for a root. A parent
// that is not in commits takes its Gen from outside; 0 means that it is not known, and then the Gen of the commit is 0.
func setGenerations(commits []midx.Commit, outside func(gitpack.SHA) uint32) {
	at := make(map[gitpack.SHA]int, len(commits))
	for i, c := range commits {
		at[c.SHA] = i
	}
	done := make(map[gitpack.SHA]bool, len(commits))
	var gen func(sha gitpack.SHA) uint32
	gen = func(sha gitpack.SHA) uint32 {
		i, in := at[sha]
		if !in {
			return outside(sha)
		}
		if done[sha] {
			return commits[i].Gen
		}
		done[sha] = true
		g := uint32(1)
		for _, p := range commits[i].Parents {
			pg := gen(p)
			if pg == 0 {
				g = 0
				break
			}
			g = max(g, pg+1)
		}
		commits[i].Gen = g
		return g
	}
	for _, c := range commits {
		gen(c.SHA)
	}
	for i, c := range commits {
		commits[i].Gen = commits[at[c.SHA]].Gen
	}
}

// graphObject stores the graph file of commits under the prefix of the repo and returns its key and the number of commits.
// The key is name+".cg" when name is not empty, and midx/<SHA-256 of the file>.cg otherwise.
func (s *Service) graphObject(ctx context.Context, repo Repo, prefix, name string, file []byte) (string, error) {
	key := name + ".cg"
	if name == "" {
		sum := sha256.Sum256(file)
		key = "midx/" + hex.EncodeToString(sum[:]) + ".cg"
	}
	key = uniqueKey(key, writeID())
	if _, err := s.st.Create(ctx, prefix+"/"+key, file); err != nil {
		return "", err
	}
	return key, nil
}

// withGraph stores the graph of commits and returns e with the key and the count of commits of the graph.
func (s *Service) withGraph(ctx context.Context, repo Repo, prefix, name string, e midx.Entry, commits []midx.Commit) (out midx.Entry, err error) {
	if len(commits) == 0 {
		return e, nil
	}
	ctx, end := StartRootSpan(ctx, "vcs.maintain.graph_build", attribute.Int("commits", len(commits)))
	defer func() { end(err, attribute.Int64("graph_bytes", out.GraphSize)) }()
	file, err := midx.BuildGraph(commits)
	if errors.Is(err, midx.ErrGraphTooLarge) {
		return e, nil
	}
	if err != nil {
		return e, err
	}
	g, err := midx.ParseGraph(file)
	if err != nil {
		return e, err
	}
	key, err := s.graphObject(ctx, repo, prefix, name, file)
	if err != nil {
		return e, err
	}
	e.Graph, e.Commits, e.GraphSize = key, g.Len(), int64(len(file))
	return e, nil
}

// graph loads the graph of layer e through the layer cache.
func (s *Service) graph(ctx context.Context, prefix string, e midx.Entry) (*midx.Graph, error) {
	key := prefix + "/" + e.Graph
	ck := "cg|" + key
	if g, ok := s.icache.get(ck); ok {
		s.ihits.Add(1)
		return g.(*midx.Graph), nil
	}
	ch := s.shared(ctx, ck, layerLoadTimeout, func(load context.Context) (any, error) {
		s.imisses.Add(1)
		if e.GraphSize <= 0 {
			return nil, midx.ErrCorruptGraph
		}
		n := readBudgetFactor * (e.GraphSize + 1)
		if n > s.readBudget {
			return nil, fmt.Errorf("%w: the graph needs more than the read budget", ErrNotFound)
		}
		release, err := s.admitRead(load, n)
		if err != nil {
			return nil, err
		}
		defer release()
		data, err := s.st.GetRange(load, key, 0, e.GraphSize+1)
		if err != nil {
			return nil, mapNotFound(err)
		}
		if int64(len(data)) != e.GraphSize {
			return nil, midx.ErrCorruptGraph
		}
		s.idxBytes.Add(int64(len(data)))
		g, err := midx.ParseGraph(data)
		if err != nil {
			return nil, err
		}
		s.icache.put(ck, g, cap(data))
		return g, nil
	})
	select {
	case r := <-ch:
		if r.Err != nil {
			return nil, r.Err
		}
		return r.Val.(*midx.Graph), nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// graphCommit returns the graph record of sha from the newest layer whose graph holds it. A layer with no graph, or a
// graph that cannot be read, does not hold it, so the caller reads the object.
func (v *view) graphCommit(ctx context.Context, sha gitpack.SHA) (midx.Commit, bool, error) {
	for n, i := range graphLayers(v.layers) {
		deepProbe(ctx, n)
		id := graphID(v.layers[i])
		if _, bad := v.noGraph.Load(id); bad {
			continue
		}
		c, ok, err := v.graphLookup(ctx, i, sha)
		if errors.Is(err, ErrNotFound) || errors.Is(err, midx.ErrCorruptGraph) {
			v.noGraph.Store(id, true)
			continue
		}
		if err != nil || ok {
			return c, ok, err
		}
	}
	return midx.Commit{}, false, nil
}

func (v *view) graphLookup(ctx context.Context, i int, sha gitpack.SHA) (midx.Commit, bool, error) {
	if v.layers[i].IsNative() {
		g, err := v.s.nativeGraph(ctx, v.prefix, v.layers[i])
		if err != nil {
			return midx.Commit{}, false, err
		}
		c, ok := g.Commit(sha)
		return c, ok, nil
	}
	g, err := v.graphAt(ctx, i)
	if err != nil {
		return midx.Commit{}, false, err
	}
	c, ok := g.Lookup(sha)
	return c, ok, nil
}

func graphID(e midx.Entry) string {
	if !e.IsNative() {
		return e.Graph
	}
	if e.GraphSize > 0 {
		return e.Key + "#graph"
	}
	return ""
}

// graphAt returns the graph of layer i of the view. The first probe of a request goes through the layer cache; the next
// ones read a weak pointer, so they take no lock and a graph that the cache evicts is not kept alive outside its budget.
func (v *view) graphAt(ctx context.Context, i int) (*midx.Graph, error) {
	if w := v.graphs[i].Load(); w != nil {
		if g := w.Value(); g != nil {
			return g, nil
		}
	}
	g, err := v.s.graph(ctx, v.prefix, v.layers[i])
	if err != nil {
		return nil, err
	}
	w := weak.Make(g)
	v.graphs[i].Store(&w)
	return g, nil
}

// GraphCommit returns the tree, the parents and the commit time of a commit from the commit graph, with false when no
// graph of the repo holds it.
func (r *Reader) GraphCommit(ctx context.Context, sha gitpack.SHA) (tree gitpack.SHA, parents []gitpack.SHA, when int64, ok bool, err error) {
	c, ok, err := r.v.graphCommit(ctx, sha)
	if err != nil || !ok {
		return gitpack.SHA{}, nil, 0, false, err
	}
	parents = make([]gitpack.SHA, len(c.Parents))
	for i, p := range c.Parents {
		parents[i] = p
	}
	return c.Tree, parents, c.Time, true, nil
}

// mergedGraph returns the entry e with the union of the graphs of the layers, stored as one file, or e as it is when no
// layer has a graph. A graph that cannot be read is left out: its commits are read from the objects.
func (s *Service) mergedGraph(ctx context.Context, repo Repo, prefix string, e midx.Entry, layers []midx.Entry) (out midx.Entry, err error) {
	ctx, end := StartRootSpan(ctx, "vcs.maintain.graph_merge", attribute.Int("layers", len(layers)))
	defer func() { end(err, attribute.Int("commits", out.Commits), attribute.Int64("graph_bytes", out.GraphSize)) }()
	var commits int
	for _, l := range layers {
		commits += l.Commits
	}
	if commits > midx.MaxGraphCommits {
		return e, nil
	}
	var gs []*midx.Graph
	for _, l := range layers {
		if l.Graph == "" {
			continue
		}
		g, err := s.graph(ctx, prefix, l)
		if errors.Is(err, ErrNotFound) || errors.Is(err, midx.ErrCorruptGraph) {
			continue
		}
		if err != nil {
			return e, err
		}
		gs = append(gs, g)
	}
	if len(gs) == 0 {
		return e, nil
	}
	file, err := midx.MergeGraphs(gs)
	if errors.Is(err, midx.ErrGraphTooLarge) {
		return e, nil
	}
	if err != nil {
		return e, err
	}
	g, err := midx.ParseGraph(file)
	if err != nil {
		return e, err
	}
	key, err := s.graphObject(ctx, repo, prefix, "", file)
	if err != nil {
		return e, err
	}
	e.Graph, e.Commits, e.GraphSize = key, g.Len(), int64(len(file))
	return e, nil
}

// importGraph collects the graph records of the commits of a pack while ImportPack verifies it. The verification
// resolves each object once, so a commit that the pack stores as a delta gets its record without a second inflate.
type importGraph struct {
	commits             []midx.Commit
	max, seen, overflow int
	full                bool
}

// ImportGraphBytes bounds the memory of the graph of an import: a record and its generation entries for each commit a
// graph holds, and its overflow list. The import route reserves it with the pack, because the records grow inside the
// verification, which must not wait for the budget while it holds a part of it.
const ImportGraphBytes = midx.MaxGraphCommits*256 + midx.MaxGraphOverflow

func (g *importGraph) add(name gitpack.SHA, t gitpack.Type, data []byte) {
	if t != gitpack.Commit {
		return
	}
	if g.seen++; g.full {
		return
	}
	c, ok := commitRecord(name, data)
	if ok && len(c.Parents) > 2 {
		g.overflow += 20 * (len(c.Parents) - 1)
	}
	if g.seen > g.max || g.overflow > midx.MaxGraphOverflow {
		g.commits, g.full = nil, true
		return
	}
	if ok {
		g.commits = append(g.commits, c)
	}
}

func (s *Service) importGraphOf(ctx context.Context, repo Repo, g *importGraph) []midx.Commit {
	if g.full {
		s.nst.graphCapGaps.Add(int64(g.seen))
		return nil
	}
	return s.withGenerations(ctx, repo, g.commits)
}

// graphBytes is the size of the graph files that a merge or a compaction of layers reads: none when the layers hold
// more commits than a graph can, because it reads no graph then.
func graphBytes(layers []midx.Entry) int64 {
	var n, commits int64
	for _, e := range layers {
		n += e.GraphSize
		commits += int64(e.Commits)
	}
	if commits > midx.MaxGraphCommits {
		return 0
	}
	return n
}

// maxGraphWorkingBytes bounds the graph files that one lookup considers, which is two thirds of the layer cache: graphs
// that cannot all stay in the cache would evict each other at each lookup.
const maxGraphWorkingBytes = 64 << 20

// graphLayers returns the indexes of the layers whose graphs a lookup probes, newest first: the newest layers that
// have a graph, while their files together stay within maxGraphWorkingBytes. A commit in an older layer is read as an
// object.
func graphLayers(layers []midx.Entry) []int {
	var out []int
	var total int64
	for i := len(layers) - 1; i >= 0; i-- {
		if graphID(layers[i]) == "" {
			continue
		}
		if total += layers[i].GraphSize; total > maxGraphWorkingBytes {
			break
		}
		out = append(out, i)
	}
	return out
}

// Warm loads the handle of each layer and the commit graph of each layer that holds one, at most workers at a time,
// and waits for them. A lookup that finds its commit in an old layer otherwise loads these one after another. Each
// load takes a slot from slot for as long as the load runs, also when the caller of Warm has gone: a load is shared
// and outlives its first caller. A load that fails is left to the lookup, which handles it as it does without this
// call. Warm starts no load once ctx is done.
func (r *Reader) Warm(ctx context.Context, workers int, slot func(context.Context) (func(), error)) {
	var g errgroup.Group
	g.SetLimit(max(workers, 1))
	lctx := withLoadSlot(ctx, slot)
	run := func(f func()) {
		g.Go(func() error {
			if ctx.Err() == nil {
				f()
			}
			return nil
		})
	}
	for i := len(r.v.layers) - 1; i >= 0; i-- {
		run(func() { _, _ = r.v.handle(lctx, i) })
	}
	for _, i := range graphLayers(r.v.layers) {
		if _, bad := r.v.noGraph.Load(graphID(r.v.layers[i])); bad {
			continue
		}
		run(func() {
			if r.v.layers[i].IsNative() {
				_, _ = r.v.s.nativeGraph(lctx, r.v.prefix, r.v.layers[i])
			} else {
				_, _ = r.v.graphAt(lctx, i)
			}
		})
	}
	_ = g.Wait()
}

type deepKey struct{}

// deepProbes is the number of layers that a lookup probes before it calls the hook of WithDeepHook.
const deepProbes = 3

// WithDeepHook returns a context whose lookups call f, when one of them has probed deepProbes layers without a hit. A request that finds its commits in the newest layers never calls it.
func WithDeepHook(ctx context.Context, f func()) context.Context {
	return context.WithValue(ctx, deepKey{}, sync.OnceFunc(f))
}

func deepProbe(ctx context.Context, n int) {
	if n < deepProbes {
		return
	}
	if f, _ := ctx.Value(deepKey{}).(func()); f != nil {
		f()
	}
}
