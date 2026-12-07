package baseline

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"runtime/metrics"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	csindex "github.com/google/codesearch/index"

	"github.com/majorcontext/motte/client"
	"github.com/majorcontext/motte/grant"
	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/server"
	"github.com/majorcontext/motte/internal/treeindex"
)

var sxQuerySets = map[string][]sxQuery{
	"linux": {
		{Name: "lit-common", Pattern: "spin_lock_irqsave"},
		{Name: "lit-mid", Pattern: "copy_from_user"},
		{Name: "lit-rare", Pattern: "kvm_vcpu_ioctl"},
		{Name: "lit-icase", Pattern: "deadbeef", IgnoreCase: true},
		{Name: "re-probe", Pattern: `static int \w+_probe\(struct platform_device \*`, Regex: true},
		{Name: "re-define", Pattern: `^#define\s+MAX_[A-Z_]+\s+\d{4,}`, Regex: true},
		{Name: "re-init", Pattern: `[a-z]+_init\(void\)`, Regex: true},
		{Name: "path-lit", Pattern: "irq", Path: `^drivers/gpu/`},
		{Name: "nomatch", Pattern: "zzqxj_no_such_symbol"},
		{Name: "short", Pattern: "if"},
		{Name: "re-noliteral", Pattern: `\b\d{9}\b`, Regex: true},
		{Name: "re-alt", Pattern: `(kmalloc|kzalloc)\(sizeof\(\*\w+\), GFP_ATOMIC\)`, Regex: true},
	},
	"go": {
		{Name: "lit-common", Pattern: "func main("},
		{Name: "lit-mid", Pattern: "sync.Mutex"},
		{Name: "lit-rare", Pattern: "ErrUnexpectedEOF"},
		{Name: "lit-icase", Pattern: "unicode", IgnoreCase: true},
		{Name: "re-method", Pattern: `func \(\w+ \*\w+\) Read\(`, Regex: true},
		{Name: "re-build", Pattern: `^//go:build\s+.*linux`, Regex: true},
		{Name: "re-errors", Pattern: `errors\.New\("[a-z]+: `, Regex: true},
		{Name: "path-lit", Pattern: "Header", Path: `^src/net/http/`},
		{Name: "nomatch", Pattern: "zzqxj_no_such_symbol"},
		{Name: "short", Pattern: "if"},
		{Name: "re-noliteral", Pattern: `\b\d{9}\b`, Regex: true},
		{Name: "re-alt", Pattern: `(TODO|FIXME)\((rsc|gri|iant)\)`, Regex: true},
	},
}

type sxFile struct {
	path string
	blob string
	size int64
}

type sxFeas struct {
	h       *harness
	svc     *service
	repo    string
	gitDir  string
	work    string
	limit   int
	maxPost int
	layers  []*sxLayer
	rc      *rangeCache
	cat     *gitCat
	blobs   map[string][]byte
	tris    map[string][]uint32
	oracle  map[string]map[string][]sxLine
	sampler *heapSampler
	streams int
}

type gitCat struct {
	cmd *exec.Cmd
	in  io.WriteCloser
	out *bufio.Reader
}

func newGitCat(dir string) (*gitCat, error) {
	cmd := exec.Command("git", "-C", dir, "cat-file", "--batch")
	in, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	return &gitCat{cmd: cmd, in: in, out: bufio.NewReaderSize(out, 1<<20)}, nil
}

func (c *gitCat) read(sha string) ([]byte, error) {
	fmt.Fprintln(c.in, sha)
	hdr, err := c.out.ReadString('\n')
	if err != nil {
		return nil, err
	}
	f := strings.Fields(hdr)
	if len(f) != 3 {
		return nil, fmt.Errorf("cat-file %q", hdr)
	}
	n, _ := strconv.Atoi(f[2])
	buf := make([]byte, n+1)
	if _, err := io.ReadFull(c.out, buf); err != nil {
		return nil, err
	}
	return buf[:n], nil
}

func gitOut(dir string, stdin string, args ...string) ([]byte, error) {
	cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
	if stdin != "" {
		cmd.Stdin = strings.NewReader(stdin)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("git %v: %v: %s", args, err, stderr.String())
	}
	return out, nil
}

type heapSampler struct {
	stop chan struct{}
	peak atomic.Int64
	wg   sync.WaitGroup
}

func startSampler() *heapSampler {
	s := &heapSampler{stop: make(chan struct{})}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		sample := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}}
		t := time.NewTicker(5 * time.Millisecond)
		defer t.Stop()
		for {
			select {
			case <-s.stop:
				return
			case <-t.C:
				metrics.Read(sample)
				v := int64(sample[0].Value.Uint64())
				for {
					p := s.peak.Load()
					if v <= p || s.peak.CompareAndSwap(p, v) {
						break
					}
				}
			}
		}
	}()
	return s
}

func (s *heapSampler) reset() int64 {
	runtime.GC()
	sample := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}}
	metrics.Read(sample)
	v := int64(sample[0].Value.Uint64())
	s.peak.Store(v)
	return v
}

func (f *sxFeas) importPacks(ctx context.Context, revs string, objects []string) (int, int64, error) {
	cl := f.h.signerFor(f.repo).client(f.svc.url, grant.ScopeImport)
	var groups [][]string
	if objects == nil {
		groups = [][]string{nil}
	} else {
		for i := 0; i < len(objects); i += 8000 {
			groups = append(groups, objects[i:min(i+8000, len(objects))])
		}
	}
	n := 0
	var total int64
	for len(groups) > 0 {
		g := groups[0]
		groups = groups[1:]
		dir, err := os.MkdirTemp(f.work, "pack")
		if err != nil {
			return n, total, err
		}
		var out []byte
		if g == nil {
			out, err = gitOut(f.gitDir, revs, "pack-objects", "-q", "--revs", filepath.Join(dir, "p"))
		} else {
			out, err = gitOut(f.gitDir, strings.Join(g, "\n")+"\n", "pack-objects", "-q", filepath.Join(dir, "p"))
		}
		if err != nil {
			os.RemoveAll(dir)
			return n, total, err
		}
		name := strings.TrimSpace(string(out))
		pack, err := os.ReadFile(filepath.Join(dir, "p-"+name+".pack"))
		if err != nil {
			os.RemoveAll(dir)
			return n, total, err
		}
		idx, err := os.ReadFile(filepath.Join(dir, "p-"+name+".idx"))
		os.RemoveAll(dir)
		if err != nil {
			return n, total, err
		}
		if len(pack) > 40<<20 && g != nil && len(g) > 1 {
			groups = append([][]string{g[:len(g)/2], g[len(g)/2:]}, groups...)
			continue
		}
		sum := sha256.Sum256(pack)
		if err := cl.ImportPack(ctx, hex.EncodeToString(sum[:]), idx, pack); err != nil {
			return n, total, fmt.Errorf("import %d bytes: %w", len(pack), err)
		}
		n++
		total += int64(len(pack))
	}
	return n, total, nil
}

func (f *sxFeas) moveMain(ctx context.Context, commit string) error {
	m := f.h.signerFor(f.repo).client(f.svc.url, grant.ScopeMerge)
	gen := int64(0)
	if r, err := m.Ref(ctx, "main"); err == nil {
		gen = r.Generation
	}
	_, err := m.SwapRef(ctx, "main", gen, commit)
	return err
}

func (f *sxFeas) read() *client.Client {
	return f.h.signerFor(f.repo).client(f.svc.url, grant.ScopeRead)
}

func (f *sxFeas) files(ctx context.Context, tree string) ([]sxFile, error) {
	var raw []byte
	var err error
	for range 20 {
		raw, err = f.read().TreeIndex(ctx, tree, 64<<20)
		if err == nil {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	if err != nil {
		return nil, fmt.Errorf("tree index: %w", err)
	}
	ix, err := treeindex.Open(raw)
	if err != nil {
		return nil, err
	}
	root, err := gitpack.ParseSHA(tree)
	if err != nil {
		return nil, err
	}
	trees, err := ix.Trees(root, nil)
	if err != nil {
		return nil, err
	}
	byID := map[gitpack.SHA][]treeindex.Entry{}
	for _, t := range trees {
		byID[t.ID] = t.Entries
	}
	var out []sxFile
	var walk func(id gitpack.SHA, prefix string)
	walk = func(id gitpack.SHA, prefix string) {
		for _, e := range byID[id] {
			switch {
			case e.IsDir():
				walk(e.ID, prefix+e.Name+"/")
			case e.Mode == 0o100644 || e.Mode == 0o100755:
				out = append(out, sxFile{path: prefix + e.Name, blob: e.ID.String(), size: e.Size})
			}
		}
	}
	walk(root, "")
	sort.Slice(out, func(i, j int) bool { return out[i].path < out[j].path })
	return out, nil
}

func (f *sxFeas) stream(ctx context.Context, shas []string, fn func(i int, data []byte) error) error {
	cl := f.read()
	for lo := 0; lo < len(shas); lo += 4096 {
		hi := min(lo+4096, len(shas))
		i := lo
		if err := cl.BlobStream(ctx, shas[lo:hi], func(_ string, data []byte) error {
			err := fn(i, data)
			i++
			return err
		}); err != nil {
			return err
		}
	}
	return nil
}

type buildStats struct {
	Seconds     float64 `json:"seconds"`
	Docs        int     `json:"docs"`
	Refused     int     `json:"refused"`
	Skipped     int     `json:"skipped"`
	SourceBytes int64   `json:"source_bytes"`
	LayerBytes  int64   `json:"layer_bytes"`
	PeakHeldMiB float64 `json:"postings_held_peak_mib"`
	PeakHeapMiB float64 `json:"process_heap_peak_mib"`
	Runs        int     `json:"runs"`
}

func (f *sxFeas) buildLayer(ctx context.Context, tree string, files []sxFile, tombs []string) (*sxLayer, buildStats, error) {
	start := time.Now()
	base := f.sampler.reset()
	dir, err := os.MkdirTemp(f.work, "runs")
	if err != nil {
		return nil, buildStats{}, err
	}
	defer os.RemoveAll(dir)
	b := newSXBuilder(dir, f.maxPost)
	b.tombs = tombs
	var st buildStats
	var shas []string
	var want []sxFile
	for _, fl := range files {
		if fl.size > sxMaxFile {
			st.Skipped++
			continue
		}
		shas = append(shas, fl.blob)
		want = append(want, fl)
	}
	if err := f.stream(ctx, shas, func(i int, data []byte) error {
		if !sxEligible(data) {
			st.Skipped++
			return nil
		}
		st.SourceBytes += int64(len(data))
		return b.add(sxDoc{Path: want[i].path, Blob: want[i].blob, Size: int64(len(data))}, data)
	}); err != nil {
		return nil, st, err
	}
	st.Runs = len(b.runs) + 1
	out, err := b.finish(tree)
	if err != nil {
		return nil, st, err
	}
	key := "search/layers/" + randomID() + ".mtsx"
	if _, err := f.h.store.Create(ctx, f.repoKey(key), out); err != nil {
		return nil, st, err
	}
	l, err := openSXLayer(ctx, f.h.store, f.rc, f.repoKey(key), int64(len(out)))
	if err != nil {
		return nil, st, err
	}
	st.Seconds = time.Since(start).Seconds()
	st.Docs = len(b.docs)
	for _, d := range b.docs {
		if d.Refused {
			st.Refused++
		}
	}
	st.LayerBytes = int64(len(out))
	st.PeakHeldMiB = float64(b.peakHeld) / (1 << 20)
	st.PeakHeapMiB = float64(f.sampler.peak.Load()-base) / (1 << 20)
	return l, st, nil
}

func (f *sxFeas) repoKey(k string) string { return "search-feas/" + f.repo + "/" + k }

func randomID() string {
	var b [12]byte
	rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

type searchOpts struct {
	limit    int
	maxBytes int
	deadline time.Duration
}

func (f *sxFeas) search(ctx context.Context, layers []*sxLayer, q sxQuery, o searchOpts) (sxAnswer, error) {
	start := time.Now()
	re, plan, pre, err := q.compile()
	if err != nil {
		return sxAnswer{}, err
	}
	need := map[uint32]bool{}
	planTrigrams(plan, need)
	var cands []sxCand
	hidden := map[string]bool{}
	for li := len(layers) - 1; li >= 0; li-- {
		l := layers[li]
		lists := map[uint32][]uint32{}
		var mu sync.Mutex
		var wg sync.WaitGroup
		sem := make(chan struct{}, 64)
		var ferr error
		for t := range need {
			wg.Add(1)
			sem <- struct{}{}
			go func() {
				defer wg.Done()
				defer func() { <-sem }()
				p, err := l.postings(ctx, f.h.store, f.rc, t)
				mu.Lock()
				if err != nil {
					ferr = err
				}
				lists[t] = p
				mu.Unlock()
			}()
		}
		wg.Wait()
		if ferr != nil {
			return sxAnswer{}, ferr
		}
		var all []uint32
		if plan.Op == csindex.QAll || hasAll(plan) {
			all = make([]uint32, len(l.docs))
			for i := range all {
				all[i] = uint32(i)
			}
		}
		ids := evalPlan(plan, lists, all)
		ids = unionU(ids, l.refused)
		for _, id := range ids {
			d := l.docs[id]
			if hidden[d.Path] || (pre != nil && !pre.MatchString(d.Path)) {
				continue
			}
			cands = append(cands, sxCand{path: d.Path, blob: d.Blob, size: d.Size})
		}
		for _, d := range l.docs {
			hidden[d.Path] = true
		}
		for _, t := range l.tombs {
			hidden[t] = true
		}
	}
	sortCands(cands)
	ans := sxAnswer{Candidates: len(cands), Complete: true}
	enc := 0
	for lo := 0; lo < len(cands); lo += 256 {
		if time.Since(start) > o.deadline {
			ans.Complete, ans.Reason = false, "deadline"
			return ans, nil
		}
		hi := min(lo+256, len(cands))
		shas := make([]string, hi-lo)
		for i := range shas {
			shas[i] = cands[lo+i].blob
		}
		res := make([][]sxLine, hi-lo)
		encs := make([]int, hi-lo)
		work := make(chan struct {
			i int
			d []byte
		}, 4)
		var wg sync.WaitGroup
		for range 4 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for w := range work {
					res[w.i], encs[w.i] = matchFile(re, w.d)
				}
			}()
		}
		var serr error
		var smu sync.Mutex
		var swg sync.WaitGroup
		part := (len(shas) + f.streams - 1) / f.streams
		for p0 := 0; p0 < len(shas); p0 += part {
			p1 := min(p0+part, len(shas))
			swg.Add(1)
			go func() {
				defer swg.Done()
				i := p0
				err := f.read().BlobStream(ctx, shas[p0:p1], func(_ string, data []byte) error {
					work <- struct {
						i int
						d []byte
					}{i, data}
					i++
					return nil
				})
				if err != nil {
					smu.Lock()
					serr = err
					smu.Unlock()
				}
			}()
		}
		swg.Wait()
		err := serr
		close(work)
		wg.Wait()
		if err != nil {
			return ans, err
		}
		for k := range res {
			ans.Verified++
			ans.VerifiedB += cands[lo+k].size
			if res[k] == nil {
				continue
			}
			e := encs[k] + len(cands[lo+k].path) + 64
			if enc+e > o.maxBytes {
				ans.Complete, ans.Reason = false, "bytes"
				return ans, nil
			}
			enc += e
			ans.Files = append(ans.Files, sxHit{Path: cands[lo+k].path, Lines: res[k]})
			if len(ans.Files) == o.limit {
				ans.Complete, ans.Reason = false, "limit"
				return ans, nil
			}
		}
	}
	return ans, nil
}

func hasAll(q *csindex.Query) bool {
	if q.Op == csindex.QAll {
		return true
	}
	for _, s := range q.Sub {
		if hasAll(s) {
			return true
		}
	}
	return false
}

func (f *sxFeas) loadOracle(files []sxFile) error {
	for _, fl := range files {
		if _, ok := f.blobs[fl.blob]; ok {
			continue
		}
		if fl.size > sxMaxFile {
			f.blobs[fl.blob] = nil
			continue
		}
		d, err := f.cat.read(fl.blob)
		if err != nil {
			return err
		}
		if !sxEligible(d) {
			f.blobs[fl.blob] = nil
			continue
		}
		f.blobs[fl.blob] = d
		f.tris[fl.blob] = sxTrigrams(d, nil)
	}
	return nil
}

type oracleResult struct {
	ans      sxAnswer
	classB   int64
	class    string
	searched int
	skipped  int
}

func (f *sxFeas) oracleAnswer(files []sxFile, q sxQuery, o searchOpts) oracleResult {
	re, plan, pre, _ := q.compile()
	memo := f.oracle[q.Name]
	if memo == nil {
		memo = map[string][]sxLine{}
		f.oracle[q.Name] = memo
	}
	var r oracleResult
	r.ans.Complete = true
	enc := 0
	done := false
	for _, fl := range files {
		d := f.blobs[fl.blob]
		if d == nil {
			r.skipped++
			continue
		}
		r.searched++
		if done || (pre != nil && !pre.MatchString(fl.path)) {
			continue
		}
		tr := f.tris[fl.blob]
		cand := len(tr) > sxMaxTrigrams || evalPlanSet(plan, func(t uint32) bool { _, ok := slices.BinarySearch(tr, t); return ok })
		if cand {
			r.classB += int64(len(d))
		}
		lines, ok := memo[fl.blob]
		if !ok {
			lines, _ = matchFile(re, d)
			memo[fl.blob] = lines
		}
		if lines == nil {
			continue
		}
		if !cand {
			r.ans.Reason = "PLAN-MISSED " + fl.path
		}
		_, e := matchFile(re, d)
		e += len(fl.path) + 64
		if enc+e > o.maxBytes {
			r.ans.Complete, r.ans.Reason = false, "bytes"
			done = true
			continue
		}
		enc += e
		r.ans.Files = append(r.ans.Files, sxHit{Path: fl.path, Lines: lines})
		if len(r.ans.Files) == o.limit {
			done = true
		}
	}
	if len(r.ans.Files) == o.limit {
		r.ans.Complete, r.ans.Reason = false, "limit"
	}
	switch {
	case r.classB <= 16<<20:
		r.class = "V1"
	case r.classB <= 256<<20:
		r.class = "V2"
	default:
		r.class = "V3"
	}
	return r
}

func memoMatch(memo map[string][]sxLine, re *regexp.Regexp, blob string, d []byte) bool {
	l, ok := memo[blob]
	if !ok {
		l, _ = matchFile(re, d)
		memo[blob] = l
	}
	return l != nil
}

type queryReport struct {
	Name       string    `json:"name"`
	Class      string    `json:"class"`
	ClassBytes int64     `json:"class_bytes"`
	Files      int       `json:"files"`
	Complete   bool      `json:"complete"`
	Reason     string    `json:"reason"`
	Exact      string    `json:"exact"`
	ColdMs     float64   `json:"cold_ms"`
	ColdOpenMs float64   `json:"cold_open_ms"`
	WarmMs     []float64 `json:"warm_p50_p99_ms"`
	WarmRaw    []float64 `json:"warm_ms"`
	ColdRaw    []float64 `json:"cold_ms_all"`
	Candidates int       `json:"candidates"`
	Verified   int       `json:"verified"`
	VerifiedB  int64     `json:"verified_bytes"`
	PeakHeapMB float64   `json:"query_heap_peak_mib"`
}

type updateReport struct {
	Commits      int       `json:"commits"`
	ChangedP50   int       `json:"changed_paths_p50"`
	ChangedMax   int       `json:"changed_paths_max"`
	FreshMs      []float64 `json:"freshness_p50_p99_max_ms"`
	ImportMs     []float64 `json:"import_p50_p99_ms"`
	Merges       int       `json:"merges"`
	MergeMs      []float64 `json:"merge_p50_max_ms"`
	Checks       int       `json:"checks"`
	Mismatches   int       `json:"mismatches"`
	FirstFailure string    `json:"first_failure"`
	QueryMs      []float64 `json:"query_p50_p99_ms_during_updates"`
	FinalLayers  int       `json:"final_layers"`
}

type feasReport struct {
	Corpus        string         `json:"corpus"`
	Tip           string         `json:"tip"`
	Latency       bool           `json:"latency"`
	ImportPacks   int            `json:"import_packs"`
	ImportBytes   int64          `json:"import_pack_bytes"`
	ImportSeconds float64        `json:"import_seconds"`
	TreeFiles     int            `json:"tree_files"`
	Build         buildStats     `json:"build"`
	ReaderHeapMiB float64        `json:"reader_heap_mib"`
	OpenColdMs    float64        `json:"open_cold_ms"`
	Queries       []queryReport  `json:"queries"`
	Updates       *updateReport  `json:"updates,omitempty"`
	Searched      int            `json:"searched_files"`
	Skipped       int            `json:"skipped_files"`
	Classes       map[string]any `json:"classes"`
}

func msOf(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

func pctMs(ds []time.Duration, ps ...float64) []float64 {
	if len(ds) == 0 {
		return nil
	}
	s := slices.Clone(ds)
	slices.Sort(s)
	var out []float64
	for _, p := range ps {
		out = append(out, msOf(s[int(float64(len(s)-1)*p)]))
	}
	return out
}

func RunSearchFeas(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("searchfeas", flag.ContinueOnError)
	gitDir := fs.String("git", "", "git repository of the corpus")
	tip := fs.String("tip", "HEAD", "")
	history := fs.Int("history", 0, "first-parent commits to apply as updates after tip~history")
	set := fs.String("set", "linux", "")
	reps := fs.Int("reps", 20, "")
	latency := fs.String("latency", "on", "")
	out := fs.String("out", "", "")
	work := fs.String("work", os.TempDir(), "")
	maxPost := fs.Int("max-postings", 16<<20, "postings held before a spill")
	every := fs.Int("check-every", 1, "")
	coldReps := fs.Int("cold-reps", 3, "")
	streams := fs.Int("streams", 1, "concurrent blob streams of one verification batch")
	if err := fs.Parse(args); err != nil {
		return err
	}
	runtime.GOMAXPROCS(4)
	h, cleanup, err := newHarness(ctx, baselineFlags{latency: *latency == "on", seed: 1})
	if err != nil {
		return err
	}
	defer cleanup()
	f := &sxFeas{h: h, gitDir: *gitDir, work: *work, limit: 100, maxPost: *maxPost, rc: newRangeCache(256 << 20), blobs: map[string][]byte{}, tris: map[string][]uint32{}, oracle: map[string]map[string][]sxLine{}, sampler: startSampler(), streams: *streams}
	f.cat, err = newGitCat(*gitDir)
	if err != nil {
		return err
	}
	f.svc = h.service(ctx, server.CompactionConfig{}, true)
	defer func() { f.svc.stop() }()
	path, err := h.newRepo(ctx, f.svc, "search")
	if err != nil {
		return err
	}
	f.repo = "native:" + path
	tipSha := strings.TrimSpace(string(must(gitOut(*gitDir, "", "rev-parse", *tip))))
	baseRev := tipSha
	if *history > 0 {
		baseRev = strings.TrimSpace(string(must(gitOut(*gitDir, "", "rev-parse", fmt.Sprintf("%s~%d", tipSha, *history)))))
	}
	rep := feasReport{Corpus: *set, Tip: tipSha, Latency: *latency == "on", Classes: map[string]any{}}
	t0 := time.Now()
	objs := strings.Fields(string(must(gitOut(*gitDir, "", "rev-list", "--objects", "--no-object-names", "-n", "1", baseRev))))
	objs = filterObjects(*gitDir, objs)
	rep.ImportPacks, rep.ImportBytes, err = f.importPacks(ctx, "", objs)
	if err != nil {
		return err
	}
	for _, sha := range largeObjects {
		data, err := f.cat.read(sha)
		if err != nil {
			return err
		}
		if err := h.signerFor(f.repo).client(f.svc.url, grant.ScopeImport).PutBlob(ctx, sha, int64(len(data)), bytes.NewReader(data)); err != nil {
			return fmt.Errorf("large blob: %w", err)
		}
	}
	if err := f.moveMain(ctx, baseRev); err != nil {
		return err
	}
	rep.ImportSeconds = time.Since(t0).Seconds()
	fmt.Fprintf(os.Stderr, "imported %d packs %d MiB in %.1fs\n", rep.ImportPacks, rep.ImportBytes>>20, rep.ImportSeconds)
	baseTree := strings.TrimSpace(string(must(gitOut(*gitDir, "", "rev-parse", baseRev+"^{tree}"))))
	files, err := f.files(ctx, baseTree)
	if err != nil {
		return err
	}
	rep.TreeFiles = len(files)
	l, bs, err := f.buildLayer(ctx, baseTree, files, nil)
	if err != nil {
		return err
	}
	rep.Build = bs
	fmt.Fprintf(os.Stderr, "built base: %+v\n", bs)
	f.layers = []*sxLayer{l}
	if err := f.loadOracle(files); err != nil {
		return err
	}
	o := searchOpts{limit: 100, maxBytes: 4 << 20, deadline: 10 * time.Second}
	if *history == 0 {
		h0 := f.sampler.reset()
		f.svc.stop()
		f.svc = h.service(ctx, server.CompactionConfig{}, true)
		f.rc = newRangeCache(256 << 20)
		ts := time.Now()
		cl, err := openSXLayer(ctx, h.store, f.rc, l.key, l.size)
		if err != nil {
			return err
		}
		rep.OpenColdMs = msOf(time.Since(ts))
		_ = h0
		rep.ReaderHeapMiB = float64(cl.heapBytes()) / (1 << 20)
		for _, q := range sxQuerySets[*set] {
			or := f.oracleAnswer(files, q, o)
			rep.Searched, rep.Skipped = or.searched, or.skipped
			qr := queryReport{Name: q.Name, Class: or.class, ClassBytes: or.classB}
			var cl *sxLayer
			var a sxAnswer
			for range *coldReps {
				f.svc.stop()
				f.svc = h.service(ctx, server.CompactionConfig{}, true)
				f.rc = newRangeCache(256 << 20)
				ts := time.Now()
				cl, err = openSXLayer(ctx, h.store, f.rc, l.key, l.size)
				if err != nil {
					return err
				}
				qr.ColdOpenMs = msOf(time.Since(ts))
				base := f.sampler.reset()
				a, err = f.search(ctx, []*sxLayer{cl}, q, o)
				if err != nil {
					return fmt.Errorf("%s: %w", q.Name, err)
				}
				qr.ColdRaw = append(qr.ColdRaw, msOf(time.Since(ts)))
				qr.ColdMs = max(qr.ColdMs, msOf(time.Since(ts)))
				qr.PeakHeapMB = max(qr.PeakHeapMB, float64(f.sampler.peak.Load()-base)/(1<<20))
			}
			var ds []time.Duration
			for range *reps {
				ts := time.Now()
				a, err = f.search(ctx, []*sxLayer{cl}, q, o)
				if err != nil {
					return err
				}
				ds = append(ds, time.Since(ts))
			}
			qr.WarmMs = pctMs(ds, 0.5, 0.99)
			for _, d := range ds {
				qr.WarmRaw = append(qr.WarmRaw, msOf(d))
			}
			qr.Files, qr.Complete, qr.Reason = len(a.Files), a.Complete, a.Reason
			qr.Candidates, qr.Verified, qr.VerifiedB = a.Candidates, a.Verified, a.VerifiedB
			if a.key() == or.ans.key() {
				qr.Exact = "exact"
			} else {
				qr.Exact = diffAnswers(a, or.ans)
			}
			fmt.Fprintf(os.Stderr, "%+v\n", qr)
			rep.Queries = append(rep.Queries, qr)
		}
	} else {
		ur, err := f.updates(ctx, baseRev, tipSha, files, *set, o, *every)
		if err != nil {
			return err
		}
		rep.Updates = ur
	}
	j, _ := json.MarshalIndent(rep, "", " ")
	if *out != "" {
		return os.WriteFile(*out, j, 0o644)
	}
	fmt.Println(string(j))
	return nil
}

var largeObjects []string

func filterObjects(dir string, objs []string) []string {
	out, err := gitOut(dir, strings.Join(objs, "\n")+"\n", "cat-file", "--batch-check=%(objectname) %(objecttype) %(objectsize)")
	if err != nil {
		panic(err)
	}
	var keep []string
	seen := map[string]bool{}
	for _, line := range strings.Split(string(out), "\n") {
		f := strings.Fields(line)
		if len(f) == 3 && !seen[f[0]] {
			seen[f[0]] = true
			if n, _ := strconv.Atoi(f[2]); n > 16<<20 {
				largeObjects = append(largeObjects, f[0])
				continue
			}
			keep = append(keep, f[0])
		}
	}
	return keep
}

func diffAnswers(a, b sxAnswer) string {
	ak, bk := strings.Split(a.key(), "\n"), strings.Split(b.key(), "\n")
	for i := range max(len(ak), len(bk)) {
		var x, y string
		if i < len(ak) {
			x = ak[i]
		}
		if i < len(bk) {
			y = bk[i]
		}
		if x != y {
			if len(x) > 160 {
				x = x[:160]
			}
			if len(y) > 160 {
				y = y[:160]
			}
			return fmt.Sprintf("DIFF at %d: index %q oracle %q", i, x, y)
		}
	}
	return "DIFF"
}

func must(b []byte, err error) []byte {
	if err != nil {
		panic(err)
	}
	return b
}

func (f *sxFeas) updates(ctx context.Context, baseRev, tip string, files []sxFile, set string, o searchOpts, every int) (*updateReport, error) {
	commits := strings.Fields(string(must(gitOut(f.gitDir, "", "rev-list", "--first-parent", "--reverse", baseRev+".."+tip))))
	ur := &updateReport{Commits: len(commits)}
	cur := map[string]sxFile{}
	for _, fl := range files {
		cur[fl.path] = fl
	}
	prev := baseRev
	var fresh, imp, merges, qlat []time.Duration
	var changed []int
	deltaPaths := map[string]bool{}
	for i, c := range commits {
		ti := time.Now()
		if _, _, err := f.importPacks(ctx, c+"\n^"+prev+"\n", nil); err != nil {
			return nil, err
		}
		imp = append(imp, time.Since(ti))
		t0 := time.Now()
		if err := f.moveMain(ctx, c); err != nil {
			return nil, err
		}
		tree := strings.TrimSpace(string(must(gitOut(f.gitDir, "", "rev-parse", c+"^{tree}"))))
		nf, err := f.files(ctx, tree)
		if err != nil {
			return nil, err
		}
		next := map[string]sxFile{}
		for _, fl := range nf {
			next[fl.path] = fl
		}
		var tombs []string
		var docs []sxFile
		for p, fl := range cur {
			if n, ok := next[p]; !ok || n.blob != fl.blob {
				tombs = append(tombs, p)
			}
		}
		for p, fl := range next {
			if o, ok := cur[p]; !ok || o.blob != fl.blob {
				docs = append(docs, fl)
			}
		}
		sort.Slice(docs, func(a, b int) bool { return docs[a].path < docs[b].path })
		sort.Strings(tombs)
		changed = append(changed, len(tombs)+len(docs))
		l, _, err := f.buildLayer(ctx, tree, docs, tombs)
		if err != nil {
			return nil, err
		}
		f.layers = append(f.layers, l)
		for _, d := range docs {
			deltaPaths[d.path] = true
		}
		for _, t := range tombs {
			deltaPaths[t] = true
		}
		fresh = append(fresh, time.Since(t0))
		cur = next
		if len(f.layers)-1 >= 8 {
			tm := time.Now()
			var mdocs []sxFile
			var mtombs []string
			for p := range deltaPaths {
				if fl, ok := cur[p]; ok {
					mdocs = append(mdocs, fl)
				}
				mtombs = append(mtombs, p)
			}
			sort.Slice(mdocs, func(a, b int) bool { return mdocs[a].path < mdocs[b].path })
			sort.Strings(mtombs)
			ml, _, err := f.buildLayer(ctx, tree, mdocs, mtombs)
			if err != nil {
				return nil, err
			}
			f.layers = []*sxLayer{f.layers[0], ml}
			merges = append(merges, time.Since(tm))
		}
		prev = c
		if err := f.loadOracle(nf); err != nil {
			return nil, err
		}
		if (i+1)%every == 0 || i == len(commits)-1 {
			for _, q := range sxQuerySets[set] {
				or := f.oracleAnswer(nf, q, o)
				ts := time.Now()
				a, err := f.search(ctx, f.layers, q, o)
				if err != nil {
					return nil, err
				}
				qlat = append(qlat, time.Since(ts))
				ur.Checks++
				if a.key() != or.ans.key() {
					ur.Mismatches++
					if ur.FirstFailure == "" {
						ur.FirstFailure = fmt.Sprintf("commit %d %s query %s: %s", i+1, c, q.Name, diffAnswers(a, or.ans))
					}
				}
			}
		}
		if (i+1)%50 == 0 {
			fmt.Fprintf(os.Stderr, "update %d: fresh p50 %v, layers %d, checks %d mismatches %d\n", i+1, pctMs(fresh, 0.5), len(f.layers), ur.Checks, ur.Mismatches)
		}
	}
	sort.Ints(changed)
	ur.ChangedP50, ur.ChangedMax = changed[len(changed)/2], changed[len(changed)-1]
	ur.FreshMs = pctMs(fresh, 0.5, 0.99, 1)
	ur.ImportMs = pctMs(imp, 0.5, 0.99)
	ur.Merges = len(merges)
	ur.MergeMs = pctMs(merges, 0.5, 1)
	ur.QueryMs = pctMs(qlat, 0.5, 0.99)
	ur.FinalLayers = len(f.layers)
	return ur, nil
}

var _ = errors.New
