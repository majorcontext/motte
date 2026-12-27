// Package layoutplan counts the pack reads that a cold blob stream makes for the small files of a commit: with the packs
// as they are, and with one more pack that holds these files in path order (a tree pack). It makes the stream for real,
// and the tree pack in memory only. Its report holds counts only.
package layoutplan

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"time"

	"go.majorcontext.com/motte/internal/bucket"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/midx"
	"go.majorcontext.com/motte/internal/store"
	"go.majorcontext.com/motte/meta"
)

var ErrNative = errors.New("the repository has native layers, which the plan does not read")

const (
	// smallFile is the largest file that a tree pack would hold.
	smallFile = 64 << 10
	history   = 30 * 24 * time.Hour
	sampling  = 6 * time.Hour
	// rebuildPercent is the share of missing files after which the rule under test builds the tree pack again.
	rebuildPercent = 5
	maxCommits     = 100_000
	// olderCommits is the commits in a row that must be older than history before the walk ends, because a clock can be
	// wrong for some commits.
	olderCommits = 1000
	// maxTreePack bounds the pack entries that a plan holds in memory.
	maxTreePack  = 1 << 30
	treePackName = "tree-pack-plan"
)

type Config struct {
	Bucket bucket.Store
	Repo   store.Repo
	// Manifest is the pack manifest row of the repository.
	Manifest []byte
	Commit   gitpack.SHA
	// MaxReads and MaxBytes bound the bucket reads of the plan.
	MaxReads, MaxBytes int64
}

// Reads are the pack reads of one stream by cause, as in the span of a read: the read-ahead, the other reads of a file,
// the reads of a file that the read-ahead dropped before its use, and the reads of delta bases.
type Reads struct{ Ahead, Demand, Miss, Base, Bytes int64 }

func (r Reads) All() int64 { return r.Ahead + r.Demand + r.Miss + r.Base }

// Drift is a tree pack of an earlier commit under the files of the commit.
type Drift struct {
	Hours, Missing int
	Reads          Reads
}

type Report struct {
	Layers, Packs, Objects              int
	Files, SmallFiles, LargeFiles       int
	SmallBytes, PackedBytes, LargeBytes int64
	Today, Fresh                        Reads
	// Ages holds the missing files of tree packs of earlier commits, without their reads.
	Ages []Drift
	// Worst is the youngest tree pack that lacks more than rebuildPercent of the files, and is nil when there is none.
	Worst                      *Drift
	Commits, Samples, Rebuilds int
	// OlderCommits is the older commits in a row that ended the walk. It is below olderCommits at the first commit.
	OlderCommits int
	// DatesMoved is the commits whose date was before that of a parent or after that of the head.
	DatesMoved, HistoryHours int
	BucketReads, BucketBytes int64
}

// fixed is the metadata of the plan: one manifest that never changes.
type fixed struct {
	store.PackIndex
	body []byte
}

func (f fixed) Manifest(context.Context, string) (meta.Manifest, error) {
	return meta.Manifest{Generation: 1, Body: f.body}, nil
}

// silent drops the log lines of the store, which name repositories and keys.
var silent = store.WithLogger(slog.New(slog.DiscardHandler))

type stageError struct {
	stage string
	err   error
}

func (e *stageError) Unwrap() error { return e.err }

// Error names the stage and one of the known causes. The text of any other error can hold the key of an object, so it
// gives the type alone.
func (e *stageError) Error() string {
	for _, known := range []error{ErrReads, ErrBytes, ErrTooLarge, ErrNative, bucket.ErrNotFound, store.ErrNotFound, context.Canceled, context.DeadlineExceeded} {
		if errors.Is(e.err, known) {
			return e.stage + ": " + known.Error()
		}
	}
	last := e.err
	for u := errors.Unwrap(last); u != nil; u = errors.Unwrap(last) {
		last = u
	}
	return fmt.Sprintf("%s: a read failed (%T)", e.stage, last)
}

type plan struct {
	Config
	g *guard
	m midx.Manifest
	// packed holds the whole pack entry of each small file that a tree pack of the plan needs, and held their bytes.
	packed map[gitpack.SHA][]byte
	held   int64
}

// Run counts the reads. An error names no object of the repository.
func Run(ctx context.Context, c Config) (Report, error) {
	var r Report
	p := &plan{Config: c, g: newGuard(c.Bucket, c.MaxReads, c.MaxBytes), packed: map[gitpack.SHA][]byte{}}
	stage, err := p.run(ctx, &r)
	if failed := p.g.failure(); failed != nil {
		err = failed
	}
	if err != nil {
		return Report{}, &stageError{stage, err}
	}
	r.BucketReads, r.BucketBytes = p.g.reads.Load(), p.g.held.Load()
	return r, nil
}

func (p *plan) run(ctx context.Context, r *Report) (stage string, err error) {
	stage = "read the manifest"
	if p.m, err = midx.DecodeManifest(p.Manifest); err != nil {
		return stage, err
	}
	if slices.ContainsFunc(p.m.Layers, midx.Entry.IsNative) {
		return stage, ErrNative
	}
	svc := store.New(p.g, fixed{body: p.Manifest}, silent)
	defer svc.StopLoads()

	stage = "read the commits"
	commits, err := p.commits(ctx, svc, r)
	if err != nil {
		return stage, err
	}
	samples := sample(commits)
	r.Commits, r.Samples = len(commits), len(samples)
	r.HistoryHours = int(commits[0].Time.Sub(commits[len(commits)-1].Time) / time.Hour)

	stage = "read the trees"
	ts := &trees{svc: svc, repo: p.Repo, at: map[gitpack.SHA][]item{}, limit: headEntries}
	if err := ts.loadAll(ctx, samples[0].Tree); err != nil {
		return stage, err
	}
	ts.limit = maxEntries
	for _, s := range samples[1:] {
		if err := ts.load(ctx, s.Tree); err != nil {
			return stage, err
		}
	}
	if err := ts.files(samples[0].Tree, func(it item) {
		r.Files++
		if it.size > smallFile {
			r.LargeFiles++
			r.LargeBytes += it.size
		}
	}); err != nil {
		return stage, err
	}
	head := ts.small(samples[0].Tree)
	r.SmallFiles = len(head)
	r.Rebuilds = rebuilds(ts, samples)
	worst := p.drift(r, ts, samples, head)

	r.Layers = len(p.m.Layers)
	for _, e := range p.m.Layers {
		r.Packs += e.NPacks
		r.Objects += e.Objects
	}

	stage = "read the files"
	if r.Today, err = p.stream(ctx, p.g, p.Manifest, head, func(sha gitpack.SHA, d []byte) error {
		r.SmallBytes += int64(len(d))
		return p.pack(sha, d)
	}); err != nil {
		return stage, err
	}
	r.PackedBytes = p.held
	if worst != nil {
		var gone []gitpack.SHA
		for _, sha := range ts.small(worst.Tree) {
			if p.packed[sha] == nil {
				gone = append(gone, sha)
			}
		}
		if _, err := p.stream(ctx, p.g, p.Manifest, gone, p.pack); err != nil {
			return stage, err
		}
	}

	stage = "read the files with a tree pack"
	if r.Fresh, err = p.withTreePack(ctx, head, head); err != nil {
		return stage, err
	}
	if worst != nil {
		r.Worst.Reads, err = p.withTreePack(ctx, head, ts.small(worst.Tree))
	}
	return stage, err
}

// commits returns the commits of the last 30 days of first parents, newest first, with dates that never rise.
func (p *plan) commits(ctx context.Context, svc *store.Service, r *Report) (out []store.CommitInfo, err error) {
	full := false
	err = svc.FirstParents(ctx, p.Repo, p.Commit, func(c store.CommitInfo) bool {
		if full = len(out) == maxCommits; full {
			return false
		}
		out = append(out, store.CommitInfo{Tree: c.Tree, Time: c.Time})
		if r.OlderCommits++; !c.Time.Before(out[0].Time.Add(-history)) {
			r.OlderCommits = 0
		}
		return r.OlderCommits < olderCommits
	})
	if err != nil {
		return nil, err
	}
	if full {
		return nil, ErrTooLarge
	}
	out = out[:len(out)-r.OlderCommits]
	var parent time.Time
	for i := range slices.Backward(out) {
		at := out[i].Time
		if at.After(out[0].Time) {
			at = out[0].Time
		}
		if at.Before(parent) {
			at = parent
		}
		if !at.Equal(out[i].Time) {
			r.DatesMoved++
		}
		out[i].Time, parent = at, at
	}
	return out, nil
}

// sample returns the newest commit, and then the newest commit of each earlier step of sampling.
func sample(commits []store.CommitInfo) []store.CommitInfo {
	out := commits[:1:1]
	next := commits[0].Time.Add(-sampling)
	for _, c := range commits[1:] {
		if !c.Time.After(next) {
			out = append(out, c)
			for !next.Before(c.Time) {
				next = next.Add(-sampling)
			}
		}
	}
	return out
}

func missing(files []gitpack.SHA, pack map[gitpack.SHA]bool) (n int) {
	for _, sha := range files {
		if !pack[sha] {
			n++
		}
	}
	return n
}

func set(files []gitpack.SHA) map[gitpack.SHA]bool {
	m := make(map[gitpack.SHA]bool, len(files))
	for _, sha := range files {
		m[sha] = true
	}
	return m
}

func over(missing, files int) bool { return missing*100 > files*rebuildPercent }

// rebuilds counts the builds that follow the first one when the rule looks at each sample, at least sampling apart.
func rebuilds(ts *trees, samples []store.CommitInfo) (n int) {
	pack := set(ts.small(samples[len(samples)-1].Tree))
	built := samples[len(samples)-1].Time
	for _, s := range slices.Backward(samples[:len(samples)-1]) {
		if s.Time.Sub(built) < sampling {
			continue
		}
		if files := ts.small(s.Tree); over(missing(files, pack), len(files)) {
			pack, built = set(files), s.Time
			n++
		}
	}
	return n
}

// drift records how many files of head the tree packs of earlier samples lack, and returns the sample of Worst.
func (p *plan) drift(r *Report, ts *trees, samples []store.CommitInfo, head []gitpack.SHA) (worst *store.CommitInfo) {
	ages := []int{6, 24, 72, 168, 336, 696}
	for i := range samples[1:] {
		s := &samples[i+1]
		d := Drift{Hours: int(samples[0].Time.Sub(s.Time) / time.Hour)}
		wanted := len(ages) > 0 && d.Hours >= ages[0]
		if !wanted && worst != nil {
			continue
		}
		d.Missing = missing(head, set(ts.small(s.Tree)))
		if wanted {
			r.Ages = append(r.Ages, d)
			for len(ages) > 0 && d.Hours >= ages[0] {
				ages = ages[1:]
			}
		}
		if worst == nil && over(d.Missing, len(head)) {
			worst = s
			r.Worst = &d
		}
	}
	return worst
}

// pack keeps the entry of a file as a pack without deltas holds it.
func (p *plan) pack(sha gitpack.SHA, d []byte) error {
	const header, trailer = 12, 20
	one, _, _ := gitpack.Build([]gitpack.Object{{Type: gitpack.Blob, Data: d}})
	entry := bytes.Clone(one[header : len(one)-trailer])
	p.packed[sha] = entry
	if p.held += int64(len(entry)); p.held > maxTreePack {
		return ErrTooLarge
	}
	return nil
}

// stream reads files as a cold server does for a blob stream.
func (p *plan) stream(ctx context.Context, st bucket.Store, manifest []byte, files []gitpack.SHA, fn func(gitpack.SHA, []byte) error) (Reads, error) {
	svc := store.New(st, fixed{body: manifest}, silent)
	defer svc.StopLoads()
	ctx, s := store.WithStats(ctx)
	err := svc.BlobsEach(ctx, p.Repo, files, nil, fn)
	return Reads{s.PrefetchReads.Load(), s.DemandReads.Load(), s.MissReads.Load(), s.BaseReads.Load(), s.RangeBytes.Load()}, err
}

// withTreePack reads files with a tree pack of tree as the newest layer.
func (p *plan) withTreePack(ctx context.Context, files, tree []gitpack.SHA) (Reads, error) {
	drop := func(gitpack.SHA, []byte) error { return nil }
	if len(tree) == 0 {
		return p.stream(ctx, p.g, p.Manifest, files, drop)
	}
	data := make([]byte, 12, 12+p.held+20)
	idx := make([]gitpack.IdxEntry, 0, len(tree))
	for _, sha := range tree {
		idx = append(idx, gitpack.IdxEntry{Name: sha, Off: uint32(len(data))})
		data = append(data, p.packed[sha]...)
	}
	data = append(data, make([]byte, 20)...)
	slices.SortFunc(idx, func(a, b gitpack.IdxEntry) int { return bytes.Compare(a.Name[:], b.Name[:]) })
	pk := midx.Pack{ID: treePackName, Bytes: int64(len(data))}.Keyed()
	packKey, err := store.ObjectKey(p.Repo, pk.Key)
	if err != nil {
		return Reads{}, err
	}
	idxKey, err := store.ObjectKey(p.Repo, pk.Idx)
	if err != nil {
		return Reads{}, err
	}
	m := p.m
	m.Layers = append(slices.Clone(m.Layers), midx.Entry{Key: pk.Idx, Objects: len(idx), Bytes: pk.Bytes, NPacks: 1, Packs: []midx.Pack{pk}})
	manifest, err := m.Encode()
	if err != nil {
		return Reads{}, err
	}
	st := overlay{p.g, map[string][]byte{packKey: data, idxKey: gitpack.BuildIdx(idx, [20]byte{})}}
	return p.stream(ctx, st, manifest, files, drop)
}

// Write prints the report, one count in each line.
func (r Report) Write(w io.Writer) error {
	var b bytes.Buffer
	line := func(name string, v any) { fmt.Fprintf(&b, "%-34s %v\n", name, v) }
	reads := func(name string, x Reads) {
		line(name+".pack_reads", x.All())
		line(name+".pack_bytes", x.Bytes)
		line(name+".prefetch_reads", x.Ahead)
		line(name+".demand_reads", x.Demand)
		line(name+".miss_reads", x.Miss)
		line(name+".base_reads", x.Base)
	}
	line("repository.layers", r.Layers)
	line("repository.packs", r.Packs)
	line("repository.objects", r.Objects)
	line("commit.files", r.Files)
	line("commit.small_files_distinct", r.SmallFiles)
	line("commit.small_bytes", r.SmallBytes)
	line("commit.small_bytes_packed", r.PackedBytes)
	line("commit.large_files", r.LargeFiles)
	line("commit.large_bytes", r.LargeBytes)
	reads("today", r.Today)
	reads("tree_pack_fresh", r.Fresh)
	if r.Worst != nil {
		line("tree_pack_before_rebuild.hours", r.Worst.Hours)
		line("tree_pack_before_rebuild.missing", r.Worst.Missing)
		reads("tree_pack_before_rebuild", r.Worst.Reads)
	}
	for _, d := range r.Ages {
		line(fmt.Sprintf("age_%dh.missing", d.Hours), d.Missing)
	}
	line("history.hours", r.HistoryHours)
	line("history.commits", r.Commits)
	line("history.older_commits", r.OlderCommits)
	line("history.dates_moved", r.DatesMoved)
	line("history.samples", r.Samples)
	line("history.rebuilds", r.Rebuilds)
	line("bucket.reads", r.BucketReads)
	line("bucket.bytes", r.BucketBytes)
	_, err := w.Write(b.Bytes())
	return err
}
