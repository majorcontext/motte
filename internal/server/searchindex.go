package server

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/internal/bucket"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/searchmeta"
	"go.majorcontext.com/motte/internal/store"
	"go.majorcontext.com/motte/meta"
	"go.majorcontext.com/motte/mtsx"
	"go.majorcontext.com/motte/search"
	"go.majorcontext.com/motte/search/trigram"
)

const (
	searchRetryDefault = 30 * time.Second
	searchRetryMax     = 10 * time.Minute
	searchTipsMax      = 4096
	searchAskAgain     = 15 * time.Minute
	searchReaderBytes  = 32 << 20
	searchRangeBytes   = 32 << 20
)

type searchTip struct {
	asked uint64
	at    time.Time
	ended bool
}

type searchTips struct {
	mu      sync.Mutex
	seq     uint64
	tips    map[string]searchTip
	took    map[string]time.Duration
	damaged map[string]trigram.Damage
}

func searchRefKey(repo store.Repo, ref string) string { return repo.String() + "\x00" + ref }

func (t *searchTips) markDamaged(key string, d trigram.Damage) (first bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if cur, ok := t.damaged[key]; ok && cur.Generation >= d.Generation {
		return false
	}
	if t.damaged == nil || len(t.damaged) >= searchTipsMax {
		t.damaged = make(map[string]trigram.Damage)
	}
	t.damaged[key] = d
	return true
}

func (t *searchTips) damagedAt(key string) (trigram.Damage, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	d, ok := t.damaged[key]
	return d, ok
}

func (t *searchTips) resolve(key string, gen int64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if d, ok := t.damaged[key]; ok && d.Generation == gen {
		delete(t.damaged, key)
	}
}

func (t *searchTips) renew(key string, now time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.tips == nil || len(t.tips) >= searchTipsMax {
		t.tips = make(map[string]searchTip)
	}
	t.seq++
	t.tips[key] = searchTip{asked: t.seq, at: now}
}

func searchTipKey(repo store.Repo, ref string, gen int64) string {
	return repo.String() + "\x00" + ref + "\x00" + strconv.FormatInt(gen, 10)
}

func (t *searchTips) ask(key string, now time.Time) (first, pending bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if tip, ok := t.tips[key]; ok && (tip.ended || now.Sub(tip.at) < searchAskAgain) {
		return false, !tip.ended
	}
	if t.tips == nil || len(t.tips) >= searchTipsMax {
		t.tips = make(map[string]searchTip)
	}
	t.seq++
	t.tips[key] = searchTip{asked: t.seq, at: now}
	return true, true
}

func (t *searchTips) begin() uint64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.seq++
	return t.seq
}

func (t *searchTips) end(key, repo string, began uint64, took time.Duration, done bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if tip, ok := t.tips[key]; ok && began > tip.asked {
		tip.ended = true
		t.tips[key] = tip
	}
	if !done {
		return
	}
	if t.took == nil || len(t.took) >= searchTipsMax {
		t.took = make(map[string]time.Duration)
	}
	t.took[repo] = took
}

func (t *searchTips) retryAfter(repo string) int {
	t.mu.Lock()
	d, ok := t.took[repo]
	t.mu.Unlock()
	if !ok {
		d = searchRetryDefault
	}
	return int(min(max(d, time.Second), searchRetryMax).Round(time.Second) / time.Second)
}

// searchRefs are the walk refs and their upstream tips, in name order.
func (s *Server) searchRefs() []string {
	refs := slices.Sorted(maps.Keys(s.walkRefs))
	for _, r := range refs[:len(refs):len(refs)] {
		refs = append(refs, upstreamPrefix+r)
	}
	slices.Sort(refs)
	return refs
}

func (s *Server) searchIndexOf(ctx context.Context, repo store.Repo, tree gitpack.SHA) (*trigram.Index, trigram.State, string, error) {
	pub := &searchmeta.Publisher{Meta: s.index, Repo: repo.String(), Clock: s.clock}
	for _, ref := range s.searchRefs() {
		st, err := pub.Load(ctx, ref)
		var corrupt *trigram.CorruptState
		if errors.As(err, &corrupt) {
			s.logger.WarnContext(ctx, "a search state failed its check; the request does not read it", "repo", repo.String(), "ref", ref, "error", err.Error())
			s.repairSearch(ctx, repo, ref, trigram.Damage{Generation: corrupt.Generation})
			continue
		}
		if err != nil {
			return nil, trigram.State{}, "", err
		}
		if st.Generation == 0 || st.Tree != tree.String() {
			continue
		}
		b, err := s.objects.RepoBucket(repo)
		if err != nil {
			return nil, trigram.State{}, "", err
		}
		return &trigram.Index{Store: b, Readers: s.layerReaders.Within(repo.String())}, st, ref, nil
	}
	return nil, trigram.State{}, "", nil
}

func (s *Server) repairSearch(ctx context.Context, repo store.Repo, name string, d trigram.Damage) {
	if !s.tips.markDamaged(searchRefKey(repo, name), d) {
		return
	}
	ref, err := s.index.Ref(ctx, repo.String(), name)
	if err == nil {
		var tip gitpack.SHA
		if tip, err = gitpack.ParseSHA(ref.Commit); err == nil {
			s.tips.renew(searchTipKey(repo, name, ref.Generation), s.clock.Now())
			s.objects.KeepWalk(repo, name, ref.Generation, tip)
			return
		}
	}
	s.logger.WarnContext(ctx, "the repair of a search index waits for the next move", "repo", repo.String(), "ref", name, "error", err.Error())
}

type indexDamage struct{ err error }

func (d *indexDamage) Error() string { return d.err.Error() }

func (d *indexDamage) Unwrap() error { return d.err }

func isIndexDamage(err error) bool {
	return errors.Is(err, mtsx.ErrCorrupt) || errors.Is(err, bucket.ErrNotFound)
}

type damageStream struct{ search.Stream }

func (d damageStream) Next(ctx context.Context) ([]search.Candidate, error) {
	w, err := d.Stream.Next(ctx)
	if isIndexDamage(err) {
		err = &indexDamage{err}
	}
	return w, err
}

func (s *Server) askSearchJob(ctx context.Context, repo store.Repo, commit gitpack.SHA) (bool, error) {
	for _, name := range s.searchRefs() {
		ref, err := s.index.Ref(ctx, repo.String(), name)
		var elsewhere *meta.HomeElsewhere
		if errors.Is(err, meta.ErrNotFound) || errors.As(err, &elsewhere) {
			continue
		}
		if err != nil {
			return false, err
		}
		if ref.Commit != commit.String() {
			continue
		}
		first, pending := s.tips.ask(searchTipKey(repo, name, ref.Generation), s.clock.Now())
		if first {
			s.objects.KeepWalk(repo, name, ref.Generation, commit)
		}
		return pending, nil
	}
	return false, nil
}

func (s *Server) unindexed(ctx context.Context, repo store.Repo, commit gitpack.SHA, msg string) error {
	pending, err := s.askSearchJob(ctx, repo, commit)
	if err != nil {
		return err
	}
	if !pending {
		return &searchFailure{code: api.CodeSearchUnindexed, msg: msg, det: map[string]any{"state": "absent"}}
	}
	retry := s.tips.retryAfter(repo.String())
	return &searchFailure{code: api.CodeSearchUnindexed, msg: msg, det: map[string]any{"state": "building", "retry_after_s": retry}, retry: retry}
}

type countedBlobs struct {
	src   search.Blobs
	bytes *int64
}

func (b countedBlobs) Blobs(ctx context.Context, ids []string, fn func(int, []byte) error) error {
	return b.src.Blobs(ctx, ids, func(i int, data []byte) error {
		*b.bytes += int64(len(data))
		return fn(i, data)
	})
}

type searchMetrics struct {
	answers  *prometheus.CounterVec
	verified *prometheus.CounterVec
	bytes    *prometheus.CounterVec
	seconds  *prometheus.HistogramVec

	started    prometheus.Counter
	jobs       *prometheus.HistogramVec
	jobScratch prometheus.Histogram
}

func newSearchMetrics(r *prometheus.Registry) *searchMetrics {
	m := &searchMetrics{
		answers:  prometheus.NewCounterVec(prometheus.CounterOpts{Name: "motte_search_answers_total", Help: "Answers of the search route, by the source of their candidates."}, []string{"source"}),
		verified: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "motte_search_verified_files_total", Help: "Candidate files that the search route verified, by the source of the candidates."}, []string{"source"}),
		bytes:    prometheus.NewCounterVec(prometheus.CounterOpts{Name: "motte_search_verified_bytes_total", Help: "Blob bytes that the search route read to verify candidates, by the source of the candidates."}, []string{"source"}),
		seconds:  prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "motte_search_duration_seconds", Help: "Time of the answers of the search route, by the source of their candidates.", Buckets: []float64{0.01, 0.025, 0.05, 0.1, 0.2, 0.3, 0.45, 0.6, 1, 2.5, 5, 10}}, []string{"source"}),
	}
	m.started = prometheus.NewCounter(prometheus.CounterOpts{Name: "motte_search_jobs_started_total", Help: "Search index jobs that started."})
	m.jobs = prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "motte_search_job_seconds", Help: "Time of the search index jobs that ended, by outcome: done, failed or skipped.", Buckets: []float64{0.1, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300, 600}}, []string{"outcome"})
	m.jobScratch = prometheus.NewHistogram(prometheus.HistogramOpts{Name: "motte_search_job_scratch_bytes", Help: "Scratch bytes that each search index job wrote.", Buckets: prometheus.ExponentialBuckets(1<<20, 4, 8)})
	for _, src := range []string{"index", "scan"} {
		m.answers.WithLabelValues(src)
		m.verified.WithLabelValues(src)
		m.bytes.WithLabelValues(src)
	}
	for _, o := range []string{"done", "failed", "skipped"} {
		m.jobs.WithLabelValues(o)
	}
	r.MustRegister(m.answers, m.verified, m.bytes, m.seconds, m.started, m.jobs, m.jobScratch)
	return m
}

func (m *searchMetrics) jobEnded(outcome string, took time.Duration, scratch int64, ran bool) {
	if m == nil {
		return
	}
	m.jobs.WithLabelValues(outcome).Observe(took.Seconds())
	if ran {
		m.jobScratch.Observe(float64(scratch))
	}
}

func (m *searchMetrics) observe(src string, verified int, bytes int64, took time.Duration) {
	if m == nil {
		return
	}
	m.answers.WithLabelValues(src).Inc()
	m.verified.WithLabelValues(src).Add(float64(verified))
	m.bytes.WithLabelValues(src).Add(float64(bytes))
	m.seconds.WithLabelValues(src).Observe(took.Seconds())
}
