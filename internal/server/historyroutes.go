package server

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"go.majorcontext.com/motte/internal/clock"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/history"
	"go.majorcontext.com/motte/internal/store"
)

var (
	errHistoryIncomplete = errors.New("history incomplete")
	errHistoryTooLarge   = errors.New("history query too large")
	errHistoryTimeout    = errors.New("history query timeout")
	errPageMemory        = errors.New("history page ends for memory")
	errPageBound         = errors.New("history page ends for a bound")
	errPeak              = errors.New("history read passes the peak of its reservation")
)

const (
	historyFirst    = 16 << 20
	nodeBytes       = 160
	historyBase     = 12 << 20
	historyRestarts = 4
	defaultLog      = 100
	maxLog          = 1000
	maxLogChanges   = 256
	defaultDiff     = 1000
	maxDiff         = 10000
)

type restart struct{ need int64 }

func (restart) Error() string { return "history request restarts under a larger reservation" }

type historyMetrics struct {
	requests *prometheus.CounterVec
	pageEnds *prometheus.CounterVec
	commits  *prometheus.CounterVec
	inflight prometheus.Gauge
	waits    prometheus.Counter
}

type histPool struct {
	sem chan struct{}
	m   *historyMetrics
}

func newHistPool(n int, m *historyMetrics) *histPool {
	return &histPool{sem: make(chan struct{}, n), m: m}
}

func (p *histPool) acquire(ctx context.Context) (func(), error) {
	select {
	case p.sem <- struct{}{}:
	default:
		p.m.waits.Inc()
		select {
		case p.sem <- struct{}{}:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	p.m.inflight.Inc()
	return func() {
		p.m.inflight.Dec()
		<-p.sem
	}, nil
}

func newHistoryMetrics(r *prometheus.Registry) *historyMetrics {
	m := &historyMetrics{
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "motte_history_requests_total", Help: "History requests by route and outcome."}, []string{"route", "outcome"}),
		pageEnds: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "motte_history_page_ends_total", Help: "History pages by route and the reason that ended them."}, []string{"route", "reason"}),
		commits:  prometheus.NewCounterVec(prometheus.CounterOpts{Name: "motte_history_log_commits_total", Help: "Commits of history log pages by state."}, []string{"state"}),
		inflight: prometheus.NewGauge(prometheus.GaugeOpts{Name: "motte_history_ranges_in_flight", Help: "Bucket ranges that history requests read at this moment."}),
		waits:    prometheus.NewCounter(prometheus.CounterOpts{Name: "motte_history_range_waits_total", Help: "Reads of history requests that waited for a free slot of the global limit."}),
	}
	for _, route := range []string{"diff", "log", "merge_base"} {
		for _, o := range []string{"ok", "cap", "timeout", "incomplete", "busy", "invalid", "error"} {
			m.requests.WithLabelValues(route, o)
		}
		for _, p := range []string{"end", "limit", "bytes", "work", "deadline", "memory"} {
			m.pageEnds.WithLabelValues(route, p)
		}
	}
	for _, st := range []string{"ok", "paged", "incomplete", "omitted"} {
		m.commits.WithLabelValues(st)
	}
	r.MustRegister(m.requests, m.pageEnds, m.commits, m.inflight, m.waits)
	return m
}

type histMem struct {
	s        *Server
	releases []func()
	held     int64
	objects  int64
	retained int64
	cap      int64
	rows     *int
}

func (m *histMem) release() {
	for _, f := range m.releases {
		f()
	}
	m.releases, m.held, m.objects, m.retained = nil, 0, 0, 0
}

func (m *histMem) take(ctx context.Context, r *http.Request, n int64) error {
	start := time.Now()
	rel, err := m.s.objects.Reserve(ctx, n)
	store.StatsFrom(r.Context()).AddSlotWait(time.Since(start))
	if err != nil {
		return err
	}
	m.releases, m.held = []func(){rel}, n
	return nil
}

func (m *histMem) check(size int64) error {
	want := historyBase + 4*(m.objects+size) + m.retained
	if want > m.cap {
		return errPeak
	}
	if want <= m.held {
		return nil
	}
	if *m.rows == 0 {
		return restart{need: min(m.cap, max(want, 2*m.held))}
	}
	rel, ok := m.s.objects.TryReserve(want - m.held)
	if !ok {
		return errPageMemory
	}
	m.releases, m.held = append(m.releases, rel), want
	return nil
}

func (m *histMem) retain(n int64) error {
	m.retained += n
	return m.check(0)
}

type histReq struct {
	s      *Server
	r      *http.Request
	route  string
	ctx    context.Context
	cancel context.CancelFunc
	mem    histMem
	rows   int

	trees, treeBytes, entries int
	steps, commits            int
	restarts                  int
	pageEnd                   string
}

func (s *Server) newHistReq(r *http.Request, route string) *histReq {
	ctx, cancel := clock.WithTimeout(r.Context(), s.clock, s.limits.HistoryDeadline, "history")
	q := &histReq{s: s, r: r, route: route, ctx: ctx, cancel: cancel}
	q.mem = histMem{s: s, rows: &q.rows, cap: historyBase + 4*int64(s.limits.Object)}
	if route == "diff" {
		q.mem.cap = historyBase + 4*s.limits.HistoryTrees
	}
	return q
}

func (q *histReq) serve(fn func() error) (err error) {
	done := false
	defer func() {
		if !done {
			err = errors.New("history handler did not return")
		}
		q.finish(err)
	}()
	err = fn()
	done = true
	return err
}

func (q *histReq) timedOut() bool {
	return q.r.Context().Err() == nil && errors.Is(q.ctx.Err(), context.DeadlineExceeded)
}

func (q *histReq) resetPage() {
	q.rows, q.trees, q.treeBytes, q.entries, q.steps, q.commits, q.pageEnd = 0, 0, 0, 0, 0, 0, ""
	q.mem.objects, q.mem.retained = 0, 0
}

func (q *histReq) run(fn func() error) error {
	if err := q.mem.take(q.ctx, q.r, historyFirst); err != nil {
		return q.mapCtx(err)
	}
	for {
		q.resetPage()
		err := fn()
		var rs restart
		if !errors.As(err, &rs) {
			return q.mapCtx(err)
		}
		q.mem.release()
		if q.restarts >= historyRestarts {
			return store.ErrBusy
		}
		q.restarts++
		if err := q.mem.take(q.ctx, q.r, rs.need); err != nil {
			return q.mapCtx(err)
		}
	}
}

func (q *histReq) mapCtx(err error) error {
	switch {
	case err == nil:
		return nil
	case q.timedOut():
		return errHistoryTimeout
	}
	return err
}

func (q *histReq) finish(err error) {
	q.mem.release()
	defer q.cancel()
	m := q.s.hmetrics
	outcome := "ok"
	switch {
	case err == nil:
	case errors.Is(err, errHistoryTooLarge):
		outcome = "cap"
	case errors.Is(err, errHistoryTimeout):
		outcome = "timeout"
	case errors.Is(err, errHistoryIncomplete):
		outcome = "incomplete"
	case errors.Is(err, store.ErrBusy):
		outcome = "busy"
	case errors.Is(err, store.ErrInvalid), errors.Is(err, errBody), errors.Is(err, store.ErrNotFound):
		outcome = "invalid"
	default:
		outcome = "error"
	}
	m.requests.WithLabelValues(q.route, outcome).Inc()
	if q.pageEnd != "" {
		m.pageEnds.WithLabelValues(q.route, q.pageEnd).Inc()
	}
	trace.SpanFromContext(q.r.Context()).SetAttributes(attribute.Int("rows", q.rows), attribute.Int("trees", q.trees), attribute.Int64("tree_bytes", int64(q.treeBytes)), attribute.Int("entries", q.entries), attribute.Int("steps", q.steps), attribute.Int("commits", q.commits), attribute.Int("restarts", q.restarts), attribute.String("page_end", q.pageEnd))
}

func (q *histReq) writeBody(w http.ResponseWriter, body []byte) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(body)
}

type histSource struct {
	q          *histReq
	reader     *store.Reader
	maxBytes   int64
	maxEntries int
	bytes      int64
	entries    int

	peeked      map[history.SHA][]byte
	peekedBytes int64
}

var errPeekSkip = errors.New("history peek skipped")

const (
	prefetchTrees     = 32
	prefetchTreeBytes = 64 << 10
)

func (m *histMem) room(n int64) bool {
	want := historyBase + 4*(m.objects+n) + m.retained
	if want > m.cap {
		return false
	}
	if want <= m.held {
		return true
	}
	rel, ok := m.s.objects.TryReserve(want - m.held)
	if !ok {
		return false
	}
	m.releases, m.held = append(m.releases, rel), want
	return true
}

func (t *histSource) Prefetch(ctx context.Context, ids []history.SHA) {
	for len(ids) > 0 {
		k := min(len(ids), prefetchTrees)
		for k > 0 && !t.q.mem.room(int64(k)*prefetchTreeBytes) {
			k /= 2
		}
		if k == 0 || ctx.Err() != nil {
			return
		}
		t.reader.Prefetch(ctx, ids[:k])
		ids = ids[k:]
	}
}

const peekWorkers = 8

func (t *histSource) Peek(ctx context.Context, ids []history.SHA) map[history.SHA][]history.Entry {
	ids = slices.Compact(slices.SortedFunc(slices.Values(ids), func(a, b history.SHA) int { return bytes.Compare(a[:], b[:]) }))
	out := make(map[history.SHA][]history.Entry, len(ids))
	var mu sync.Mutex
	var wg sync.WaitGroup
	var crash any
	next := make(chan history.SHA)
	for range min(peekWorkers, len(ids)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() {
				if r := recover(); r != nil {
					mu.Lock()
					crash = r
					mu.Unlock()
				}
			}()
			for id := range next {
				entries, ok := t.peekOne(ctx, id, &mu)
				if ok {
					mu.Lock()
					out[id] = entries
					mu.Unlock()
				}
			}
		}()
	}
	for _, id := range ids {
		if ctx.Err() != nil {
			break
		}
		select {
		case next <- id:
		case <-ctx.Done():
		}
	}
	close(next)
	wg.Wait()
	if crash != nil {
		panic(crash)
	}
	return out
}

func (t *histSource) peekOne(ctx context.Context, id history.SHA, mu *sync.Mutex) ([]history.Entry, bool) {
	mu.Lock()
	data, ok := t.peeked[id]
	mu.Unlock()
	if !ok {
		rel, err := t.q.s.hpool.acquire(ctx)
		if err != nil {
			return nil, false
		}
		var typ gitpack.Type
		var reserved int64
		typ, data, err = t.reader.GetCharged(ctx, id, func(size int64) error {
			mu.Lock()
			defer mu.Unlock()
			if size > prefetchTreeBytes || !t.q.mem.room(t.peekedBytes+size) {
				return errPeekSkip
			}
			t.peekedBytes += size
			reserved = size
			return nil
		})
		rel()
		if err != nil || typ != gitpack.Tree {
			mu.Lock()
			t.peekedBytes -= reserved
			mu.Unlock()
			return nil, false
		}
		mu.Lock()
		if t.peeked == nil {
			t.peeked = map[history.SHA][]byte{}
		}
		t.peeked[id] = data
		mu.Unlock()
	}
	entries, err := history.ParseTree(data)
	return entries, err == nil
}

func (t *histSource) take(ctx context.Context, id history.SHA) (gitpack.Type, []byte, error) {
	data, ok := t.peeked[id]
	if !ok {
		return t.reader.GetCharged(ctx, id, t.q.mem.check)
	}
	delete(t.peeked, id)
	t.peekedBytes -= int64(len(data))
	if err := t.q.mem.check(int64(len(data))); err != nil {
		return 0, nil, err
	}
	return gitpack.Tree, data, nil
}

func (t *histSource) Tree(ctx context.Context, id history.SHA) ([]history.Entry, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	typ, data, err := t.take(ctx, id)
	if err != nil {
		return nil, mapMissing(err)
	}
	if typ != gitpack.Tree {
		return nil, history.ErrInvalid
	}
	if t.bytes+int64(len(data)) > t.maxBytes {
		return nil, errPageBound
	}
	entries, err := history.ParseTree(data)
	if err != nil {
		return nil, err
	}
	if store.DuplicateName(data) {
		return nil, store.ErrDuplicateName
	}
	if t.entries+len(entries) > t.maxEntries {
		return nil, errPageBound
	}
	t.bytes += int64(len(data))
	t.entries += len(entries)
	t.q.mem.objects += int64(len(data))
	t.q.trees++
	t.q.treeBytes += len(data)
	t.q.entries += len(entries)
	return entries, nil
}

func mapMissing(err error) error {
	if errors.Is(err, store.ErrNotFound) {
		return history.ErrMissing
	}
	return err
}

type commitRead struct {
	commit history.Commit
	size   int64
	data   []byte
}

func (q *histReq) readCommit(reader *store.Reader, sha history.SHA, keep bool) (commitRead, error) {
	if err := q.ctx.Err(); err != nil {
		return commitRead{}, err
	}
	typ, data, err := reader.GetCharged(q.ctx, sha, q.mem.check)
	if err != nil {
		return commitRead{}, err
	}
	if typ != gitpack.Commit {
		return commitRead{}, store.ErrInvalid
	}
	c, err := history.ParseCommit(data)
	if err != nil {
		return commitRead{}, store.ErrInvalid
	}
	out := commitRead{commit: c, size: int64(len(data))}
	q.mem.objects += out.size
	if keep {
		out.data = data
	}
	return out, nil
}

func (q *histReq) named(reader *store.Reader, sha history.SHA, keep bool) (commitRead, error) {
	c, err := q.readCommit(reader, sha, keep)
	return c, histErr(err)
}

func (q *histReq) parentOf(reader *store.Reader, sha history.SHA) (commitRead, error) {
	c, err := q.readCommit(reader, sha, false)
	if errors.Is(err, store.ErrNotFound) {
		return c, history.ErrMissing
	}
	return c, err
}

func parseQuery(r *http.Request, allowed ...string) (map[string]string, error) {
	out := map[string]string{}
	for k, v := range r.URL.Query() {
		ok := false
		for _, a := range allowed {
			ok = ok || a == k
		}
		if !ok || len(v) != 1 {
			return nil, store.ErrInvalid
		}
		out[k] = v[0]
	}
	return out, nil
}

func parseName(s string) (history.SHA, error) {
	if !lowerHex(s, 40, 40) {
		return history.SHA{}, store.ErrInvalid
	}
	return parseSHA(s)
}

func parseCount(q map[string]string, key string, def, max int) (int, error) {
	v, ok := q[key]
	if !ok {
		return def, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 1 || n > max {
		return 0, store.ErrInvalid
	}
	return n, nil
}

func appendString(b []byte, s string) []byte {
	enc, _ := json.Marshal(s)
	return append(b, enc...)
}

func appendSide(b []byte, s *history.Side) []byte {
	if s == nil {
		return append(b, "null"...)
	}
	b = append(b, `{"mode":"`...)
	b = strconv.AppendUint(b, uint64(s.Mode), 8)
	b = append(b, `","id":"`...)
	b = append(b, hex.EncodeToString(s.ID[:])...)
	return append(b, `"}`...)
}

func appendChange(b []byte, c history.Change) []byte {
	if utf8.Valid(c.Path) {
		b = append(b, `{"path":`...)
		b = appendString(b, string(c.Path))
	} else {
		b = append(b, `{"path_b64":"`...)
		b = append(b, base64.StdEncoding.EncodeToString(c.Path)...)
		b = append(b, '"')
	}
	b = append(b, `,"old":`...)
	b = appendSide(b, c.Old)
	b = append(b, `,"new":`...)
	b = appendSide(b, c.New)
	return append(b, '}')
}

func (s *Server) cursorTrailer() int {
	return base64.RawURLEncoding.EncodedLen(s.limits.HistoryPath+256) + 64
}

func (s *Server) getDiff(w http.ResponseWriter, r *http.Request, c call) error {
	q := s.newHistReq(r, "diff")
	return q.serve(func() error { return q.diff(w, c) })
}

func (q *histReq) diff(w http.ResponseWriter, c call) error {
	p, err := parseQuery(q.r, "to", "from", "first_parent", "limit", "after", "repo")
	if err != nil {
		return err
	}
	to, err := parseName(p["to"])
	if err != nil {
		return err
	}
	_, hasFrom := p["from"]
	firstParent := false
	if v, ok := p["first_parent"]; ok {
		if v != "1" {
			return store.ErrInvalid
		}
		firstParent = true
	}
	if hasFrom == firstParent {
		return store.ErrInvalid
	}
	var from history.SHA
	if hasFrom {
		if from, err = parseName(p["from"]); err != nil {
			return err
		}
	}
	limit, err := parseCount(p, "limit", defaultDiff, maxDiff)
	if err != nil {
		return err
	}
	form := history.FormFrom
	if firstParent {
		form = history.FormFirstParent
	}
	var cur *history.Cursor
	if raw, ok := p["after"]; ok {
		dc, err := history.DecodeCursor(raw)
		if err != nil || dc.Repo != c.claims.Repo || dc.Form != form || dc.To != to {
			return errBody
		}
		cur = &dc
	}
	reader, err := q.reader(c.repo)
	if err != nil {
		return q.mapCtx(err)
	}
	var body []byte
	err = q.run(func() error {
		var err error
		body, err = q.diffPage(reader, c, to, from, form, limit, cur)
		return err
	})
	if err != nil {
		return err
	}
	q.writeBody(w, body)
	return nil
}

func (q *histReq) diffPage(reader *store.Reader, c call, to, from history.SHA, form history.Form, limit int, cur *history.Cursor) ([]byte, error) {
	toC, err := q.named(reader, to, false)
	if err != nil {
		return nil, err
	}
	var fromID *history.SHA
	var oldTree *history.SHA
	switch {
	case form == history.FormFrom:
		fc, err := q.named(reader, from, false)
		if err != nil {
			return nil, err
		}
		fromID, oldTree = &from, &fc.commit.Tree
	case len(toC.commit.Parents) > 0:
		parent := toC.commit.Parents[0]
		pc, err := q.parentOf(reader, parent)
		if err != nil {
			return nil, histErr(err)
		}
		fromID, oldTree = &parent, &pc.commit.Tree
	}
	if cur != nil && (cur.From == nil) != (fromID == nil) || cur != nil && fromID != nil && *cur.From != *fromID {
		return nil, errBody
	}
	var after []byte
	if cur != nil {
		after = cur.Path
	}
	lim := q.s.limits
	src := &histSource{q: q, reader: reader, maxBytes: lim.HistoryTrees, maxEntries: lim.HistoryEntries}
	trailer := q.s.cursorTrailer()
	buf := make([]byte, 0, 4096)
	buf = append(buf, `{"from":`...)
	if fromID == nil {
		buf = append(buf, "null"...)
	} else {
		buf = append(buf, '"')
		buf = append(buf, hex.EncodeToString(fromID[:])...)
		buf = append(buf, '"')
	}
	buf = append(buf, `,"to":"`...)
	buf = append(buf, hex.EncodeToString(to[:])...)
	buf = append(buf, `","changes":[`...)
	var last []byte
	pathRefused := false
	emit := func(ch history.Change) history.Verdict {
		if len(ch.Path) > lim.HistoryPath {
			pathRefused = true
			q.pageEnd = "work"
			return history.Refuse
		}
		if q.rows > 0 && q.ctx.Err() != nil {
			q.pageEnd = "deadline"
			return history.Refuse
		}
		start := len(buf)
		if q.rows > 0 {
			buf = append(buf, ',')
		}
		buf = appendChange(buf, ch)
		if q.rows > 0 && int64(len(buf)+trailer) > lim.HistoryPage {
			buf = buf[:start]
			q.pageEnd = "bytes"
			return history.Refuse
		}
		q.rows++
		last = ch.Path
		if q.rows >= limit {
			q.pageEnd = "limit"
			return history.TakeAndStop
		}
		return history.Take
	}
	complete, err := history.Diff(q.ctx, src, oldTree, &toC.commit.Tree, after, lim.HistoryPath, emit)
	if err != nil {
		switch {
		case q.rows > 0 && (errors.Is(err, errPageMemory) || errors.Is(err, errPeak)):
			q.pageEnd = "memory"
		case q.rows > 0 && errors.Is(err, errPageBound):
			q.pageEnd = "work"
		case q.rows > 0 && q.timedOut():
			q.pageEnd = "deadline"
		default:
			return nil, histErr(err)
		}
		complete = false
	}
	if !complete && q.rows == 0 && pathRefused {
		return nil, errHistoryTooLarge
	}
	if complete {
		q.pageEnd = "end"
	}
	buf = append(buf, `],"next":`...)
	if complete || q.rows == 0 {
		buf = append(buf, "null"...)
	} else {
		cursor := history.Cursor{Repo: c.claims.Repo, Form: form, From: fromID, To: to, Path: last}
		buf = append(buf, '"')
		buf = append(buf, cursor.Encode()...)
		buf = append(buf, '"')
	}
	return append(buf, "}\n"...), nil
}

func histErr(err error) error {
	switch {
	case errors.Is(err, history.ErrMissing):
		return errHistoryIncomplete
	case errors.Is(err, errPageBound), errors.Is(err, errPeak):
		return errHistoryTooLarge
	case errors.Is(err, history.ErrInvalid):
		return store.ErrInvalid
	case errors.Is(err, history.ErrTooLarge):
		return errHistoryTooLarge
	}
	return err
}

func (s *Server) getLog(w http.ResponseWriter, r *http.Request, c call) error {
	q := s.newHistReq(r, "log")
	return q.serve(func() error { return q.log(w, c) })
}

type logRow struct {
	state   string
	changes []byte
	omitted bool
}

func (q *histReq) log(w http.ResponseWriter, c call) error {
	p, err := parseQuery(q.r, "first_parent", "limit", "changes", "repo")
	if err != nil {
		return err
	}
	sha, err := parseName(q.r.PathValue("sha"))
	if err != nil {
		return err
	}
	if p["first_parent"] != "1" {
		return store.ErrInvalid
	}
	withChanges := false
	if v, ok := p["changes"]; ok {
		if v != "names" {
			return store.ErrInvalid
		}
		withChanges = true
	}
	max := maxLog
	if withChanges {
		max = maxLogChanges
	}
	limit, err := parseCount(p, "limit", min(defaultLog, max), max)
	if err != nil {
		return err
	}
	reader, err := q.reader(c.repo)
	if err != nil {
		return q.mapCtx(err)
	}
	var body []byte
	err = q.run(func() error {
		var err error
		body, err = q.logPage(reader, sha, limit, withChanges)
		return err
	})
	if err != nil {
		return err
	}
	q.writeBody(w, body)
	return nil
}

func (q *histReq) parentHeld(reader *store.Reader, sha history.SHA) (bool, error) {
	if _, _, _, ok, err := reader.GraphCommit(q.ctx, sha); err != nil {
		return false, err
	} else if ok {
		return true, nil
	}
	held, err := reader.Has(q.ctx, []history.SHA{sha})
	if err != nil {
		return false, err
	}
	return len(held) == 1 && held[0], nil
}

func (q *histReq) logPage(reader *store.Reader, start history.SHA, limit int, withChanges bool) ([]byte, error) {
	lim := q.s.limits
	trailer := 128
	buf := append(make([]byte, 0, 4096), `{"commits":[`...)
	cur := start
	var next *history.SHA
	end := ""
	states := map[string]int{}
	endPage := func(reason string) {
		q.pageEnd = reason
		next = &cur
	}
	for first := true; ; first = false {
		cr, err := q.readCommit(reader, cur, true)
		if err != nil {
			switch {
			case first:
				return nil, q.logFailure(err)
			case errors.Is(err, errPageMemory), errors.Is(err, errPeak):
				endPage("memory")
			case errors.Is(err, errPageBound):
				endPage("work")
			case q.timedOut():
				endPage("deadline")
			default:
				return nil, q.logFailure(err)
			}
			break
		}
		q.commits++
		row := make([]byte, 0, 512)
		row = append(row, `{"id":"`...)
		row = append(row, hex.EncodeToString(cur[:])...)
		row = append(row, `","size":`...)
		row = strconv.AppendInt(row, cr.size, 10)
		omitted := cr.size > lim.HistoryCommitData
		if omitted {
			row = append(row, `,"data":null`...)
		} else {
			row = append(row, `,"data":"`...)
			row = append(row, base64.StdEncoding.EncodeToString(cr.data)...)
			row = append(row, '"')
		}
		q.mem.objects -= cr.size
		state := ""
		if withChanges {
			lr, err := q.commitChanges(reader, cr.commit)
			if err != nil {
				switch {
				case q.rows > 0 && (errors.Is(err, errPageMemory) || errors.Is(err, errPeak)):
					endPage("memory")
				case q.rows > 0 && q.timedOut():
					endPage("deadline")
				default:
					return nil, q.logFailure(err)
				}
				break
			}
			state = lr.state
			row = append(row, `,"state":"`...)
			row = append(row, state...)
			row = append(row, `","changes":`...)
			if lr.changes == nil {
				row = append(row, "null"...)
			} else {
				row = append(row, lr.changes...)
			}
		}
		row = append(row, '}')
		var parent *history.SHA
		if len(cr.commit.Parents) == 0 {
			end = "root"
		} else {
			held, err := q.parentHeld(reader, cr.commit.Parents[0])
			switch {
			case err != nil && q.rows > 0 && q.timedOut():
				endPage("deadline")
			case err != nil:
				return nil, q.logFailure(err)
			case held:
				parent = &cr.commit.Parents[0]
			default:
				end = "missing"
			}
			if next != nil {
				break
			}
		}
		switch {
		case q.rows > 0 && int64(len(buf)+len(row)+trailer) > lim.HistoryPage:
			endPage("bytes")
		case q.rows > 0 && q.ctx.Err() != nil:
			endPage("deadline")
		}
		if next != nil {
			break
		}
		if q.rows > 0 {
			buf = append(buf, ',')
		}
		buf = append(buf, row...)
		q.rows++
		switch {
		case omitted:
			states["omitted"]++
		case state != "":
			states[state]++
		default:
			states["ok"]++
		}
		if parent == nil {
			break
		}
		cur = *parent
		if q.rows >= limit {
			endPage("limit")
			break
		}
	}
	if next != nil {
		end = ""
	}
	if q.pageEnd == "" {
		q.pageEnd = "end"
	}
	for st, n := range states {
		q.s.hmetrics.commits.WithLabelValues(st).Add(float64(n))
	}
	buf = append(buf, `],"next":`...)
	if next == nil {
		buf = append(buf, "null"...)
	} else {
		buf = append(buf, '"')
		buf = append(buf, hex.EncodeToString(next[:])...)
		buf = append(buf, '"')
	}
	buf = append(buf, `,"end":`...)
	if end == "" {
		buf = append(buf, "null"...)
	} else {
		buf = append(buf, '"')
		buf = append(buf, end...)
		buf = append(buf, '"')
	}
	return append(buf, "}\n"...), nil
}

func (q *histReq) logFailure(err error) error {
	if errors.Is(err, errPageMemory) {
		return q.s.errBusyPage()
	}
	return histErr(err)
}

func (s *Server) errBusyPage() error { return store.ErrBusy }

type commitChanges struct {
	state   string
	changes []byte
}

func (q *histReq) commitChanges(reader *store.Reader, c history.Commit) (commitChanges, error) {
	lim := q.s.limits
	var oldTree *history.SHA
	if len(c.Parents) > 0 {
		pc, err := q.parentOf(reader, c.Parents[0])
		switch {
		case errors.Is(err, history.ErrMissing):
			return commitChanges{state: "incomplete"}, nil
		case err != nil:
			return commitChanges{}, err
		}
		q.mem.objects -= pc.size
		oldTree = &pc.commit.Tree
	}
	src := &histSource{q: q, reader: reader, maxBytes: lim.HistoryCommitTrees, maxEntries: lim.HistoryCommitEntries}
	buf := []byte{'['}
	n := 0
	paged := false
	emit := func(ch history.Change) history.Verdict {
		if len(ch.Path) > lim.HistoryPath {
			paged = true
			return history.Refuse
		}
		start := len(buf)
		if n > 0 {
			buf = append(buf, ',')
		}
		buf = appendChange(buf, ch)
		if int64(len(buf)+1) > lim.HistoryCommitChanges {
			buf = buf[:start]
			paged = true
			return history.Refuse
		}
		n++
		return history.Take
	}
	complete, err := history.Diff(q.ctx, src, oldTree, &c.Tree, nil, lim.HistoryPath, emit)
	q.mem.objects -= src.bytes
	switch {
	case errors.Is(err, history.ErrMissing):
		return commitChanges{state: "incomplete"}, nil
	case errors.Is(err, errPageBound):
		return commitChanges{state: "paged"}, nil
	case err != nil:
		return commitChanges{}, err
	case !complete || paged:
		return commitChanges{state: "paged"}, nil
	}
	return commitChanges{state: "ok", changes: append(buf, ']')}, nil
}

type histGraph struct {
	q      *histReq
	reader *store.Reader
}

func (g histGraph) Node(ctx context.Context, id history.SHA) (history.Node, error) {
	if _, parents, when, ok, err := g.reader.GraphCommit(ctx, id); err != nil {
		return history.Node{}, err
	} else if ok {
		if err := g.q.mem.retain(nodeBytes + 20*int64(len(parents))); err != nil {
			return history.Node{}, err
		}
		return history.Node{Parents: parents, Time: when}, nil
	}
	typ, data, err := g.reader.GetCharged(ctx, id, g.q.mem.check)
	if err != nil {
		return history.Node{}, mapMissing(err)
	}
	if typ != gitpack.Commit {
		return history.Node{}, history.ErrInvalid
	}
	c, err := history.ParseCommit(data)
	if err != nil {
		return history.Node{}, err
	}
	if err := g.q.mem.retain(nodeBytes + 20*int64(len(c.Parents))); err != nil {
		return history.Node{}, err
	}
	return history.Node{Parents: c.Parents, Time: c.Time}, nil
}

func (s *Server) postMergeBase(w http.ResponseWriter, r *http.Request, c call) error {
	q := s.newHistReq(r, "merge_base")
	return q.serve(func() error { return q.mergeBase(w, c) })
}

func (q *histReq) mergeBase(w http.ResponseWriter, c call) error {
	var req struct {
		Commits []string `json:"commits"`
	}
	if err := decodeBody(w, q.r, smallBodyMax, &req); err != nil {
		return err
	}
	if len(req.Commits) != 2 {
		return errBody
	}
	a, err := parseName(req.Commits[0])
	if err != nil {
		return err
	}
	b, err := parseName(req.Commits[1])
	if err != nil {
		return err
	}
	reader, err := q.reader(c.repo)
	if err != nil {
		return q.mapCtx(err)
	}
	var warmOnce sync.Once
	warmCtx, stopWarm := context.WithCancel(q.ctx)
	var warmed sync.WaitGroup
	defer func() {
		stopWarm()
		warmed.Wait()
	}()
	q.ctx = store.WithDeepHook(q.ctx, func() {
		warmOnce.Do(func() {
			warmed.Add(1)
			go func() {
				defer warmed.Done()
				reader.Warm(warmCtx, q.s.limits.HistoryRequestRanges, q.s.hpool.acquire)
			}()
		})
	})
	var body []byte
	err = q.run(func() error {
		for _, id := range []history.SHA{a, b} {
			c, err := q.named(reader, id, false)
			if err != nil {
				return err
			}
			q.mem.objects -= c.size
		}
		g := histGraph{q: q, reader: reader}
		bases, stats, err := history.MergeBase(q.ctx, g, a, b, history.Bounds{Steps: q.s.limits.HistorySteps, Commits: q.s.limits.HistoryCommits})
		q.steps, q.commits = stats.Steps, stats.Commits
		if err != nil {
			return histErr(err)
		}
		var buf bytes.Buffer
		buf.WriteString(`{"bases":[`)
		for i, id := range bases {
			if i > 0 {
				buf.WriteByte(',')
			}
			buf.WriteString(`"` + hex.EncodeToString(id[:]) + `"`)
		}
		buf.WriteString("]}\n")
		body = buf.Bytes()
		return nil
	})
	if err != nil {
		return err
	}
	q.pageEnd = "end"
	q.writeBody(w, body)
	return nil
}

func (q *histReq) reader(repo store.Repo) (*store.Reader, error) {
	r, err := q.s.objects.Reader(q.ctx, repo)
	if err != nil {
		return nil, err
	}
	return r.WithRangeSlots(q.s.limits.HistoryRequestRanges, q.s.hpool.acquire), nil
}
