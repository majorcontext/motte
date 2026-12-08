package searchtest

import (
	"bytes"
	"context"
	"crypto/sha1"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"path"
	"reflect"
	"regexp"
	"slices"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/coder/quartz"

	"github.com/majorcontext/motte/internal/clock"
	"github.com/majorcontext/motte/search"
)

type NewIndex func(t *testing.T, tree search.Tree, blobs search.Blobs) search.Index

type Updater interface {
	Update(ctx context.Context, tree string) error
}

const link = "LINK:"

func tid(label string) string { return fmt.Sprintf("%x", sha1.Sum([]byte(label))) }

var t1, t2, t3 = tid("t1"), tid("t2"), tid("t3")

type memSource struct {
	trees   map[string][]search.Entry
	blobs   map[string][]byte
	onBlob  func()
	calls   atomic.Int32
	failAt  int32
	sent    atomic.Int32
	shuffle bool
	extra   bool
	ids     map[string]string
}

type sliceStream struct {
	rest []search.Candidate
	step int
}

func (s *sliceStream) Next(context.Context) ([]search.Candidate, error) {
	n := min(s.step, len(s.rest))
	w := s.rest[:n]
	s.rest = s.rest[n:]
	return w, nil
}

func (s *sliceStream) Close() {}

func (m *memSource) linked(e search.Entry) bool {
	return strings.HasPrefix(string(m.blobs[e.Blob]), link)
}

func (m *memSource) Files(_ context.Context, tree string) (search.Stream, error) {
	var cs []search.Candidate
	for _, e := range m.trees[tree] {
		cs = append(cs, search.Candidate{Entry: e, Unsearched: m.linked(e)})
	}
	if m.shuffle {
		rand.New(rand.NewPCG(9, 9)).Shuffle(len(cs), func(i, j int) { cs[i], cs[j] = cs[j], cs[i] })
	}
	return &sliceStream{rest: cs, step: 37}, nil
}

func (m *memSource) Blobs(_ context.Context, ids []string, fn func(int, []byte) error) error {
	if n := m.calls.Add(1); m.failAt > 0 && n >= m.failAt {
		return errors.New("read after the answer was complete")
	}
	for i, id := range ids {
		m.sent.Add(1)
		if m.onBlob != nil {
			m.onBlob()
		}
		if err := fn(i, m.blobs[id]); err != nil {
			return err
		}
	}
	if m.extra {
		return fn(len(ids), nil)
	}
	return nil
}

func stream(t *testing.T, idx search.Index, tree string, req search.Request) (*search.Query, search.Stream) {
	q, err := search.Compile(req)
	if err != nil {
		t.Fatalf("compile %+v: %v", req, err)
	}
	s, err := idx.Candidates(context.Background(), tree, q)
	if err != nil {
		t.Fatal(err)
	}
	return q, s
}

func run(t *testing.T, idx search.Index, src *memSource, tree string, req search.Request, c clock.Clock, deadline time.Time) search.Result {
	q, s := stream(t, idx, tree, req)
	res, err := search.Verify(context.Background(), src, c, s, q, deadline)
	if err != nil {
		t.Fatalf("request %+v: %v", req, err)
	}
	return res
}

func (m *memSource) add(tree string, files map[string]string) {
	var es []search.Entry
	for p, body := range files {
		id, ok := m.ids[body]
		if !ok {
			id = fmt.Sprintf("%x", sha1.Sum([]byte(body)))
			if m.ids == nil {
				m.ids = map[string]string{}
			}
			m.ids[body] = id
			m.blobs[id] = []byte(body)
		}
		es = append(es, search.Entry{Path: p, Blob: id, Size: int64(len(body))})
	}
	sort.Slice(es, func(i, j int) bool { return es[i].Path < es[j].Path })
	m.trees[tree] = es
}

var words = []string{"alpha", "beta", "gamma", "delta_init", "Epsilon", "zeta", "eta", "theta", "iota", "kappa", "lambda", "mu", "Straße", "STRASSE", "ſtrasse", "naïve", "日本語", "x"}

func corpus() map[string]string {
	r := rand.New(rand.NewPCG(1, 2))
	files := map[string]string{
		"a/empty":       "",
		"a/one":         "a",
		"a/two":         "ab",
		"a/nul.bin":     "alpha\x00beta\n",
		"a/crlf.txt":    "alpha beta\r\ngamma\r\n\r\nbeta alpha\r\n",
		"a/nofinal.txt": "beta\nalpha",
		"a/many.txt":    strings.Repeat("alpha beta\n", 150),
		"a/long.txt":    strings.Repeat("z", 10) + "alpha" + strings.Repeat("z", 700) + "alpha" + strings.Repeat("é", 600) + "alpha\n",
		"a/edge.txt":    strings.Repeat("é", 70) + "alpha" + strings.Repeat("日", 200) + "\n",
		"a/cross.txt":   "zeta alpha\nbeta zeta\n",
		"a/blank.txt":   "alpha\n\n  \n\tbeta\n",
		"a/jump.txt":    "q" + strings.Repeat("y", 600) + "qw\nbeta\n",
		"a/malformed":   strings.Repeat("\x80", 1000) + "\n\xffalpha \xe2\x82 alpha\n",
		"a/quotes.txt":  strings.Repeat(`"alpha" <\x01> & \\ \u2028`+"\x01\xff\xfe alpha\n", 40),
	}
	for i := range 300 {
		var b strings.Builder
		for l := range 1 + r.IntN(30) {
			for range 1 + r.IntN(8) {
				b.WriteString(words[r.IntN(len(words))])
				b.WriteByte(" _(),\t"[r.IntN(6)])
			}
			if l%7 == 3 {
				fmt.Fprintf(&b, "delta_init(%d)", r.IntN(1000))
			}
			b.WriteByte('\n')
		}
		files[fmt.Sprintf("%s/f%03d.txt", []string{"src", "src/sub", "docs", "z"}[i%4], i)] = b.String()
	}
	return files
}

func Run(t *testing.T, newIndex NewIndex) {
	src := &memSource{trees: map[string][]search.Entry{}, blobs: map[string][]byte{}}
	files := corpus()
	src.add(t1, files)
	src.add(t3, map[string]string{
		"big.txt":   strings.Repeat("alpha\n", search.MaxFileBytes/6+1),
		"limit.txt": strings.Repeat("y", search.MaxFileBytes-6) + "alpha\n",
		"small.txt": "alpha\n",
		"dense.txt": strings.Repeat("ab", 100000) + "\nb\n",
	})
	type tcase struct {
		tree string
		req  search.Request
	}
	cases := []tcase{{t3, search.Request{Pattern: "alpha"}}, {t3, search.Request{Pattern: `alpha$`, Regex: true}}, {t3, search.Request{Pattern: "b"}}}
	reqs := []search.Request{
		{Pattern: "alpha"},
		{Pattern: "alpha", Limit: 1},
		{Pattern: "alpha", Limit: 3, Path: `^a/`},
		{Pattern: "kappa", Path: `^src/`, Exclude: []string{"src/f000.txt", "src/f004.txt"}},
		{Pattern: "no_such_word"},
		{Pattern: "strasse", IgnoreCase: true},
		{Pattern: "STRASSE"},
		{Pattern: "日本語"},
		{Pattern: `delta_init\(\d+\)`, Regex: true},
		{Pattern: `(zeta|theta) (alpha|beta)`, Regex: true, Limit: 1000},
		{Pattern: `alpha\nbeta`, Regex: true},
		{Pattern: `zeta\s+beta`, Regex: true},
		{Pattern: `x*`, Regex: true, Limit: 20},
		{Pattern: `y*`, Regex: true, Path: `^a/`, Limit: 1000},
		{Pattern: `^`, Regex: true, Path: `^a/`},
		{Pattern: `$`, Regex: true, Path: `^a/`},
		{Pattern: `^\s*$`, Regex: true, Path: `^a/`},
		{Pattern: `a`, Path: `^a/(one|two|empty)$`},
		{Pattern: "ab"},
		{Pattern: "beta", Path: `^a/many`},
		{Pattern: `\r$`, Regex: true},
		{Pattern: "\uFFFD", Path: `^a/`},
		{Pattern: `"alpha"`},
		{Pattern: `q|w\nbeta|beta`, Regex: true, Path: `^a/jump`},
		{Pattern: "alpha", After: "a/many"},
		{Pattern: "beta", After: "src/f003.txt", Limit: 5},
	}
	full := oracle(src, t1, search.Request{Pattern: "alpha"})
	cum := 0
	for _, f := range full.Files[:3] {
		cum += oracleBytes(f)
		reqs = append(reqs, search.Request{Pattern: "alpha", MaxBytes: cum}, search.Request{Pattern: "alpha", MaxBytes: cum - 1})
	}
	r := rand.New(rand.NewPCG(3, 4))
	entries := src.trees[t1]
	for range 60 {
		body := string(src.blobs[entries[r.IntN(len(entries))].Blob])
		if len(body) < 2 || len(body) > 1<<16 {
			continue
		}
		at := r.IntN(len(body) - 1)
		end := at + 1 + r.IntN(min(10, len(body)-at))
		for at > 0 && !utf8.RuneStart(body[at]) {
			at--
		}
		for end < len(body) && !utf8.RuneStart(body[end]) {
			end++
		}
		reqs = append(reqs, search.Request{Pattern: body[at:end], IgnoreCase: r.IntN(3) == 0, Limit: 1 + r.IntN(40)})
	}
	for _, req := range reqs {
		cases = append(cases, tcase{t1, req})
	}
	shared := newIndex(t, src, src)
	for i, tc := range cases {
		req := tc.req
		t.Run(fmt.Sprintf("%02d", i), func(t *testing.T) {
			t.Parallel()
			got := run(t, shared, src, tc.tree, req, nil, time.Time{})
			want := oracle(src, tc.tree, req)
			for _, f := range got.Files {
				for _, l := range f.Lines {
					var back string
					b, _ := json.Marshal(l.Text)
					if json.Unmarshal(b, &back); back != l.Text {
						t.Errorf("%s line %d: text does not survive JSON", f.Path, l.Number)
					}
				}
			}
			if !equal(got, want) {
				t.Errorf("request %+v:\n got  %s\n want %s", req, show(got), show(want))
			}
		})
	}
	t.Run("deadline", func(t *testing.T) {
		t.Parallel()
		big := map[string]string{}
		for i := range 600 {
			big[fmt.Sprintf("d/%04d", i)] = fmt.Sprintf("line %d alpha\n", i)
		}
		req := search.Request{Pattern: "alpha", Limit: search.MaxLimit}
		for _, k := range []int{0, 1, 2, 300} {
			ds := &memSource{trees: map[string][]search.Entry{}, blobs: map[string][]byte{}}
			ds.add(t2, big)
			all := oracle(ds, t2, req)
			q, st := stream(t, newIndex(t, ds, ds), t2, req)
			mock := quartz.NewMock(t)
			ds.onBlob = func() { mock.Advance(time.Second) }
			got, err := search.Verify(context.Background(), ds, mock, st, q, mock.Now().Add(time.Duration(k)*time.Second))
			if err != nil {
				t.Fatal(err)
			}
			want := max(k-1, 0)
			if got.Complete || got.Reason != search.ReasonDeadline || len(got.Files) != want || (want > 0 && !reflect.DeepEqual(got.Files, all.Files[:want])) {
				t.Errorf("deadline at %d s: %d files, complete %v, reason %q; want the first %d files and reason deadline", k, len(got.Files), got.Complete, got.Reason, want)
			}
		}
	})
	t.Run("continue", func(t *testing.T) {
		t.Parallel()
		ds := &memSource{trees: src.trees, blobs: src.blobs}
		idx, mock := newIndex(t, ds, ds), quartz.NewMock(t)
		ds.onBlob = func() { mock.Advance(time.Second) }
		ex, m, big := []string{"a/one", "src/f001.txt"}, search.MaxLimit, 0
		for _, f := range oracle(src, t1, search.Request{Pattern: "a", Limit: m}).Files {
			big = max(big, oracleBytes(f))
		}
		for _, c := range []struct {
			req   search.Request
			secs  int
			stuck bool
		}{
			{search.Request{Limit: 7, Exclude: ex}, 0, false}, {search.Request{Limit: m, MaxBytes: big + 1, Path: `^(a|src)/`}, 0, false},
			{search.Request{Limit: m}, 2, false}, {search.Request{Limit: m, MaxBytes: 1}, 0, true}, {search.Request{Limit: m}, -1, true},
		} {
			req, got := c.req, search.Result{}
			req.Pattern = "a"
			all := oracle(src, t1, search.Request{Pattern: "a", Limit: m, Path: req.Path, Exclude: req.Exclude})
			for range len(src.trees[t1]) + 1 {
				q, st := stream(t, idx, t1, req)
				deadline := mock.Now().Add(time.Duration(c.secs) * time.Second)
				if c.secs == 0 {
					deadline = time.Time{}
				}
				res, err := search.Verify(context.Background(), ds, mock, st, q, deadline)
				stuck := res.Last == req.After && !res.Complete
				if err != nil || res.Last < req.After || stuck != c.stuck || res.Reason == search.ReasonLimit && res.Files[len(res.Files)-1].Path != res.Last {
					t.Fatalf("%+v at %d s: %s %v", req, c.secs, show(res), err)
				}
				got.Files, got.Skipped, got.Complete, req.After = append(got.Files, res.Files...), got.Skipped+res.Skipped, res.Complete, res.Last
				if res.Complete || stuck {
					break
				}
			}
			if !c.stuck && !equal(got, all) {
				t.Errorf("continuation of %+v at %d s:\n got  %s\n want %s", c.req, c.secs, show(got), show(all))
			}
		}
	})
	t.Run("stop", func(t *testing.T) {
		t.Parallel()
		ds := &memSource{trees: src.trees, blobs: src.blobs}
		req := search.Request{Pattern: "alpha", Limit: 1}
		q, st := stream(t, newIndex(t, ds, ds), t1, req)
		ds.calls.Store(0)
		ds.sent.Store(0)
		ds.failAt = 2
		got, err := search.Verify(context.Background(), ds, nil, st, q, time.Time{})
		if want := oracle(src, t1, req); err != nil || !equal(got, want) || ds.sent.Load() != 1 {
			t.Errorf("limit 1 read %d blobs, want 1:\n got  %s\n want %s", ds.sent.Load(), show(got), show(want))
		}
	})
	t.Run("refuse", func(t *testing.T) {
		t.Parallel()
		for _, ds := range []*memSource{{trees: src.trees, blobs: src.blobs, shuffle: true}, {trees: src.trees, blobs: src.blobs, extra: true}} {
			q, _ := search.Compile(search.Request{Pattern: "no_such_word"})
			s, err := newIndex(t, ds, ds).Candidates(context.Background(), t1, q)
			if err == nil {
				_, err = search.Verify(context.Background(), ds, nil, s, q, time.Time{})
			}
			if err == nil {
				t.Errorf("Verify accepted a source out of order (shuffle %v, extra callback %v)", ds.shuffle, ds.extra)
			}
		}
	})
	t.Run("updates", func(t *testing.T) {
		t.Parallel()
		small := map[string]string{}
		for p, body := range files {
			if n, ok := strings.CutSuffix(path.Base(p), ".txt"); !ok || !strings.HasPrefix(n, "f") || n[len(n)-1]%3 == 0 {
				small[p] = body
			}
		}
		updates(t, newIndex, small)
	})
	t.Run("merge", func(t *testing.T) {
		t.Parallel()
		ds := &memSource{trees: map[string][]search.Entry{}, blobs: src.blobs}
		for i, e := range src.trees[t1] {
			k := tid(fmt.Sprintf("part%d", i%2))
			ds.trees[k] = append(ds.trees[k], e)
		}
		req := search.Request{Pattern: "beta", Limit: search.MaxLimit}
		q, _ := search.Compile(req)
		idx := newIndex(t, ds, ds)
		a, _ := idx.Candidates(context.Background(), tid("part0"), q)
		b, _ := idx.Candidates(context.Background(), tid("part1"), q)
		got, err := search.Verify(context.Background(), ds, nil, search.Merge(a, b), q, time.Time{})
		if want := oracle(src, t1, req); err != nil || !equal(got, want) {
			t.Errorf("merge of two halves: %v\n got  %s\n want %s", err, show(got), show(want))
		}
	})
}

func updates(t *testing.T, newIndex NewIndex, base map[string]string) {
	ds := &memSource{trees: map[string][]search.Entry{}, blobs: map[string][]byte{}}
	cur := maps.Clone(base)
	tree := tid("u0")
	ds.add(tree, cur)
	idx := newIndex(t, ds, ds)
	u, updatable := idx.(Updater)
	reqs := []search.Request{{Pattern: "alpha", Limit: search.MaxLimit}, {Pattern: `kappa\w*`, Regex: true, Limit: search.MaxLimit}}
	check := func(step int) {
		for _, req := range reqs {
			if got, want := run(t, idx, ds, tree, req, nil, time.Time{}), oracle(ds, tree, req); !equal(got, want) {
				t.Fatalf("step %d, request %+v:\n got  %s\n want %s", step, req, show(got), show(want))
			}
		}
	}
	check(0)
	r := rand.New(rand.NewPCG(21, 22))
	var deleted []string
	for step := 1; step <= 18; step++ {
		next := maps.Clone(cur)
		pick := func() string {
			keys := slices.Sorted(maps.Keys(next))
			return keys[r.IntN(len(keys))]
		}
		for range 3 {
			k := pick()
			next[k] += "alpha zeta\n"
		}
		for range 2 {
			k := pick()
			delete(next, k)
			deleted = append(deleted, k)
		}
		for i := range 2 {
			next[fmt.Sprintf("new/%02d/%d", step, i)] = "kappa_new alpha\n"
		}
		k := pick()
		next["moved/"+k], next[k] = next[k], ""
		delete(next, k)
		var links []string
		for p, v := range next {
			if strings.HasPrefix(v, link) {
				links = append(links, p)
			}
		}
		slices.Sort(links)
		switch {
		case step%3 == 0:
			p := pick()
			next[p] = link + "alpha " + strings.TrimPrefix(next[p], link)
		case step%3 == 1 && len(links) > 0:
			next[links[0]] = strings.TrimPrefix(next[links[0]], link)
		}
		switch {
		case step%7 == 0:
			next[pick()] = "alpha\x00binary"
		case step%11 == 0:
			next[pick()] = strings.Repeat("alpha\n", search.MaxFileBytes/6+1)
		case step%5 == 0:
			next[deleted[0]] = "alpha readded\n"
			deleted = deleted[1:]
		}
		tree = tid(fmt.Sprintf("u%d", step))
		ds.add(tree, next)
		if updatable {
			if err := u.Update(context.Background(), tree); err != nil {
				t.Fatalf("step %d: %v", step, err)
			}
		}
		check(step)
		cur = next
	}
}

func equal(a, b search.Result) bool {
	a.Verified, b.Verified, a.Last, b.Last = 0, 0, "", ""
	if len(a.Files) == 0 && len(b.Files) == 0 {
		a.Files, b.Files = nil, nil
	}
	return reflect.DeepEqual(a, b)
}

func show(r search.Result) string {
	return fmt.Sprintf("%.1500v", fmt.Sprintf("%+v", r))
}

func oracle(src *memSource, tree string, req search.Request) search.Result {
	pat := req.Pattern
	if !req.Regex {
		pat = regexp.QuoteMeta(pat)
	}
	if req.IgnoreCase {
		pat = "(?i)" + pat
	}
	re := regexp.MustCompile("(?m)" + pat)
	var path *regexp.Regexp
	if req.Path != "" {
		path = regexp.MustCompile(req.Path)
	}
	limit, maxBytes := req.Limit, req.MaxBytes
	if limit == 0 {
		limit = search.DefaultLimit
	}
	if maxBytes == 0 {
		maxBytes = search.MaxAnswerBytes
	}
	excluded := map[string]bool{}
	for _, p := range req.Exclude {
		excluded[p] = true
	}
	res := search.Result{Complete: true}
	used := 0
	for _, e := range src.trees[tree] {
		if e.Path <= req.After || excluded[e.Path] || (path != nil && !path.MatchString(e.Path)) {
			continue
		}
		if res.Reason != search.ReasonNone {
			break
		}
		data := src.blobs[e.Blob]
		if len(data) > search.MaxFileBytes || bytes.Contains(data, []byte{0}) || src.linked(e) {
			res.Skipped++
			continue
		}
		f, ok := oracleFile(re, e, data)
		if !ok {
			continue
		}
		size := oracleBytes(f)
		if used+size > maxBytes {
			res.Complete, res.Reason = false, search.ReasonBytes
			break
		}
		used += size
		res.Files = append(res.Files, f)
		if len(res.Files) == limit {
			res.Complete, res.Reason = false, search.ReasonLimit
		}
	}
	return res
}

func oracleFile(re *regexp.Regexp, e search.Entry, data []byte) (search.File, bool) {
	starts := []int{0}
	for i, c := range data {
		if c == '\n' && i+1 < len(data) {
			starts = append(starts, i+1)
		}
	}
	lineOf := func(off int) int { return sort.Search(len(starts), func(k int) bool { return starts[k] > off }) - 1 }
	byLine := map[int][][]int{}
	var order []int
	for _, m := range re.FindAllIndex(data, -1) {
		if m[0] == len(data) && len(data) > 0 && data[len(data)-1] == '\n' {
			continue
		}
		k := lineOf(m[0])
		if _, ok := byLine[k]; !ok {
			order = append(order, k)
		}
		byLine[k] = append(byLine[k], m)
	}
	f := search.File{Path: e.Path, Blob: e.Blob}
	for n, k := range order {
		if n == search.MaxFileLines {
			f.LinesCut = true
			break
		}
		ls := starts[k]
		le := len(data)
		if k+1 < len(starts) {
			le = starts[k+1] - 1
		} else if len(data) > 0 && data[len(data)-1] == '\n' {
			le = len(data) - 1
		}
		var bounds []int
		for off := range string(data[ls:le]) {
			bounds = append(bounds, ls+off)
		}
		bounds = append(bounds, le)
		ms := byLine[k]
		ws := ls
		for _, b := range bounds {
			if b >= ms[0][0]-128 || b == ms[0][0] {
				ws = b
				break
			}
		}
		we := ws
		for _, b := range bounds {
			if b > ws && b <= ws+search.LineWindow {
				we = b
			}
		}
		shown := func(a, b int) int { return len(string([]rune(string(data[a:b])))) }
		l := search.Line{Number: k + 1, Text: string([]rune(string(data[ws:we]))), Cut: ws != ls || we != le}
		for _, m := range ms {
			if m[0] < we || (m[0] == we && we == le) {
				l.Ranges = append(l.Ranges, [2]int{shown(ws, m[0]), shown(ws, min(m[1], we))})
			}
		}
		f.Lines = append(f.Lines, l)
	}
	return f, len(f.Lines) > 0
}

type oLine struct {
	Number int      `json:"number"`
	Text   string   `json:"text"`
	Cut    bool     `json:"cut"`
	Ranges [][2]int `json:"ranges"`
}

func oracleBytes(f search.File) int {
	lines := []oLine{}
	for _, l := range f.Lines {
		lines = append(lines, oLine{l.Number, l.Text, l.Cut, l.Ranges})
	}
	b, _ := json.Marshal(map[string]any{"path": f.Path, "blob": f.Blob, "lines_cut": f.LinesCut, "lines": lines})
	return len(b) + 1
}
