package search

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestCompileRefusesAnInvalidRequest(t *testing.T) {
	t.Parallel()
	for _, r := range []Request{
		{},
		{Pattern: strings.Repeat("a", MaxPatternBytes+1)},
		{Pattern: "(", Regex: true},
		{Pattern: "a", Path: "("},
		{Pattern: "a", Limit: MaxLimit + 1},
		{Pattern: "a", Limit: -1},
		{Pattern: "a", MaxBytes: MaxAnswerBytes + 1},
		{Pattern: "a", Exclude: make([]string, MaxExclude+1)},
		{Pattern: "a", Path: strings.Repeat("a", MaxPatternBytes+1)},
		{Pattern: strings.Repeat(".{1000}", 21), Regex: true},
		{Pattern: "a", Path: strings.Repeat(".{1000}", 21)},
	} {
		if _, err := Compile(r); !errors.Is(err, ErrInvalid) {
			t.Errorf("Compile(pattern %.20q, limit %d) = %v, want ErrInvalid", r.Pattern, r.Limit, err)
		}
	}
}

func TestPlanAcceptsEveryFileThatMatches(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewPCG(5, 6))
	alphabet := []string{"\xff", "\uFFFD", "a", "b", "ab", "Ab", "é", "É", "ß", "ſ", "s", "S", "\n", " ", "_", "日"}
	gen := func(n int) string {
		var b strings.Builder
		for range n {
			b.WriteString(alphabet[r.IntN(len(alphabet))])
		}
		return b.String()
	}
	ops := []string{"", "+", "*", "?", "|ab", "\\w", "[a-b]", "(?:s|S)"}
	for range 3000 {
		text := []byte(gen(1 + r.IntN(40)))
		pat := gen(1+r.IntN(4)) + ops[r.IntN(len(ops))] + gen(r.IntN(4))
		q, err := Compile(Request{Pattern: pat, Regex: r.IntN(2) == 0, IgnoreCase: r.IntN(2) == 0})
		if err != nil {
			continue
		}
		tris := Trigrams(text)
		has := func(t uint32) bool { _, ok := slices.BinarySearch(tris, t); return ok }
		if q.re.Match(text) && !q.plan.Match(has) {
			t.Fatalf("plan of %q refuses %q, which matches", q.re, text)
		}
	}
}

func TestEachFindsWhatFindAllFinds(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewPCG(7, 8))
	atoms := []string{"a", "b", "\n", " ", "é", "\xff", "\xe2\x82", "_", "x"}
	pats := []string{`a`, `b*`, `^a`, `a$`, `\ba`, `\Ba`, `\Aa`, `^`, `$`, `x*`, `a\nb`, `\s+`, `[^a]`, `.`, `(?s:.)b`, `é|\x{FFFD}`, `\b`, `a|ab`, `(?i)A`, `ab*`, `\Aa\s`, `é[^b]`, `a\b`}
	for range 4000 {
		var b strings.Builder
		for range r.IntN(30) {
			b.WriteString(atoms[r.IntN(len(atoms))])
		}
		data := []byte(b.String())
		q, err := Compile(Request{Pattern: pats[r.IntN(len(pats))], Regex: true})
		if err != nil {
			t.Fatal(err)
		}
		if r.IntN(2) == 0 {
			q.size = 2 * maxFindSteps
		}
		var got [][]int
		q.each(data, &stopper{}, func(s, e int) int { got = append(got, []int{s, e}); return 0 })
		if want := q.re.FindAllIndex(data, -1); !slices.EqualFunc(got, want, slices.Equal) {
			t.Fatalf("%q on %q: each %v, FindAllIndex %v", q.re, data, got, want)
		}
	}
}

type fixedStream [][]Candidate

func (s *fixedStream) Next(context.Context) ([]Candidate, error) {
	if len(*s) == 0 {
		return nil, nil
	}
	w := (*s)[0]
	*s = (*s)[1:]
	return w, nil
}

func (s *fixedStream) Close() {}

func TestMergeRefusesAWindowOverItsBounds(t *testing.T) {
	t.Parallel()
	long := Candidate{Entry: Entry{Path: strings.Repeat("p", WindowBytes)}}
	many := make([]Candidate, WindowFiles+1)
	for i := range many {
		many[i].Path = fmt.Sprintf("m%05d", i)
	}
	for _, w := range [][]Candidate{{long}, many} {
		if _, err := Merge(&fixedStream{w}).Next(context.Background()); err == nil {
			t.Errorf("Merge accepted a window of %d files", len(w))
		}
	}
}

func TestMergeDropsItsBuffersAtClose(t *testing.T) {
	t.Parallel()
	a := fixedStream{{{Entry: Entry{Path: "a"}}, {Entry: Entry{Path: "c"}}}}
	b := fixedStream{{{Entry: Entry{Path: "b"}}}}
	m := Merge(&a, &b).(*merged)
	if w, err := m.Next(context.Background()); err != nil || len(w) != 3 {
		t.Fatalf("merge: %v %v", w, err)
	}
	m.Close()
	if m.out != nil || m.bufs != nil || m.in != nil {
		t.Error("Close kept the buffers of the join")
	}
}

type stalling struct{ after int }

func (s stalling) Blobs(ctx context.Context, ids []string, fn func(int, []byte) error) error {
	for i := range ids {
		if i == s.after {
			return context.DeadlineExceeded
		}
		if err := fn(i, []byte("a\n")); err != nil {
			return err
		}
	}
	return nil
}

func TestADeadlineInsideABlobReadEndsAPrefix(t *testing.T) {
	t.Parallel()
	var w []Candidate
	for i := range 5 {
		w = append(w, Candidate{Entry: Entry{Path: fmt.Sprintf("f%d", i), Blob: fmt.Sprint(i), Size: 2}})
	}
	q, _ := Compile(Request{Pattern: "a"})
	res, err := Verify(context.Background(), stalling{after: 2}, nil, &fixedStream{w}, q, time.Time{})
	if err != nil || len(res.Files) != 2 || res.Verified != 2 || res.Complete || res.Reason != ReasonDeadline {
		t.Errorf("%+v %v", res, err)
	}
}

// countdown is a context that ends with err at the call of Err after left ones.
type countdown struct {
	context.Context
	left int
	err  error
}

func (c *countdown) Err() error {
	if c.left--; c.left < 0 {
		return c.err
	}
	return nil
}

type oneBlob []byte

func (b oneBlob) Blobs(_ context.Context, _ []string, fn func(int, []byte) error) error {
	return fn(0, b)
}

func TestASearchStopsInsideAFile(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		req  Request
		data string
	}{
		"between matches": {Request{Pattern: `e(?:.*x)?`, Regex: true}, strings.Repeat("e", 1000)},
		"in one match":    {Request{Pattern: `.{1000}x`, Regex: true}, strings.Repeat("e", 20000)},
	} {
		q, err := Compile(tc.req)
		if err != nil {
			t.Fatal(err)
		}
		w := []Candidate{{Entry: Entry{Path: "a", Blob: "1", Size: int64(len(tc.data))}}}
		for _, end := range []error{context.Canceled, context.DeadlineExceeded} {
			ctx := &countdown{context.Background(), 20, end}
			res, err := Verify(ctx, oneBlob(tc.data), nil, &fixedStream{w}, q, time.Time{})
			if errors.Is(end, context.Canceled) {
				if !errors.Is(err, end) {
					t.Errorf("%s: a cancelled search answers %+v %v", name, res, err)
				}
			} else if err != nil || res.Reason != ReasonDeadline || res.Verified != 0 || res.Last != "" {
				t.Errorf("%s: a search past its deadline answers %+v %v", name, res, err)
			}
		}
	}
}

func TestAnExpiredContextStopsVerificationOfLocalBlobs(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithDeadline(context.Background(), time.Unix(1, 0))
	defer cancel()
	q, _ := Compile(Request{Pattern: "a"})
	w := []Candidate{{Entry: Entry{Path: "a", Blob: "1", Size: 2}}}
	res, err := Verify(ctx, stalling{after: 9}, nil, &fixedStream{w}, q, time.Time{})
	if err != nil || res.Verified != 0 || res.Reason != ReasonDeadline {
		t.Errorf("%+v %v", res, err)
	}
}

func TestAnExpiredDeadlineEndsAnEmptyOrFilteredStream(t *testing.T) {
	t.Parallel()
	gone, cancel := context.WithDeadline(context.Background(), time.Unix(1, 0))
	defer cancel()
	w := []Candidate{{Entry: Entry{Path: "a", Blob: "1", Size: 2}}}
	all, _ := Compile(Request{Pattern: "a"})
	none, _ := Compile(Request{Pattern: "a", Path: "^z$"})
	for name, tc := range map[string]struct {
		ctx      context.Context
		deadline time.Time
		q        *Query
		s        Stream
	}{
		"empty, context":    {gone, time.Time{}, all, &fixedStream{}},
		"empty, clock":      {context.Background(), time.Unix(1, 0), all, &fixedStream{}},
		"filtered, context": {gone, time.Time{}, none, &fixedStream{w}},
		"filtered, clock":   {context.Background(), time.Unix(1, 0), none, &fixedStream{w}},
	} {
		res, err := Verify(tc.ctx, stalling{after: 9}, nil, tc.s, tc.q, tc.deadline)
		if err != nil || res.Verified != 0 || res.Complete || res.Reason != ReasonDeadline {
			t.Errorf("%s: %+v %v", name, res, err)
		}
	}
}

func TestCompileAllocatesLessThanItsCharge(t *testing.T) {
	for _, unit := range []string{`\pL|`, `\pL`, `(\pL)`, `\pL{1000}`, `.{1000}`, `(?s:.){1000}`, `[\pL\pN]{1000}`} {
		for _, n := range []int{len(unit), 64, MaxPatternBytes} {
			expr := strings.Repeat(unit, n/len(unit))
			r := Request{Pattern: expr, Regex: true, IgnoreCase: true, Path: expr}
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			_, err := Compile(r)
			runtime.ReadMemStats(&after)
			if used := int64(after.TotalAlloc - before.TotalAlloc); err == nil && used > CompileBytes(r) {
				t.Errorf("%q times %d: Compile allocated %d bytes, over its charge of %d", unit, n/len(unit), used, CompileBytes(r))
			}
		}
	}
}

func TestVerifyRefusesAPathThatCannotBeAnAfter(t *testing.T) {
	t.Parallel()
	q, _ := Compile(Request{Pattern: "a", Limit: 1})
	long := strings.Repeat("p", MaxPathBytes+1)
	w := []Candidate{{Entry: Entry{Path: long, Blob: "1", Size: 2}}}
	res, err := Verify(context.Background(), stalling{after: 9}, nil, &fixedStream{w}, q, time.Time{})
	if err == nil {
		t.Fatalf("a path of %d bytes gave %d files and last of %d bytes", len(long), len(res.Files), len(res.Last))
	}
	if _, err := Compile(Request{Pattern: "a", After: long[1:]}); err != nil {
		t.Fatalf("an After of %d bytes: %v", MaxPathBytes, err)
	}
}
