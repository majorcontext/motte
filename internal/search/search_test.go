package search

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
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
	pats := []string{`a`, `b*`, `^a`, `a$`, `\ba`, `\Ba`, `\Aa`, `^`, `$`, `x*`, `a\nb`, `\s+`, `[^a]`, `.`, `(?s:.)b`, `é|\x{FFFD}`, `\b`, `a|ab`, `(?i)A`}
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
		var got [][]int
		q.each(data, func(s, e int) int { got = append(got, []int{s, e}); return 0 })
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
