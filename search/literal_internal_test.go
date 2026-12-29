package search

import (
	"bytes"
	"math/rand/v2"
	"reflect"
	"regexp"
	"regexp/syntax"
	"strings"
	"testing"
	"unicode"
	"unicode/utf8"
)

func TestALiteralMatchesAsItsRegexpDoes(t *testing.T) {
	t.Parallel()
	parts := []string{"k", "K", "K", "s", "S", "ſ", "ss", "t", "T", "type", "TyPe", "\xff", "\xe2\x84", "\n", " ", "é", "É", "x"}
	rng := rand.New(rand.NewPCG(1, 2))
	text := func(n int) []byte {
		var b strings.Builder
		for range n {
			b.WriteString(parts[rng.IntN(len(parts))])
		}
		return []byte(b.String())
	}
	for _, pat := range []string{"k", "s", "type", "Kss", "é", "x\nk", "K", "tt"} {
		for _, fold := range []bool{false, true} {
			q, err := Compile(Request{Pattern: pat, IgnoreCase: fold})
			if err != nil || q.lit == nil {
				t.Fatalf("%q: %v, literal %v", pat, err, q != nil && q.lit != nil)
			}
			slow := *q
			slow.lit = nil
			for range 300 {
				data := text(rng.IntN(60))
				got, gok := q.Match("p", "b", data)
				want, wok := slow.Match("p", "b", data)
				if gok != wok || !reflect.DeepEqual(got, want) {
					t.Fatalf("%q fold %v on %q: %v %+v, want %v %+v", pat, fold, data, gok, got, wok, want)
				}
			}
		}
	}
}

func TestARequestThatRunsTheRegexpEngineSaysSo(t *testing.T) {
	t.Parallel()
	for r := rune(1); r <= unicode.MaxRune; r++ {
		if !utf8.ValidRune(r) || r > 0x20000 && unicode.SimpleFold(r) == r {
			continue
		}
		req := Request{Pattern: string(r), IgnoreCase: true}
		parsed, err := syntax.Parse("(?mi)"+regexp.QuoteMeta(req.Pattern), syntax.Perl)
		if err != nil {
			t.Fatal(err)
		}
		if engine := literalOf(parsed) == nil; engine != req.Regexp() {
			t.Fatalf("%U: runs the engine %v, says %v", r, engine, req.Regexp())
		}
	}
}

func TestALiteralScanIsLinearInItsData(t *testing.T) {
	t.Parallel()
	q, err := Compile(Request{Pattern: strings.Repeat("a", MaxPatternBytes-1) + "b", IgnoreCase: true})
	if err != nil {
		t.Fatal(err)
	}
	data := bytes.Repeat([]byte("a"), MaxFileBytes)
	steps := 0
	if _, _, ok := q.lit.scan(data, 0, &steps); ok || steps > 2*len(data) {
		t.Errorf("a scan of %d bytes: match %v, %d steps", len(data), ok, steps)
	}
}
