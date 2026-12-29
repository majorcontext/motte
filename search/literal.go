package search

import (
	"bytes"
	"regexp/syntax"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"
)

const maxLeadBytes = 8

type literal struct {
	fold  bool
	class []rune
	fail  []int
	lead  []byte
}

func foldClass(r rune) rune {
	c := r
	for f := unicode.SimpleFold(r); f != r; f = unicode.SimpleFold(f) {
		c = min(c, f)
	}
	return c
}

// Regexp reports whether a search of r runs the regexp engine, whose cost a caller may want to bound. Any other request
// searches one literal, in time linear in the data (see literalOf).
func (r Request) Regexp() bool {
	return r.Regex || r.Path != "" || strings.ContainsRune(r.Pattern, utf8.RuneError)
}

func literalOf(re *syntax.Regexp) *literal {
	if re.Op != syntax.OpLiteral || len(re.Rune) == 0 || slices.Contains(re.Rune, utf8.RuneError) {
		return nil
	}
	l := &literal{fold: re.Flags&syntax.FoldCase != 0}
	for _, r := range re.Rune {
		l.class = append(l.class, l.classOf(r))
	}
	l.fail = make([]int, len(l.class))
	for i, k := 1, 0; i < len(l.class); i++ {
		for k > 0 && l.class[i] != l.class[k] {
			k = l.fail[k-1]
		}
		if l.class[i] == l.class[k] {
			k++
		}
		l.fail[i] = k
	}
	first := []rune{re.Rune[0]}
	if l.fold {
		for f := unicode.SimpleFold(re.Rune[0]); f != re.Rune[0]; f = unicode.SimpleFold(f) {
			first = append(first, f)
		}
	}
	var buf [utf8.UTFMax]byte
	for _, r := range first {
		utf8.EncodeRune(buf[:], r)
		if !slices.Contains(l.lead, buf[0]) {
			l.lead = append(l.lead, buf[0])
		}
	}
	if len(l.lead) > maxLeadBytes {
		return nil
	}
	return l
}

func (l *literal) classOf(r rune) rune {
	if l.fold {
		return foldClass(r)
	}
	return r
}

func (l *literal) index(data []byte, pos int) (int, int, bool) {
	return l.scan(data, pos, nil)
}

func (l *literal) scan(data []byte, pos int, steps *int) (int, int, bool) {
	var next [maxLeadBytes]int
	for i := range l.lead {
		next[i] = -1
	}
	j := 0
	for i := pos; i < len(data); {
		if j == 0 {
			s := len(data)
			for k, b := range l.lead {
				if next[k] < i {
					n := bytes.IndexByte(data[i:], b)
					if n < 0 {
						n = len(data) - i
					}
					next[k] = i + n
				}
				s = min(s, next[k])
			}
			if s == len(data) {
				return 0, 0, false
			}
			i = s
		}
		if steps != nil {
			*steps++
		}
		r, w := utf8.DecodeRune(data[i:])
		c := l.classOf(r)
		for j > 0 && c != l.class[j] {
			j = l.fail[j-1]
		}
		if c == l.class[j] {
			j++
		}
		i += w
		if j == len(l.class) {
			s := i
			for range l.class {
				_, w := utf8.DecodeLastRune(data[:s])
				s -= w
			}
			return s, i, true
		}
	}
	return 0, 0, false
}
