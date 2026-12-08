package search

import (
	"regexp/syntax"
	"slices"
	"unicode/utf8"

	csindex "github.com/google/codesearch/index"
)

type Op uint8

const (
	OpAll Op = iota
	OpNone
	OpAnd
	OpOr
)

type Plan struct {
	Op       Op
	Trigrams []uint32
	Sub      []*Plan
}

func planOf(re *syntax.Regexp) *Plan {
	if matchesInvalid(re) {
		return &Plan{Op: OpAll}
	}
	return convert(csindex.RegexpQuery(re))
}

func matchesInvalid(re *syntax.Regexp) bool {
	switch re.Op {
	case syntax.OpLiteral:
		if slices.Contains(re.Rune, utf8.RuneError) {
			return true
		}
	case syntax.OpCharClass:
		for i := 0; i+1 < len(re.Rune); i += 2 {
			if re.Rune[i] <= utf8.RuneError && utf8.RuneError <= re.Rune[i+1] {
				return true
			}
		}
	}
	return slices.ContainsFunc(re.Sub, matchesInvalid)
}

func convert(q *csindex.Query) *Plan {
	p := &Plan{}
	switch q.Op {
	case csindex.QAll:
		p.Op = OpAll
	case csindex.QNone:
		p.Op = OpNone
	case csindex.QAnd:
		p.Op = OpAnd
	default:
		p.Op = OpOr
	}
	for _, t := range q.Trigram {
		p.Trigrams = append(p.Trigrams, uint32(t[0])<<16|uint32(t[1])<<8|uint32(t[2]))
	}
	for _, s := range q.Sub {
		p.Sub = append(p.Sub, convert(s))
	}
	return p
}

func (p *Plan) Match(has func(uint32) bool) bool {
	switch p.Op {
	case OpAll:
		return true
	case OpNone:
		return false
	}
	and := p.Op == OpAnd
	for _, t := range p.Trigrams {
		if has(t) != and {
			return !and
		}
	}
	for _, s := range p.Sub {
		if s.Match(has) != and {
			return !and
		}
	}
	return and
}

func Trigrams(data []byte) []uint32 {
	out := make([]uint32, 0, len(data))
	for i := 0; i+2 < len(data); i++ {
		out = append(out, uint32(data[i])<<16|uint32(data[i+1])<<8|uint32(data[i+2]))
	}
	slices.Sort(out)
	return slices.Compact(out)
}
