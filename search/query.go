package search

import (
	"errors"
	"fmt"
	"regexp"
	"regexp/syntax"
)

const (
	MaxFileBytes    = 2 << 20
	MaxPatternBytes = 1024
	MaxExclude      = 4096
	MaxPathBytes    = 4096
	MaxProgram      = 20000
	DefaultLimit    = 100
	MaxLimit        = 1000
	MaxAnswerBytes  = 4 << 20
	MaxFileLines    = 100
	LineWindow      = 512
	lineLead        = 128

	compileFixedBytes   = 4 << 20
	compileBytesPerByte = 64 << 10
	excludeEntryBytes   = 64
)

var ErrInvalid = errors.New("search: invalid request")

type Request struct {
	Pattern    string
	Regex      bool
	IgnoreCase bool
	Path       string
	Exclude    []string
	Limit      int
	MaxBytes   int
	After      string
}

type Query struct {
	re        *regexp.Regexp
	ctx       *regexp.Regexp
	lit       *literal
	multiline bool
	size      int
	path      *regexp.Regexp
	exclude   map[string]bool
	limit     int
	maxBytes  int
	after     string
	plan      *Plan
}

func invalid(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalid, fmt.Sprintf(format, args...))
}

func Compile(r Request) (*Query, error) {
	if len(r.Pattern) == 0 || len(r.Pattern) > MaxPatternBytes {
		return nil, invalid("pattern has %d bytes, want 1 to %d", len(r.Pattern), MaxPatternBytes)
	}
	if len(r.Path) > MaxPatternBytes {
		return nil, invalid("path has %d bytes, want at most %d", len(r.Path), MaxPatternBytes)
	}
	if len(r.Exclude) > MaxExclude {
		return nil, invalid("exclude has %d paths, want at most %d", len(r.Exclude), MaxExclude)
	}
	if len(r.After) > MaxPathBytes {
		return nil, invalid("after has %d bytes, want at most %d", len(r.After), MaxPathBytes)
	}
	q := &Query{limit: r.Limit, maxBytes: r.MaxBytes, after: r.After, exclude: make(map[string]bool, len(r.Exclude))}
	if q.limit == 0 {
		q.limit = DefaultLimit
	}
	if q.limit < 1 || q.limit > MaxLimit {
		return nil, invalid("limit %d, want 1 to %d", r.Limit, MaxLimit)
	}
	if q.maxBytes == 0 {
		q.maxBytes = MaxAnswerBytes
	}
	if q.maxBytes < 1 || q.maxBytes > MaxAnswerBytes {
		return nil, invalid("answer bound %d, want 1 to %d", r.MaxBytes, MaxAnswerBytes)
	}
	pat := r.Pattern
	if !r.Regex {
		pat = regexp.QuoteMeta(pat)
	}
	flags := "(?m)"
	if r.IgnoreCase {
		flags = "(?mi)"
	}
	parsed, err := parseBounded("pattern", flags+pat)
	if err != nil {
		return nil, err
	}
	re, err := regexp.Compile(flags + pat)
	if err != nil {
		return nil, invalid("pattern: %v", err)
	}
	if q.ctx, err = regexp.Compile(flags + "(?s:.)(?:" + pat + ")"); err != nil {
		return nil, invalid("pattern: %v", err)
	}
	q.re = re
	q.lit = literalOf(parsed)
	q.plan = planOf(parsed)
	q.multiline = spansLines(parsed)
	q.size = programSize(parsed)
	if r.Path != "" {
		if _, err := parseBounded("path", r.Path); err != nil {
			return nil, err
		}
		if q.path, err = regexp.Compile(r.Path); err != nil {
			return nil, invalid("path: %v", err)
		}
	}
	for _, p := range r.Exclude {
		q.exclude[p] = true
	}
	return q, nil
}

func parseBounded(name, expr string) (*syntax.Regexp, error) {
	re, err := syntax.Parse(expr, syntax.Perl)
	if err != nil {
		return nil, invalid("%s: %v", name, err)
	}
	if n := programSize(re); n > MaxProgram {
		return nil, invalid("%s expands to more than %d instructions", name, MaxProgram)
	}
	return re, nil
}

func programSize(re *syntax.Regexp) int {
	n := 1
	for _, sub := range re.Sub {
		n += programSize(sub)
		if n > MaxProgram {
			return n
		}
	}
	if re.Op == syntax.OpLiteral {
		n += len(re.Rune)
	}
	if re.Op == syntax.OpRepeat {
		reps := re.Max
		if reps < 0 {
			reps = re.Min + 1
		}
		n *= max(reps, 1)
	}
	return n
}

func CompileBytes(r Request) int64 {
	n := compileFixedBytes + compileBytesPerByte*(int64(len(r.Pattern))+int64(len(r.Path))) + int64(len(r.After))
	for _, p := range r.Exclude {
		n += 2*int64(len(p)) + excludeEntryBytes
	}
	return n
}

func (q *Query) Limit() int { return q.limit }

func (q *Query) Plan() *Plan { return q.plan }

func (q *Query) After() string { return q.after }

func (q *Query) Wants(path string) bool {
	return path > q.after && !q.exclude[path] && (q.path == nil || q.path.MatchString(path))
}
