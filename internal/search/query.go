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
	DefaultLimit    = 100
	MaxLimit        = 1000
	MaxAnswerBytes  = 4 << 20
	MaxFileLines    = 100
	LineWindow      = 512
	lineLead        = 128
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
}

type Query struct {
	re        *regexp.Regexp
	ctx       *regexp.Regexp
	multiline bool
	path      *regexp.Regexp
	exclude   map[string]bool
	limit     int
	maxBytes  int
	plan      *Plan
}

func invalid(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalid, fmt.Sprintf(format, args...))
}

func Compile(r Request) (*Query, error) {
	if len(r.Pattern) == 0 || len(r.Pattern) > MaxPatternBytes {
		return nil, invalid("pattern has %d bytes, want 1 to %d", len(r.Pattern), MaxPatternBytes)
	}
	if len(r.Exclude) > MaxExclude {
		return nil, invalid("exclude has %d paths, want at most %d", len(r.Exclude), MaxExclude)
	}
	q := &Query{limit: r.Limit, maxBytes: r.MaxBytes, exclude: make(map[string]bool, len(r.Exclude))}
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
	re, err := regexp.Compile(flags + pat)
	if err != nil {
		return nil, invalid("pattern: %v", err)
	}
	parsed, err := syntax.Parse(flags+pat, syntax.Perl)
	if err != nil {
		return nil, invalid("pattern: %v", err)
	}
	if q.ctx, err = regexp.Compile(flags + "(?s:.)(?:" + pat + ")"); err != nil {
		return nil, invalid("pattern: %v", err)
	}
	q.re = re
	q.plan = planOf(parsed)
	q.multiline = spansLines(parsed)
	if r.Path != "" {
		if q.path, err = regexp.Compile(r.Path); err != nil {
			return nil, invalid("path: %v", err)
		}
	}
	for _, p := range r.Exclude {
		q.exclude[p] = true
	}
	return q, nil
}

func (q *Query) Limit() int { return q.limit }

func (q *Query) Plan() *Plan { return q.plan }

func (q *Query) Wants(path string) bool {
	return !q.exclude[path] && (q.path == nil || q.path.MatchString(path))
}
