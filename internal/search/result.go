package search

import (
	"context"
)

type Reason string

const (
	ReasonNone     Reason = ""
	ReasonLimit    Reason = "limit"
	ReasonBytes    Reason = "bytes"
	ReasonDeadline Reason = "deadline"
)

type Result struct {
	Files    []File
	Skipped  int
	Complete bool
	Reason   Reason
	Verified int
}

type Entry struct {
	Path string
	Blob string
	Size int64
}

type Candidate struct {
	Entry
	Unsearched bool
}

type Tree interface {
	Files(ctx context.Context, tree string) (Stream, error)
}

type Blobs interface {
	Blobs(ctx context.Context, ids []string, fn func(i int, data []byte) error) error
}

type Stream interface {
	Next(ctx context.Context) ([]Candidate, error)
	Close()
}

const (
	WindowFiles = 4096
	WindowBytes = 8 << 20
)

func WindowCost(c Candidate) int { return len(c.Path) + 64 }

type Index interface {
	Candidates(ctx context.Context, tree string, q *Query) (Stream, error)
}

type collector struct {
	q     *Query
	bytes int
	res   Result
}

func (q *Query) collect() *collector {
	return &collector{q: q, res: Result{Complete: true}}
}

func (c *collector) done() bool { return c.res.Reason != ReasonNone }

func (c *collector) add(f File) {
	if c.done() {
		return
	}
	n := f.EncodedBytes()
	if c.bytes+n > c.q.maxBytes {
		c.stop(ReasonBytes)
		return
	}
	c.bytes += n
	c.res.Files = append(c.res.Files, f)
	if len(c.res.Files) == c.q.limit {
		c.stop(ReasonLimit)
	}
}

func (c *collector) skip() {
	if !c.done() {
		c.res.Skipped++
	}
}

func (c *collector) deadline() { c.stop(ReasonDeadline) }

func (c *collector) stop(r Reason) {
	if !c.done() {
		c.res.Complete, c.res.Reason = false, r
	}
}

func (c *collector) result() Result { return c.res }
