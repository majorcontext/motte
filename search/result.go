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

// Result is the answer of Verify. Last is the path of the last candidate that it settled, or the After of the
// request: a request with After set to Last resumes the search after it.
type Result struct {
	Files    []File
	Skipped  int
	Complete bool
	Reason   Reason
	Verified int
	Last     string
}

// Entry is one file. Path sorts in byte order, and Blob is the lower-case hex of a 20-byte id that names one
// immutable content: a source must give the same bytes for a blob id every time.
type Entry struct {
	Path string
	Blob string
	Size int64
}

type Candidate struct {
	Entry
	Unsearched bool
}

// Tree lists the files of an immutable snapshot, named by the hex of a 20-byte id, in path order.
type Tree interface {
	Files(ctx context.Context, tree string) (Stream, error)
}

// Blobs delivers the content of ids in their order, calling fn with i from 0 up. data belongs to the source and is
// valid only until fn returns. An error of fn stops the read and is returned.
type Blobs interface {
	Blobs(ctx context.Context, ids []string, fn func(i int, data []byte) error) error
}

// Stream gives windows of candidates in strictly increasing path order, each within WindowFiles and WindowBytes, and
// an empty window at the end. A window is valid only until the next call. Close releases what the stream holds.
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
	return &collector{q: q, res: Result{Complete: true, Last: q.after}}
}

func (c *collector) done() bool { return c.res.Reason != ReasonNone }

func (c *collector) add(f File) bool {
	if c.done() {
		return false
	}
	n := f.EncodedBytes()
	if c.bytes+n > c.q.maxBytes {
		c.stop(ReasonBytes)
		return false
	}
	c.bytes += n
	c.res.Files = append(c.res.Files, f)
	if len(c.res.Files) == c.q.limit {
		c.stop(ReasonLimit)
	}
	return true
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
