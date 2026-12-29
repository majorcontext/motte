// Package tel carries the correlation attributes, spans and log records of the node daemon.
package tel

import (
	"context"
	"fmt"
	"log/slog"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"go.opentelemetry.io/otel/codes"
)

var tracer = otel.Tracer("go.majorcontext.com/motte/internal/vfs/tel")

// Correlation names the workspace and the mount in every span and log record of the daemon.
type Correlation struct {
	WorkspaceID, Repo, MountID, Mode, Runtime, Node string
	Epoch                                           uint64
}

func (c Correlation) SpanAttrs() []attribute.KeyValue {
	var out []attribute.KeyValue
	for _, kv := range [][2]string{{"workspace_id", c.WorkspaceID}, {"repo", c.Repo}, {"mount_id", c.MountID}, {"mode", c.Mode}, {"runtime", c.Runtime}, {"node", c.Node}} {
		if kv[1] != "" {
			out = append(out, attribute.String(kv[0], kv[1]))
		}
	}
	if c.Epoch > 0 {
		out = append(out, attribute.String("claim_epoch", strconv.FormatUint(c.Epoch, 10)))
	}
	return out
}

func (c Correlation) LogAttrs() []any {
	var out []any
	for _, kv := range [][2]string{{"workspace_id", c.WorkspaceID}, {"repo", c.Repo}, {"mount_id", c.MountID}, {"mode", c.Mode}, {"runtime", c.Runtime}, {"node", c.Node}} {
		if kv[1] != "" {
			out = append(out, slog.String(kv[0], kv[1]))
		}
	}
	if c.Epoch > 0 {
		out = append(out, slog.Uint64("claim_epoch", c.Epoch))
	}
	return out
}

// Telemetry configures the spans and log records of one mount. The zero value logs nothing and sends spans to the
// global provider, which exports none unless the process installed a tracer provider.
type Telemetry struct {
	Logger *slog.Logger
	Corr   Correlation
	// SlowOp is the latency above which a FUSE operation emits a span; zero is 50 ms.
	SlowOp time.Duration
	// StatsEvery is the interval of the vfs.stats record; zero is 30 s.
	StatsEvery time.Duration
	// Tracer starts the spans; nil is the package tracer.
	Tracer trace.Tracer
}

const (
	DefaultSlowOp     = 50 * time.Millisecond
	DefaultStatsEvery = 30 * time.Second
)

// SpanTracer is the tracer that starts the spans of the mount.
func (t Telemetry) SpanTracer() trace.Tracer {
	if t.Tracer != nil {
		return t.Tracer
	}
	return tracer
}

func (t Telemetry) Log() *slog.Logger {
	if t.Logger != nil {
		return t.Logger
	}
	return slog.New(slog.DiscardHandler)
}

// start begins a span that carries the correlation attributes.
func (t Telemetry) Start(ctx context.Context, name string, attrs ...attribute.KeyValue) (context.Context, trace.Span) {
	return t.SpanTracer().Start(ctx, name, trace.WithAttributes(append(t.Corr.SpanAttrs(), attrs...)...))
}

// StartRoot starts a span that has no parent, so that the sampling of a request that happens to run it does not drop
// it. It is for work that has no request and is rare and long.
func (t Telemetry) StartRoot(ctx context.Context, name string, attrs ...attribute.KeyValue) (context.Context, trace.Span) {
	return t.SpanTracer().Start(ctx, name, trace.WithNewRoot(), trace.WithAttributes(append(t.Corr.SpanAttrs(), attrs...)...))
}

// FinishTyped ends a span with attrs. A failed span records the Go type of the error and never its text.
func FinishTyped(span trace.Span, err error, attrs ...attribute.KeyValue) {
	span.SetAttributes(attrs...)
	if err != nil {
		span.AddEvent("exception", trace.WithAttributes(attribute.String("exception.type", fmt.Sprintf("%T", err))))
		span.SetStatus(codes.Error, "error")
	}
	span.End()
}

// finish ends a span and marks it failed when err is not nil.
func Finish(span trace.Span, err error) {
	if err != nil {
		span.SetStatus(codes.Error, "")
	}
	span.End()
}

// LogError logs one failure with the correlation attributes. It never logs a path, a grant or file content.
func (t Telemetry) LogError(ctx context.Context, msg string, err error, attrs ...any) {
	args := append(t.Corr.LogAttrs(), attrs...)
	t.Log().ErrorContext(ctx, msg, append(args, slog.String("error", withoutAddress(err)))...)
}

// withoutAddress is the text of err without the address of a request, which holds names and keys.
func withoutAddress(err error) string {
	if u, ok := err.(*url.Error); ok {
		return u.Op + ": " + withoutAddress(u.Err)
	}
	var inner []error
	switch e := err.(type) {
	case interface{ Unwrap() error }:
		inner = []error{e.Unwrap()}
	case interface{ Unwrap() []error }:
		inner = e.Unwrap()
	}
	text := err.Error()
	for _, in := range inner {
		if in == nil {
			continue
		}
		if was, now := in.Error(), withoutAddress(in); was != now {
			text = strings.ReplaceAll(text, was, now)
		}
	}
	return text
}

// WithTraceparent returns ctx with the remote span context of a W3C traceparent header value. A value that does not
// parse leaves ctx unchanged.
func WithTraceparent(ctx context.Context, traceparent string) context.Context {
	if traceparent == "" {
		return ctx
	}
	return propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier{"traceparent": traceparent})
}

// OpWait names a time of an operation that is no store call.
type OpWait uint8

const (
	// WaitFetch is the wait for a fetch that another reader started.
	WaitFetch OpWait = iota
	// WaitSlot is the wait for the fetch of another reader without a read of its own, because no single-read slot was free.
	WaitSlot
	// WaitLock is the wait for a lock of the node cache or of the decoded trees.
	WaitLock
	// LocalWrite is the write of blobs to the node cache.
	LocalWrite
	// LargeCopy is the copy of a blob over the object bound from the store to its file, after the answer began.
	LargeCopy
	numWaits
)

const maxOpLinks = 4

// OpTrace collects what one FUSE operation waits on, so that its slow-operation span tells where the time went. A nil
// OpTrace collects nothing. An operation that waits on nothing allocates no detail.
type OpTrace struct {
	mu sync.Mutex
	d  *opDetail
}

type opDetail struct {
	links   []trace.Link
	store   time.Duration
	waits   [numWaits]time.Duration
	running []*runningCall
}

type runningCall struct {
	sc      trace.SpanContext
	started time.Time
}

// OpTimes is what an OpTrace holds at one moment. The times can overlap: a store call that streams runs while the
// blobs that it brought are written.
type OpTimes struct {
	// Store is the sum of the store calls that ended.
	Store time.Duration
	// Running is the number of store calls that still run, and RunningFor the age of the oldest.
	Running    int
	RunningFor time.Duration
	Waits      [numWaits]time.Duration
	// Links are the spans of the first store calls, the running ones before the ended ones.
	Links []trace.Link
}

type opTraceKey struct{}

// NewOpTrace returns ctx with a new OpTrace that the work under ctx reports to.
func NewOpTrace(ctx context.Context) (context.Context, *OpTrace) {
	ot := &OpTrace{}
	return context.WithValue(ctx, opTraceKey{}, ot), ot
}

// WithoutOpTrace returns ctx without its OpTrace, for work that the operation starts and does not wait on.
func WithoutOpTrace(ctx context.Context) context.Context {
	return context.WithValue(ctx, opTraceKey{}, (*OpTrace)(nil))
}

// OpTraceFrom returns the OpTrace of ctx, or nil.
func OpTraceFrom(ctx context.Context) *OpTrace {
	t, _ := ctx.Value(opTraceKey{}).(*OpTrace)
	return t
}

func (o *OpTrace) detail() *opDetail {
	if o.d == nil {
		o.d = &opDetail{}
	}
	return o.d
}

// Since adds the time from start to now to the wait w.
func (o *OpTrace) Since(w OpWait, start time.Time) {
	if o == nil {
		return
	}
	d := time.Since(start)
	o.mu.Lock()
	defer o.mu.Unlock()
	o.detail().waits[w] += d
}

// StartStore records that a store call of the operation starts, and returns the func that records its end.
func (o *OpTrace) StartStore(sc trace.SpanContext) func() {
	if o == nil {
		return func() {}
	}
	rc := &runningCall{sc: sc, started: time.Now()}
	o.mu.Lock()
	defer o.mu.Unlock()
	d := o.detail()
	d.running = append(d.running, rc)
	return func() { o.endStore(rc) }
}

func (o *OpTrace) endStore(rc *runningCall) {
	o.mu.Lock()
	defer o.mu.Unlock()
	i := slices.Index(o.d.running, rc)
	if i < 0 {
		return
	}
	o.d.running = slices.Delete(o.d.running, i, i+1)
	o.d.store += time.Since(rc.started)
	if len(o.d.links) < maxOpLinks && rc.sc.IsValid() {
		o.d.links = append(o.d.links, trace.Link{SpanContext: rc.sc})
	}
}

// Times returns what the operation waited on until now.
func (o *OpTrace) Times() OpTimes {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.d == nil {
		return OpTimes{}
	}
	t := OpTimes{Store: o.d.store, Running: len(o.d.running), Waits: o.d.waits}
	for i, rc := range o.d.running {
		if i == 0 {
			t.RunningFor = time.Since(rc.started)
		}
		if rc.sc.IsValid() {
			t.Links = append(t.Links, trace.Link{SpanContext: rc.sc})
		}
	}
	t.Links = append(t.Links, o.d.links...)
	t.Links = t.Links[:min(len(t.Links), maxOpLinks)]
	return t
}

// Tracer is the tracer of the node daemon.
func Tracer() trace.Tracer { return tracer }
