//go:build linux

package fuseoverlay

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/layerrow"
	"go.majorcontext.com/motte/internal/vfs/tel"
)

const (
	lookupWait     = 5 * time.Second
	lookupPause    = 100 * time.Millisecond
	lookupPauseMax = time.Second
)

// lookups reads the layer rows of one publish. All reads together take at most lookupWait, because a mount without a
// layer is better than a mount that waits for a server that is down. Only a read uses up the time in left.
type lookups struct {
	left          time.Duration
	tries, failed atomic.Int64
}

// lookupError is a lookup that does not show whether the row exists.
type lookupError struct {
	tries int
	err   error
}

func (e *lookupError) Error() string {
	return fmt.Sprintf("the lookup failed at try %d: %v", e.tries, e.err)
}
func (e *lookupError) Unwrap() error { return e.err }

// within leaves half of the time that ctx has now to the rest of the mount.
func (l *lookups) within(ctx context.Context, read func(ctx context.Context)) {
	start, limit := time.Now(), l.left
	if by, ok := ctx.Deadline(); ok {
		limit = min(limit, time.Until(by)/2)
	}
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	read(ctx)
	l.left -= time.Since(start)
}

// lookup calls read again while the server gives no answer or a 5xx, until ctx ends.
func lookup[T any](ctx context.Context, l *lookups, read func(ctx context.Context) (T, error)) (T, error) {
	var none T
	tries, last := 0, context.DeadlineExceeded
	for pause := lookupPause; ctx.Err() == nil; pause = min(2*pause, lookupPauseMax) {
		tries++
		l.tries.Add(1)
		v, err := read(ctx)
		if err == nil || errors.Is(err, layerrow.ErrNotFound) {
			return v, err
		}
		if tries == 1 || ctx.Err() == nil {
			last = err
		}
		if !unanswered(err) {
			break
		}
		select {
		case <-ctx.Done():
		case <-time.After(pause):
		}
	}
	l.failed.Add(1)
	return none, &lookupError{tries, last}
}

func unanswered(err error) bool {
	var ce *client.Error
	if errors.As(err, &ce) {
		return ce.Status >= 500
	}
	var ne net.Error
	return errors.As(err, &ne) || errors.Is(err, io.ErrUnexpectedEOF)
}

type rowResult struct {
	row layerrow.Row
	err error
}

// rows reads the rows of all keys at once, so that one slow answer does not use up the time of the others.
func (l *lookups) rows(ctx context.Context, m mounter, e layerEnv, ds []declared) []rowResult {
	out := make([]rowResult, len(ds))
	l.within(ctx, func(ctx context.Context) {
		var wg sync.WaitGroup
		for i, d := range ds {
			wg.Go(func() { out[i].row, out[i].err = readRow(ctx, l, m, e, d.key) })
		}
		wg.Wait()
	})
	return out
}

func (l *lookups) row(ctx context.Context, m mounter, e layerEnv, key string) (row layerrow.Row, err error) {
	l.within(ctx, func(ctx context.Context) { row, err = readRow(ctx, l, m, e, key) })
	return row, err
}

func readRow(ctx context.Context, l *lookups, m mounter, e layerEnv, key string) (layerrow.Row, error) {
	return lookup(ctx, l, func(ctx context.Context) (layerrow.Row, error) { return m.layerRow(ctx, e.cfg, key) })
}

func (l *lookups) byBase(ctx context.Context, m mounter, e layerEnv, base string) (rows []layerrow.Row, err error) {
	l.within(ctx, func(ctx context.Context) {
		rows, err = lookup(ctx, l, func(ctx context.Context) ([]layerrow.Row, error) { return m.layersByBase(ctx, e.cfg, base) })
	})
	return rows, err
}

// record writes the counts to the span of the publish. A layer that has no row is no failed lookup.
func (l *lookups) record(ctx context.Context) {
	if n := l.tries.Load(); n > 0 {
		trace.SpanFromContext(ctx).SetAttributes(attribute.Int64("layer_lookups", n), attribute.Int64("layer_lookups_failed", l.failed.Load()))
	}
}

// logLookup logs err when it is a lookup that failed, and reports whether it is, so that a layer that has no row or does
// not mount has another line.
func logLookup(ctx context.Context, t tel.Telemetry, err error) bool {
	var le *lookupError
	if !errors.As(err, &le) {
		return false
	}
	t.LogError(ctx, "the lookup of a layer failed", le.err, slog.Int("tries", le.tries))
	return true
}
