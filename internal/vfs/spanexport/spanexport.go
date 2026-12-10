// Package spanexport batches the encoded OTLP trace requests that a client sends through the control protocol and
// exports them over one long-lived connection, so a command of the client never waits for the network.
package spanexport

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

const (
	DefaultMaxBytes   = 4 << 20
	DefaultFlushBytes = 256 << 10
	DefaultEvery      = time.Second
	itemOverhead      = 64
)

type Sender interface {
	Send(ctx context.Context, body []byte) (rejected int64, err error)
}

type item struct {
	body  []byte
	count int
}

// Exporter queues requests and sends them in batches. A batch is the concatenation of the bodies of its requests,
// which protobuf reads as one request that holds all their resource spans.
type Exporter struct {
	Sender     Sender
	MaxBytes   int
	FlushBytes int
	Every      time.Duration

	mu     sync.Mutex
	q      []item
	bytes  int
	closed bool
	live   bool
	flush  chan struct{}
	wake   chan struct{}
	stop   chan struct{}
	done   chan struct{}
	start  sync.Once

	sendCtx    context.Context
	sendCancel context.CancelFunc

	exported, dropped, failed atomic.Int64
}

func (e *Exporter) defaults() {
	if e.MaxBytes <= 0 {
		e.MaxBytes = DefaultMaxBytes
	}
	if e.FlushBytes <= 0 {
		e.FlushBytes = DefaultFlushBytes
	}
	if e.Every <= 0 {
		e.Every = DefaultEvery
	}
}

func (e *Exporter) init() {
	e.start.Do(func() {
		e.defaults()
		e.wake = make(chan struct{}, 1)
		e.flush = make(chan struct{}, 1)
		e.stop = make(chan struct{})
		e.done = make(chan struct{})
		e.sendCtx, e.sendCancel = context.WithCancel(context.Background())
	})
}

func (e *Exporter) Counts() (exported, dropped, failed int64) {
	return e.exported.Load(), e.dropped.Load(), e.failed.Load()
}

func (e *Exporter) Enqueue(body []byte, count int) {
	e.init()
	e.mu.Lock()
	if e.closed || len(body) == 0 || len(body)+itemOverhead > e.MaxBytes {
		e.mu.Unlock()
		e.dropped.Add(int64(count))
		return
	}
	e.q = append(e.q, item{body, count})
	e.bytes += len(body) + itemOverhead
	var lost int
	for e.bytes > e.MaxBytes && len(e.q) > 0 {
		lost += e.q[0].count
		e.bytes -= len(e.q[0].body) + itemOverhead
		e.q[0] = item{}
		e.q = e.q[1:]
	}
	full := e.bytes >= e.FlushBytes
	e.mu.Unlock()
	if lost > 0 {
		e.dropped.Add(int64(lost))
	}
	if full {
		select {
		case e.wake <- struct{}{}:
		default:
		}
	}
}

func (e *Exporter) take() []item {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := e.q
	e.q, e.bytes = nil, 0
	return out
}

func (e *Exporter) Flush(ctx context.Context) {
	e.init()
	select {
	case e.flush <- struct{}{}:
	case <-ctx.Done():
		return
	}
	defer func() { <-e.flush }()
	items := e.take()
	for len(items) > 0 {
		n, size := 0, 0
		for n < len(items) && (n == 0 || size+len(items[n].body) <= e.FlushBytes) {
			size += len(items[n].body)
			n++
		}
		batch := make([]byte, 0, size)
		count := 0
		for _, it := range items[:n] {
			batch = append(batch, it.body...)
			count += it.count
		}
		items = items[n:]
		rejected, err := e.Sender.Send(ctx, batch)
		if err != nil {
			e.failed.Add(int64(count))
			continue
		}
		rejected = min(max(rejected, 0), int64(count))
		e.exported.Add(int64(count) - rejected)
		e.failed.Add(rejected)
	}
}

// Run flushes when the queue holds FlushBytes and every Every, until ctx ends or Close is called. A send that is
// under way when ctx ends goes on, so a stop never loses a batch that left the queue.
func (e *Exporter) Run(ctx context.Context) {
	e.init()
	e.mu.Lock()
	if e.live {
		e.mu.Unlock()
		return
	}
	e.live = true
	e.mu.Unlock()
	defer close(e.done)
	t := time.NewTicker(e.Every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-e.stop:
			return
		case <-t.C:
		case <-e.wake:
		}
		e.Flush(e.sendCtx)
	}
}

// Close stops the queue from taking requests and sends what is queued, until ctx ends. A send that ctx ends is
// cancelled, without waiting for a sender that ignores its context, and its spans count as failed; requests still
// queued then count as dropped.
func (e *Exporter) Close(ctx context.Context) {
	e.init()
	e.mu.Lock()
	if !e.closed {
		e.closed = true
		close(e.stop)
	}
	live := e.live
	e.mu.Unlock()
	if live {
		select {
		case <-e.done:
		case <-ctx.Done():
			e.sendCancel()
		}
	}
	flushed := make(chan struct{})
	go func() {
		e.Flush(ctx)
		close(flushed)
	}()
	select {
	case <-flushed:
	case <-ctx.Done():
	}
	e.sendCancel()
	var lost int
	for _, it := range e.take() {
		lost += it.count
	}
	e.dropped.Add(int64(lost))
}
