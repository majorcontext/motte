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
)

type Sender interface {
	Send(ctx context.Context, body []byte) error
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
	if e.closed || len(body) > e.MaxBytes {
		e.mu.Unlock()
		e.dropped.Add(int64(count))
		return
	}
	e.q = append(e.q, item{body, count})
	e.bytes += len(body)
	var lost int
	for e.bytes > e.MaxBytes && len(e.q) > 0 {
		lost += e.q[0].count
		e.bytes -= len(e.q[0].body)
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
		if err := e.Sender.Send(ctx, batch); err != nil {
			e.failed.Add(int64(count))
			continue
		}
		e.exported.Add(int64(count))
	}
}

// Run flushes when the queue holds FlushBytes and every Every, until ctx ends or Close is called. A send that is
// under way when ctx ends goes on, so a stop never loses a batch that left the queue.
func (e *Exporter) Run(ctx context.Context) {
	e.init()
	e.mu.Lock()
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
// cancelled and its spans count as failed.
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
			<-e.done
		}
	}
	e.Flush(ctx)
	e.sendCancel()
}
