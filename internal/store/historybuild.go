package store

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/semaphore"

	"go.majorcontext.com/motte/internal/bucket"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/gitproto"
)

// HistoryLimits bounds the history pack builds of a service. Every build takes its memory from Budget, which no other
// work uses, so builds cannot take memory from the reads of a request.
type HistoryLimits struct {
	// Jobs is the number of builds that run at once, and Queue the number that wait for a slot. A build that finds the
	// queue full, or that waits longer than QueueWait, fails with ErrBusy.
	Jobs, Queue int
	QueueWait   time.Duration
	// Deadline ends a build that runs longer.
	Deadline time.Duration
	// Budget is the memory of all the builds. ReadBytes of it is the share of bucket reads of the builds, which they
	// take in place of the read budget of requests, with at most ReadSlots reads at once, so builds cannot delay the
	// reads of requests. A plan holds at most PlanBytes of the rest, and an answer at most AnswerBytes of object bytes,
	// plus the work of its pack write.
	Budget, ReadBytes, PlanBytes, AnswerBytes int64
	ReadSlots                                 int
}

// DefaultHistoryLimits holds two builds of the largest answer, each with its pack write, inside the budget.
var DefaultHistoryLimits = HistoryLimits{Jobs: 2, Queue: 8, QueueWait: 30 * time.Second, Deadline: 30 * time.Second, Budget: 192 << 20, ReadBytes: 16 << 20, ReadSlots: 16, PlanBytes: 64 << 20, AnswerBytes: 64 << 20}

// WithHistoryLimits sets the bounds of history pack builds.
func WithHistoryLimits(l HistoryLimits) Option {
	return func(s *Service) { s.hist = newHistoryBuilds(l) }
}

// ErrHistoryBusy is a history pack build that found no slot. It is also an ErrBusy.
var ErrHistoryBusy = fmt.Errorf("%w: too many history pack builds", ErrBusy)

type historyBuilds struct {
	limits  HistoryLimits
	jobs    chan struct{}
	waiting atomic.Int64
	mem     *semaphore.Weighted
	reads   *semaphore.Weighted
	slots   *semaphore.Weighted
	mu      sync.Mutex
	flights map[string]*HistoryAnswer
	stats   historyCounters
	large   int64
}

type historyCounters struct {
	builds, joins, busy, cut, alone atomic.Int64
}

// HistoryStats counts the history pack requests of a service: the builds that it started, the requests that joined a
// build of the same inputs, the builds that failed with ErrBusy and the answers that the bounds cut.
type HistoryStats struct {
	Builds, Joins, Busy, Cut int64
	// Alone counts the trees of plans that a prefetch did not hold when the plan read them, each a bucket read alone.
	Alone int64
}

func (s *Service) HistoryStats() HistoryStats {
	c := &s.hist.stats
	return HistoryStats{Builds: c.builds.Load(), Joins: c.joins.Load(), Busy: c.busy.Load(), Cut: c.cut.Load(), Alone: c.alone.Load()}
}

func newHistoryBuilds(l HistoryLimits) *historyBuilds {
	b := &historyBuilds{limits: l, jobs: make(chan struct{}, l.Jobs), mem: semaphore.NewWeighted(l.Budget - l.ReadBytes), reads: semaphore.NewWeighted(l.ReadBytes), slots: semaphore.NewWeighted(int64(max(1, l.ReadSlots))), flights: map[string]*HistoryAnswer{}, large: historyLargeBytes}
	return b
}

// HistoryAnswer is one build of a history pack, which every request for the same repository and inputs shares while
// it is in use. The packs stay in memory, charged to the budget of builds, until the last request closes it.
type HistoryAnswer struct {
	b       *historyBuilds
	key     string
	cancel  context.CancelFunc
	mu      sync.Mutex
	changed chan struct{}
	planned bool
	plan    History
	packs   [][]byte
	done    bool
	err     error
	readers int
	running bool
	release func()
}

// HistoryPack joins the build of the history pack of tip in repo, or starts it. The caller closes the answer.
func (s *Service) HistoryPack(ctx context.Context, repo Repo, tip gitpack.SHA, n int, since *gitpack.SHA) (*HistoryAnswer, error) {
	if n < 1 || n > HistoryMaxCommits {
		return nil, ErrInvalid
	}
	b := s.hist
	key := fmt.Sprintf("%s|%s|%d|%v", repo, tip, n, since)
	b.mu.Lock()
	defer b.mu.Unlock()
	if a, ok := b.flights[key]; ok {
		a.mu.Lock()
		a.readers++
		a.mu.Unlock()
		b.stats.joins.Add(1)
		return a, nil
	}
	bctx, cancel := context.WithCancel(context.WithValue(context.WithoutCancel(ctx), historyReadsKey{}, true))
	a := &HistoryAnswer{b: b, key: key, cancel: cancel, changed: make(chan struct{}), readers: 1, running: true}
	b.flights[key] = a
	b.stats.builds.Add(1)
	go s.buildHistory(bctx, a, repo, tip, n, since)
	return a, nil
}

func (s *Service) buildHistory(ctx context.Context, a *HistoryAnswer, repo Repo, tip gitpack.SHA, n int, since *gitpack.SHA) {
	b := a.b
	err := func() error {
		ctx, leave, err := b.admit(ctx)
		if err != nil {
			return err
		}
		defer leave()
		if err := b.mem.Acquire(ctx, b.limits.PlanBytes); err != nil {
			return err
		}
		h, err := s.planHistory(ctx, repo, tip, n, since, historyCaps{plan: b.limits.PlanBytes, answer: b.limits.AnswerBytes, hold: b.limits.Budget - b.limits.ReadBytes, large: b.large})
		b.mem.Release(b.limits.PlanBytes)
		if err != nil {
			return err
		}
		if h.cut {
			b.stats.cut.Add(1)
		}
		b.stats.alone.Add(h.alone)
		objects := 0
		for _, p := range h.Packs {
			objects += len(p)
		}
		hold := historyHold(h.Bytes, h.Largest, objects, len(h.Large))
		if err := b.mem.Acquire(ctx, hold); err != nil {
			return err
		}
		a.mu.Lock()
		a.release = func() { b.mem.Release(hold) }
		a.plan, a.planned = h, true
		a.broadcast()
		a.mu.Unlock()
		v, err := s.view(ctx, repo)
		if err != nil {
			return err
		}
		rd := newReader(v)
		ctx, stop := context.WithCancel(ctx)
		defer stop()
		built := make([][]byte, len(h.Packs))
		ready := make([]chan error, len(h.Packs))
		slots := make(chan struct{}, historyPackWriters)
		for i, shas := range h.Packs {
			ready[i] = make(chan error, 1)
			go func() {
				select {
				case slots <- struct{}{}:
				case <-ctx.Done():
					ready[i] <- ctx.Err()
					return
				}
				defer func() { <-slots }()
				var err error
				built[i], err = b.writeHistoryPack(ctx, rd, shas, h.packBytes[i], h.Largest)
				ready[i] <- err
			}()
		}
		for i := range h.Packs {
			if err := <-ready[i]; err != nil {
				stop()
				for _, r := range ready[i+1:] {
					<-r
				}
				return err
			}
			a.mu.Lock()
			a.packs = append(a.packs, built[i])
			a.broadcast()
			a.mu.Unlock()
		}
		return nil
	}()
	if errors.Is(err, ErrBusy) {
		b.stats.busy.Add(1)
	}
	a.mu.Lock()
	a.done, a.err, a.running = true, err, false
	a.broadcast()
	a.mu.Unlock()
	a.leave()
}

// admit takes a build slot and gives the context of the build, which ends Deadline after it took the slot, so the
// wait for the slot takes no time of the build.
func (b *historyBuilds) admit(ctx context.Context) (context.Context, func(), error) {
	leave, err := b.queue(ctx)
	if err != nil {
		return nil, nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, b.limits.Deadline)
	return ctx, func() { cancel(); leave() }, nil
}

// writeHistoryPack writes the objects shas, of raw object bytes, as one pack, in a buffer that holds the pack without
// growing, so the pack takes the memory that the hold of its answer counts for it. A read of an entry on its own fails
// when it is larger than the hold counts for the work of a pack write.
func (b *historyBuilds) writeHistoryPack(ctx context.Context, rd *Reader, shas []gitpack.SHA, raw, largest int64) ([]byte, error) {
	buf := &boundedBuffer{b: make([]byte, 0, min(raw+raw/64+historyPackSlack*int64(len(shas))+historyPackSlack, historyFrameBytes))}
	objs := &historyObjects{r: rd, alone: 4<<20 + 3*largest, mem: b.mem}
	defer objs.drop()
	if err := gitproto.WritePack(ctx, buf, objs, shas); err != nil {
		return nil, err
	}
	return buf.b, nil
}

// errHistoryPackFull is a pack write that would pass the buffer that the hold of its answer counts.
var errHistoryPackFull = errors.New("store: a history pack passes the memory of its hold")

// boundedBuffer refuses a write past its capacity instead of growing, so a pack never takes more than its hold.
type boundedBuffer struct{ b []byte }

func (w *boundedBuffer) Write(p []byte) (int, error) {
	if len(w.b)+len(p) > cap(w.b) {
		return 0, errHistoryPackFull
	}
	w.b = append(w.b, p...)
	return len(p), nil
}

// historyPackSlack bounds the header of an object in a pack, and the header and trailer of a pack.
const historyPackSlack = 32

// queue waits for a build slot, at most QueueWait and only while ctx lives, and holds no memory while it waits. It
// refuses at once when Queue builds already wait.
func (b *historyBuilds) queue(ctx context.Context) (func(), error) {
	if b.waiting.Add(1) > int64(b.limits.Queue) {
		b.waiting.Add(-1)
		return nil, ErrHistoryBusy
	}
	defer b.waiting.Add(-1)
	qctx, cancel := context.WithTimeout(ctx, b.limits.QueueWait)
	defer cancel()
	select {
	case b.jobs <- struct{}{}:
		return func() { <-b.jobs }, nil
	case <-qctx.Done():
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, ErrHistoryBusy
	}
}

// historyHold is the memory of an answer: its packs, which deflate or copy whole objects and so are at most the object
// bytes plus a sixty-fourth and the headers, and the work of the pack writes that make them: for each of the writers
// that run at once, the read-ahead of Copy, 4 MiB, 3 times the largest object and the places of its objects; 256 bytes
// for each object; and the blobs that the large frame names.
func historyHold(raw, largest int64, objects, large int) int64 {
	return raw + raw/64 + 64<<10 + historyPackWriters*(ReadAheadBytes+4<<20+3*largest+CopyPlaceBytes(objects)) + 256*int64(objects) + 64*int64(large)
}

const (
	historyFrameBytes = 32 << 20
	// historyLargeBytes bounds the JSON of the large frame, so the request that encodes it stays within its own
	// reservation.
	historyLargeBytes = 1 << 20
)

const historyPackWriters = 2

func (a *HistoryAnswer) broadcast() {
	close(a.changed)
	a.changed = make(chan struct{})
}

func (a *HistoryAnswer) wait(ctx context.Context, ready func() bool) error {
	for {
		a.mu.Lock()
		if ready() {
			a.mu.Unlock()
			return nil
		}
		ch := a.changed
		a.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (a *HistoryAnswer) Window(ctx context.Context) (History, error) {
	if err := a.wait(ctx, func() bool { return a.planned || a.done }); err != nil {
		return History{}, err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if !a.planned {
		return History{}, a.err
	}
	return a.plan, nil
}

// Pack waits for pack i and returns its bytes, which the caller must not change. It returns false after the last pack.
func (a *HistoryAnswer) Pack(ctx context.Context, i int) ([]byte, bool, error) {
	if err := a.wait(ctx, func() bool { return i < len(a.packs) || a.done }); err != nil {
		return nil, false, err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if i < len(a.packs) {
		return a.packs[i], true, nil
	}
	return nil, false, a.err
}

// Close leaves the answer. The last request to leave ends a build that still runs.
func (a *HistoryAnswer) Close() {
	a.b.mu.Lock()
	a.mu.Lock()
	a.readers--
	last := a.readers == 0
	if last && a.b.flights[a.key] == a {
		delete(a.b.flights, a.key)
	}
	a.mu.Unlock()
	a.b.mu.Unlock()
	if last {
		a.cancel()
		a.leave()
	}
}

func (a *HistoryAnswer) leave() {
	a.mu.Lock()
	free := a.readers == 0 && !a.running && a.release != nil
	release := a.release
	if free {
		a.release, a.packs = nil, nil
	}
	a.mu.Unlock()
	if free {
		release()
	}
}

type historyObjects struct {
	r *Reader
	// alone is the work of a pack write that the hold of its answer counts for an object that it reads on its own.
	alone int64
	// mem is the budget of builds, from which a read that needs more than alone takes the rest while its object is
	// written; a pack write handles one object at a time, so the next read gives it back.
	mem   *semaphore.Weighted
	extra int64
}

func (o *historyObjects) drop() {
	if o.extra > 0 {
		o.mem.Release(o.extra)
		o.extra = 0
	}
}

func (o *historyObjects) Get(ctx context.Context, sha gitpack.SHA) (gitpack.Type, []byte, error) {
	o.drop()
	return o.r.GetSized(ctx, sha, func(footprint int64) error {
		if need := historyReadTimes * footprint; need > o.alone {
			if !o.mem.TryAcquire(need - o.alone) {
				return fmt.Errorf("%w: a history pack read of %d bytes passes the %d bytes of its hold", ErrHistoryTooLarge, need, o.alone)
			}
			o.extra = need - o.alone
		}
		return nil
	})
}

func (o *historyObjects) Has(ctx context.Context, shas []gitpack.SHA) ([]bool, error) {
	return o.r.Has(ctx, shas)
}

// Copy hands an entry whose stored stream passes the bytes that the hold counts for it to the pack writer as one to
// deflate again, so an inefficient stream of an imported pack does not take more than the hold.
func (o *historyObjects) Copy(ctx context.Context, shas []gitpack.SHA, fn func(gitpack.SHA, *gitpack.Raw) error) error {
	return o.r.Copy(ctx, shas, ReadAheadBytes, func(size int64) error {
		if size > o.alone {
			return fmt.Errorf("%w: a history pack read of %d bytes passes the %d bytes of its hold", ErrHistoryTooLarge, size, o.alone)
		}
		return nil
	}, func(sha gitpack.SHA, raw *gitpack.Raw) error {
		if raw != nil && raw.Zlib != nil && int64(len(raw.Zlib)) > raw.Size+raw.Size/64+historyPackSlack {
			raw = nil
		}
		return fn(sha, raw)
	})
}

// historyReadsKey marks the context of a history build, whose own bucket reads take the share of builds.
type historyReadsKey struct{}

// admitRead holds cost bytes of the read budget for a bucket read of ctx, at most readBudget, until the caller releases
// it. A read of a history build holds the share of builds and one of its slots instead. A read of a blob stream holds its
// bytes while it waits for a permit, and a large read queues for many bytes, so both wait in a queue of their own and
// leave smallReads free: a small read must not wait behind them.
func (s *Service) admitRead(ctx context.Context, cost int64) (func(), error) {
	if ctx.Value(historyReadsKey{}) == nil {
		cost = min(cost, s.readBudget)
		if cost <= s.smallReads && !bucket.Yields(ctx) {
			if err := s.rflight.Acquire(ctx, cost); err != nil {
				return nil, err
			}
			return func() { s.rflight.Release(cost) }, nil
		}
		if err := s.sflight.Acquire(ctx, cost); err != nil {
			return nil, err
		}
		if err := s.rflight.Acquire(ctx, cost); err != nil {
			s.sflight.Release(cost)
			return nil, err
		}
		return func() { s.rflight.Release(cost); s.sflight.Release(cost) }, nil
	}
	b := s.hist
	cost = min(cost, b.limits.ReadBytes)
	if err := b.slots.Acquire(ctx, 1); err != nil {
		return nil, err
	}
	if err := b.reads.Acquire(ctx, cost); err != nil {
		b.slots.Release(1)
		return nil, err
	}
	return func() { b.reads.Release(cost); b.slots.Release(1) }, nil
}
