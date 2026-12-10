package hist

import (
	"context"
	"errors"
	"sync"
	"time"

	"go.majorcontext.com/motte/internal/gitpack"
)

// Answer is the decoded answer of a history pack request: the window, the commits newest first, and the packs, which hold
// one set of objects.
type Answer struct {
	Window     []gitpack.SHA
	SinceFound bool
	Complete   bool
	Packs      [][]byte
}

// Source is the store call that Hydrate needs. It answers ErrUnsupported for a service that has no such route, and
// ErrFull when the packs of the answer pass limit bytes, before it holds more than limit bytes of them.
type Source interface {
	HistoryPack(ctx context.Context, commit gitpack.SHA, n int, since *gitpack.SHA, limit int64) (Answer, error)
}

const DefaultCommits = 200

// ErrBusy is the answer of a Source whose service has no slot for the build: Hydrate asks once more after busyWait.
var ErrBusy = errors.New("hist: the service is busy")

const busyWait = time.Second

// ErrUnsupported is the answer of a Source whose service has no history pack route.
var ErrUnsupported = errors.New("hist: the service has no history pack route")

const unsupportedWait = 10 * time.Minute

// Result describes one Hydrate for its span. Requested is false when the directory already held the commit.
type Result struct {
	Requested bool
	Since     *gitpack.SHA
	Commits   int
	Objects   int
	Bytes     int64
}

// slots bounds the hydrates of the process, which hold the packs of an answer in memory. A hydrate is background work, so
// one at a time costs little.
var slots = make(chan struct{}, 1)

func take(ctx context.Context, ch chan struct{}) error {
	select {
	case ch <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (d *Dir) Holds(commit gitpack.SHA) bool {
	t, _, ok := d.find(commit)
	return ok && t == gitpack.Commit
}

// Hydrate makes the directory hold the n newest first-parent commits from commit. A commit that it already holds costs
// no request, and when it holds an older range it asks only for the commits after the newest one. Requests of one
// directory run one after the other, so a second workspace of the node finds the first one's answer, and the process runs
// one request at a time, which bounds the memory of the answers. A wait for either ends when ctx ends. An answer that
// fails its checks is fetched once more, without since. A failure other than the end of ctx is returned and counted, and
// leaves the reads to the store.
func (d *Dir) Hydrate(ctx context.Context, src Source, commit gitpack.SHA, n int) (Result, error) {
	if err := take(ctx, d.hyd); err != nil {
		return Result{}, err
	}
	defer func() { <-d.hyd }()
	if d.Holds(commit) {
		return Result{}, nil
	}
	if !d.unsupportedAt.IsZero() && time.Since(d.unsupportedAt) < unsupportedWait {
		return Result{}, ErrUnsupported
	}
	if err := take(ctx, slots); err != nil {
		return Result{}, err
	}
	defer func() { <-slots }()
	var since *gitpack.SHA
	if s, ok := d.Newest(); ok {
		since = &s
	}
	res := Result{Requested: true}
	var wasBusy, wasBad bool
	for {
		d.Stats.Requests.Add(1)
		ans, err := src.HistoryPack(ctx, commit, n, since, d.cap)
		if errors.Is(err, ErrBusy) && !wasBusy {
			wasBusy = true
			select {
			case <-time.After(busyWait):
				continue
			case <-ctx.Done():
				err = ctx.Err()
			}
		}
		if errors.Is(err, ErrUnsupported) {
			d.Stats.Unsupported.Add(1)
			d.unsupportedAt = time.Now()
			return res, err
		}
		if err != nil {
			return res, d.failed(ctx, err)
		}
		if !ans.SinceFound {
			since = nil
		}
		res.Since = since
		var pub Published
		if len(ans.Window) == 0 || ans.Window[0] != commit {
			err = ErrBad
			d.Stats.BadPacks.Add(1)
		} else {
			pub, err = d.Publish(ctx, ans.Window, ans.Packs)
		}
		if err == nil {
			res.Commits, res.Objects, res.Bytes = len(ans.Window), pub.Objects, pub.Bytes
			return res, nil
		}
		if wasBad || !errors.Is(err, ErrBad) && !errors.Is(err, gitpack.ErrCorrupt) && !errors.Is(err, gitpack.ErrTooLarge) {
			return res, d.failed(ctx, err)
		}
		wasBad, since = true, nil
	}
}

func (d *Dir) failed(ctx context.Context, err error) error {
	if ctx.Err() == nil {
		d.Stats.FetchFailures.Add(1)
	}
	return err
}

type shared struct {
	d *Dir
	n int
}

var registry = struct {
	mu sync.Mutex
	m  map[string]*shared
}{m: map[string]*shared{}}

// Acquire returns the one Dir of the process for path, so that the workspaces of one repository on a node share it.
func Acquire(path string, capBytes int64) (*Dir, error) {
	registry.mu.Lock()
	defer registry.mu.Unlock()
	if e, ok := registry.m[path]; ok {
		e.n++
		return e.d, nil
	}
	d, err := Open(path, capBytes)
	if err != nil {
		return nil, err
	}
	registry.m[path] = &shared{d, 1}
	return d, nil
}

// Release gives up one Acquire of d. The last release closes the files.
func Release(d *Dir) {
	registry.mu.Lock()
	defer registry.mu.Unlock()
	for k, e := range registry.m {
		if e.d != d {
			continue
		}
		if e.n--; e.n == 0 {
			delete(registry.m, k)
			d.Close()
		}
		return
	}
}

func (d *Dir) Close() {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, r := range d.ranges {
		r.close()
	}
	d.ranges = nil
	d.live = 0
}

// Totals are the figures of every directory that the process has open.
type Totals struct {
	Hits, Misses, BadObjects, BadPacks, FetchFailures, Evictions, Bytes, Requests, Unsupported int64
}

// Sum adds the figures of the open directories.
func Sum() Totals {
	registry.mu.Lock()
	defer registry.mu.Unlock()
	var t Totals
	for _, e := range registry.m {
		s := &e.d.Stats
		t.Hits += s.Hits.Load()
		t.Misses += s.Misses.Load()
		t.BadObjects += s.BadObjects.Load()
		t.BadPacks += s.BadPacks.Load()
		t.FetchFailures += s.FetchFailures.Load()
		t.Evictions += s.Evictions.Load()
		t.Bytes += e.d.Bytes()
		t.Requests += s.Requests.Load()
		t.Unsupported += s.Unsupported.Load()
	}
	return t
}
