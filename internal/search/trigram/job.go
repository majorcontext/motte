package trigram

import (
	"context"
	"encoding/hex"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/majorcontext/motte/internal/mtsx"
	"github.com/majorcontext/motte/internal/search"
)

const (
	MergeAt   = 8
	MaxDiff   = 20000
	MaxHidden = 50000
)

var ErrTooManyChanges = errors.New("trigram: too many changes for a delta")

type Change struct {
	Path string
	Cand *search.Candidate
}

type Differ func(ctx context.Context, from, to string, limit int, charge func(int64) error) ([]Change, error)

const changeCost = 192

const DefaultDeadline = 10 * time.Minute

// MaxClockSkew is the skew between two clocks that the rules of retirement allow for: the grace of the collector must
// exceed DefaultDeadline by more than it.
const MaxClockSkew = time.Minute

var ErrDeadline = errors.New("trigram: the job passed its deadline and publishes nothing")

type Job struct {
	Build    Builder
	Pub      Publisher
	Ref      string
	Tree     search.Tree
	Diff     Differ
	NewKey   func() string
	Limits   Limits
	Deadline time.Duration
	Now      func() time.Time
}

type Limits struct {
	MergeAt, MaxDiff, MaxHidden int
}

func (l Limits) or() Limits {
	if l.MergeAt <= 0 || l.MergeAt > MergeAt {
		l.MergeAt = MergeAt
	}
	if l.MaxDiff <= 0 || l.MaxDiff > MaxDiff {
		l.MaxDiff = MaxDiff
	}
	if l.MaxHidden <= 0 || l.MaxHidden > MaxHidden {
		l.MaxHidden = MaxHidden
	}
	return l
}

type Outcome struct {
	Published  bool
	Superseded bool
	Base       bool
	Merged     bool
	Retired    []string
}

type sliceStream struct {
	rest []search.Candidate
}

func (s *sliceStream) Next(context.Context) ([]search.Candidate, error) {
	n, size := 0, 0
	for n < len(s.rest) && n < search.WindowFiles && size+search.WindowCost(s.rest[n]) <= search.WindowBytes {
		size += search.WindowCost(s.rest[n])
		n++
	}
	w := s.rest[:n]
	s.rest = s.rest[n:]
	return w, nil
}

func (s *sliceStream) Close() { s.rest = nil }

type window struct {
	now      func() time.Time
	notAfter time.Time
}

func (j *Job) layer(ctx context.Context, w window, tree string, docs search.Stream, tombs []string) (Layer, error) {
	key := j.NewKey()
	if err := j.Pub.Retire(ctx, []string{key}); err != nil {
		docs.Close()
		return Layer{}, err
	}
	up, cancel := context.WithTimeout(ctx, w.notAfter.Sub(w.now()))
	defer cancel()
	l, err := j.Build.write(up, key, tree, docs, tombs)
	if w.now().After(w.notAfter) {
		if rerr := j.Pub.Retire(ctx, []string{key}); rerr != nil {
			return Layer{}, errors.Join(ErrDeadline, rerr)
		}
		return Layer{}, ErrDeadline
	}
	return l, err
}

func (j *Job) Update(ctx context.Context, tree string, refGen int64) (Outcome, error) {
	return j.update(ctx, tree, refGen, nil)
}

func (j *Job) Repair(ctx context.Context, tree string, refGen int64, d Damage) (Outcome, error) {
	return j.update(ctx, tree, refGen, &d)
}

func (j *Job) update(ctx context.Context, tree string, refGen int64, d *Damage) (Outcome, error) {
	repair := d != nil
	var out Outcome
	lim := j.Limits.or()
	now, deadline := j.Now, j.Deadline
	if now == nil {
		now = time.Now
	}
	if deadline <= 0 {
		deadline = DefaultDeadline
	}
	start := now()
	win := window{now: now, notAfter: start.Add(deadline)}
	diff := j.Diff
	if diff == nil {
		diff = TreeDiff(j.Tree)
	}
	led := &ledger{charge: j.Build.Charge}
	defer led.release()
	st, err := j.Pub.Load(ctx, j.Ref)
	var corrupt *CorruptState
	if errors.As(err, &corrupt) {
		st, err = State{Generation: corrupt.Generation}, nil
	} else if err == nil && st.Generation > 0 && checkState(st, lim.MaxHidden) != nil {
		st = State{Generation: st.Generation}
		corrupt = &CorruptState{Generation: st.Generation}
	}
	if err != nil {
		return out, err
	}
	if repair && corrupt == nil && st.Generation != d.Generation && !slices.ContainsFunc(st.Layers, func(l Layer) bool { return slices.Contains(d.Keys, l.Key) }) {
		out.Superseded = true
		return out, nil
	}
	if st.Generation > 0 && corrupt == nil {
		if st.RefGen > refGen || st.RefGen == refGen && !repair {
			return out, nil
		}
	}
	if st.Generation > 0 && st.Tree == tree && !repair && corrupt == nil {
		st.RefGen = refGen
		if err := j.Pub.Swap(ctx, j.Ref, st.Generation, st, nil, win.notAfter); err != nil {
			return out, err
		}
		out.Published = true
		return out, nil
	}
	var changes []Change
	base := st.Generation == 0 || repair || corrupt != nil
	if !base {
		hidden := 0
		for _, l := range st.Layers[1:] {
			hidden += l.Names
			base = base || 2*l.ID.Size > st.Layers[0].ID.Size
		}
		if limit := min(lim.MaxDiff, lim.MaxHidden-hidden); limit <= 0 {
			base = true
		} else if !base {
			changes, err = diff(ctx, st.Tree, tree, limit, func(n int64) error {
				if n < 0 {
					led.give(-n)
					return nil
				}
				return led.take(n)
			})
			if errors.Is(err, ErrTooManyChanges) {
				base, err = true, nil
			}
			if err != nil {
				return out, err
			}
		}
	}
	next := State{RefGen: refGen, Tree: tree}
	var retired []string
	if !base {
		delta, err := j.delta(ctx, win, tree, changes, led)
		if err != nil {
			return out, err
		}
		next.Layers = append(slices.Clone(st.Layers), delta)
		deltas := next.Layers[1:]
		var bytes int64
		for _, d := range deltas {
			bytes += d.ID.Size
		}
		if len(deltas) >= lim.MergeAt || 8*bytes >= next.Layers[0].ID.Size {
			merged, err := j.merge(ctx, win, tree, deltas, led)
			if err != nil {
				return out, err
			}
			for _, d := range deltas {
				retired = append(retired, d.Key)
			}
			next.Layers = []Layer{next.Layers[0], merged}
			out.Merged = true
		}
		for _, d := range next.Layers[1:] {
			base = base || 2*d.ID.Size > next.Layers[0].ID.Size
		}
		if base {
			for _, d := range next.Layers[1:] {
				if !slices.Contains(retired, d.Key) {
					retired = append(retired, d.Key)
				}
			}
			out.Merged = false
		}
	}
	if base {
		docs, err := j.Tree.Files(ctx, tree)
		if err != nil {
			return out, err
		}
		l, err := j.layer(ctx, win, tree, docs, nil)
		if err != nil {
			return out, err
		}
		retired = append(retired, keysOf(st.Layers)...)
		next.Layers = []Layer{l}
		out.Base = true
	}
	if now().Sub(start) > deadline {
		return out, ErrDeadline
	}
	if err := checkState(next, lim.MaxHidden); err != nil {
		return out, err
	}
	if err := j.Pub.Swap(ctx, j.Ref, st.Generation, next, retired, win.notAfter); err != nil {
		return out, err
	}
	out.Published, out.Retired = true, retired
	return out, nil
}

func (j *Job) delta(ctx context.Context, win window, tree string, changes []Change, led *ledger) (Layer, error) {
	slices.SortFunc(changes, func(a, b Change) int { return strings.Compare(a.Path, b.Path) })
	if err := led.take(int64(len(changes)) * changeCost); err != nil {
		return Layer{}, err
	}
	docs := make([]search.Candidate, 0, len(changes))
	tombs := make([]string, 0, len(changes))
	for _, c := range changes {
		tombs = append(tombs, c.Path)
		if c.Cand != nil {
			docs = append(docs, *c.Cand)
		}
	}
	return j.layer(ctx, win, tree, &sliceStream{rest: docs}, tombs)
}

func (j *Job) merge(ctx context.Context, win window, tree string, deltas []Layer, led *ledger) (Layer, error) {
	decided := map[string]*search.Candidate{}
	if err := led.take(mtsx.MaxBlock); err != nil {
		return Layer{}, err
	}
	for i := len(deltas) - 1; i >= 0; i-- {
		r, err := open(ctx, j.Build.Store, deltas[i], led, nil)
		if err != nil {
			return Layer{}, err
		}
		decide := func(p string, c *search.Candidate) error {
			if _, ok := decided[p]; ok {
				return nil
			}
			if err := led.take(int64(len(p))*2 + 128); err != nil {
				return err
			}
			decided[p] = c
			return nil
		}
		for b := range r.DocBlocks() {
			docs, err := r.DocBlock(b)
			if err != nil {
				return Layer{}, err
			}
			for _, d := range docs {
				c := candidateOf(d)
				if err := decide(d.Path, &c); err != nil {
					return Layer{}, err
				}
			}
		}
		for b := range r.TombBlocks() {
			paths, err := r.TombBlock(b)
			if err != nil {
				return Layer{}, err
			}
			for _, p := range paths {
				if err := decide(p, nil); err != nil {
					return Layer{}, err
				}
			}
		}
	}
	if err := led.take(int64(len(decided)) * changeCost); err != nil {
		return Layer{}, err
	}
	tombs := make([]string, 0, len(decided))
	for p := range decided {
		tombs = append(tombs, p)
	}
	slices.Sort(tombs)
	docs := make([]search.Candidate, 0, len(tombs))
	for _, p := range tombs {
		if c := decided[p]; c != nil {
			docs = append(docs, *c)
		}
	}
	return j.layer(ctx, win, tree, &sliceStream{rest: docs}, tombs)
}

func keysOf(ls []Layer) []string {
	out := make([]string, len(ls))
	for i, l := range ls {
		out[i] = l.Key
	}
	return out
}

func blobHex(b [20]byte) string { return hex.EncodeToString(b[:]) }

func TreeDiff(t search.Tree) Differ {
	return func(ctx context.Context, from, to string, limit int, charge func(int64) error) (out []Change, err error) {
		var used int64
		take := func(n int64) error {
			if err := charge(n); err != nil {
				return err
			}
			used += n
			return nil
		}
		defer func() {
			if err != nil {
				_ = charge(-used)
			} else {
				_ = charge(-2 * search.WindowBytes)
			}
		}()
		if err := take(2 * search.WindowBytes); err != nil {
			return nil, err
		}
		a, err := t.Files(ctx, from)
		if err != nil {
			return nil, err
		}
		defer a.Close()
		b, err := t.Files(ctx, to)
		if err != nil {
			return nil, err
		}
		defer b.Close()
		pa, pb := &peeker{s: a}, &peeker{s: b}
		add := func(c Change) error {
			if err := take(changeCost + int64(len(c.Path))); err != nil {
				return err
			}
			out = append(out, c)
			return nil
		}
		for {
			ca, oka, err := pa.peek(ctx)
			if err != nil {
				return nil, err
			}
			cb, okb, err := pb.peek(ctx)
			if err != nil {
				return nil, err
			}
			switch {
			case !oka && !okb:
				return out, nil
			case okb && (!oka || cb.Path < ca.Path):
				c := cb
				err = add(Change{Path: cb.Path, Cand: &c})
				pb.take()
			case oka && (!okb || ca.Path < cb.Path):
				err = add(Change{Path: ca.Path})
				pa.take()
			default:
				if ca != cb {
					c := cb
					err = add(Change{Path: cb.Path, Cand: &c})
				}
				pa.take()
				pb.take()
			}
			if err != nil {
				return nil, err
			}
			if len(out) > limit {
				return nil, ErrTooManyChanges
			}
		}
	}
}

type peeker struct {
	s    search.Stream
	win  []search.Candidate
	done bool
}

func (p *peeker) peek(ctx context.Context) (search.Candidate, bool, error) {
	for len(p.win) == 0 && !p.done {
		w, err := p.s.Next(ctx)
		if err != nil {
			return search.Candidate{}, false, err
		}
		p.win, p.done = slices.Clone(w), len(w) == 0
	}
	if len(p.win) == 0 {
		return search.Candidate{}, false, nil
	}
	return p.win[0], true, nil
}

func (p *peeker) take() { p.win = p.win[1:] }

func candidateOf(d mtsx.Doc) search.Candidate {
	return search.Candidate{Entry: search.Entry{Path: d.Path, Blob: blobHex(d.Blob), Size: int64(d.Size)}, Unsearched: d.Unsearched}
}
