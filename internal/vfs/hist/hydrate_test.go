package hist

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"go.majorcontext.com/motte/internal/gitpack"
)

type fakeSource struct {
	answers []Answer
	err     error
	since   []*gitpack.SHA
}

func (f *fakeSource) HistoryPack(_ context.Context, _ gitpack.SHA, _ int, since *gitpack.SHA, _ int64) (Answer, error) {
	f.since = append(f.since, since)
	if f.err != nil {
		return Answer{}, f.err
	}
	a := f.answers[0]
	f.answers = f.answers[1:]
	return a, nil
}

func answerOf(c chain) Answer {
	return Answer{Window: c.window, SinceFound: true, Complete: true, Packs: [][]byte{c.pack}}
}

func TestASecondHydrateOfAHeldCommitMakesNoRequest(t *testing.T) {
	t.Parallel()
	d, c := open(t, 1<<20), makeChain("a", 4)
	src := &fakeSource{answers: []Answer{answerOf(c)}}
	for i, want := range []bool{true, false} {
		res, err := d.Hydrate(t.Context(), src, c.window[0], 200)
		if err != nil || res.Requested != want {
			t.Fatalf("hydrate %d: requested %v, err %v, want requested %v", i, res.Requested, err, want)
		}
	}
	if len(src.since) != 1 {
		t.Errorf("two hydrates of one commit made %d requests, want 1", len(src.since))
	}
}

func TestAHydrateOfANewerCommitAsksFromTheNewestHeldCommit(t *testing.T) {
	t.Parallel()
	d := open(t, 1<<20)
	old := makeChain("a", 3)
	publish(t, d, old)
	newer := newerThan(old, "n")
	src := &fakeSource{answers: []Answer{answerOf(newer.only)}}
	if _, err := d.Hydrate(t.Context(), src, newer.tip, 200); err != nil {
		t.Fatal(err)
	}
	if len(src.since) != 1 || src.since[0] == nil || *src.since[0] != old.window[0] {
		t.Errorf("since = %v, want the newest held commit %s", src.since, old.window[0])
	}
	if got, ok := d.Walk(newer.tip, 100); !ok || len(got) != 4 {
		t.Errorf("Walk across the two ranges = %d commits, %v, want 4", len(got), ok)
	}
}

type next struct {
	only chain
	tip  gitpack.SHA
}

func newerThan(old chain, tag string) next {
	blob := gitpack.Object{Type: gitpack.Blob, Data: []byte(tag + " blob")}
	tree := gitpack.Object{Type: gitpack.Tree, Data: append([]byte("100644 f\x00"), func() []byte { s := gitpack.Hash(gitpack.Blob, blob.Data); return s[:] }()...)}
	body := "tree " + gitpack.Hash(gitpack.Tree, tree.Data).String() + "\nparent " + old.window[0].String() + "\n\nmsg " + tag + "\n"
	commit := gitpack.Object{Type: gitpack.Commit, Data: []byte(body)}
	pack, _, _ := gitpack.Build([]gitpack.Object{blob, tree, commit})
	tip := gitpack.Hash(gitpack.Commit, commit.Data)
	return next{chain{window: []gitpack.SHA{tip}, pack: pack}, tip}
}

func TestAnAnswerThatFailsItsChecksIsFetchedOnceMoreWithoutSince(t *testing.T) {
	t.Parallel()
	d, c, other := open(t, 1<<20), makeChain("a", 3), makeChain("b", 3)
	bad := Answer{Window: c.window[:1], SinceFound: true, Complete: true, Packs: [][]byte{c.pack}}
	src := &fakeSource{answers: []Answer{bad, answerOf(c)}}
	if _, err := d.Hydrate(t.Context(), src, c.window[0], 200); err != nil {
		t.Fatal(err)
	}
	if len(src.since) != 2 || src.since[1] != nil || !d.Holds(c.window[0]) {
		t.Errorf("requests %v, held %v", src.since, d.Holds(c.window[0]))
	}
	src = &fakeSource{answers: []Answer{{Window: other.window[:1], Packs: [][]byte{other.pack}}, {Window: other.window[:1], Packs: [][]byte{other.pack}}}}
	if _, err := d.Hydrate(t.Context(), src, other.window[0], 200); !errors.Is(err, ErrBad) || len(src.since) != 2 || d.Stats.FetchFailures.Load() != 1 {
		t.Errorf("a second bad answer: err %v after %d requests, failures %d", err, len(src.since), d.Stats.FetchFailures.Load())
	}
}

func TestAFailedRequestLeavesNothingAndIsCounted(t *testing.T) {
	t.Parallel()
	d, c := open(t, 1<<20), makeChain("a", 3)
	fail := errors.New("reset")
	src := &fakeSource{err: fail}
	if _, err := d.Hydrate(t.Context(), src, c.window[0], 200); !errors.Is(err, fail) || d.Bytes() != 0 || d.Stats.FetchFailures.Load() != 1 {
		t.Errorf("err %v, bytes %d, failures %d", err, d.Bytes(), d.Stats.FetchFailures.Load())
	}
}

func TestAServiceWithoutTheRouteIsAskedAgainOnlyAfterTheWait(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		d, c := open(t, 1<<20), makeChain("a", 3)
		src := &fakeSource{err: ErrUnsupported}
		for i, want := range []int{1, 1, 2} {
			if i == 2 {
				time.Sleep(unsupportedWait)
			}
			if _, err := d.Hydrate(t.Context(), src, c.window[0], 200); !errors.Is(err, ErrUnsupported) || len(src.since) != want {
				t.Fatalf("hydrate %d: err %v after %d requests, want ErrUnsupported after %d", i, err, len(src.since), want)
			}
		}
		if f, r, u := d.Stats.FetchFailures.Load(), d.Stats.Requests.Load(), d.Stats.Unsupported.Load(); f != 0 || r != 2 || u != 2 {
			t.Errorf("fetch failures %d, requests %d, unsupported %d, want 0, 2 and 2", f, r, u)
		}
	})
}

func TestABusyServiceIsAskedOnceMoreAndThenGivenUp(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		d, c := open(t, 1<<20), makeChain("a", 3)
		src := &busyThenSource{answer: answerOf(c), busy: 1}
		if _, err := d.Hydrate(t.Context(), src, c.window[0], 200); err != nil || src.calls != 2 {
			t.Errorf("one busy answer: err %v after %d requests, want success after 2", err, src.calls)
		}
		d2, other := open(t, 1<<20), makeChain("b", 3)
		src = &busyThenSource{answer: answerOf(other), busy: 5}
		if _, err := d2.Hydrate(t.Context(), src, other.window[0], 200); !errors.Is(err, ErrBusy) || src.calls != 2 {
			t.Errorf("busy answers: err %v after %d requests, want ErrBusy after 2", err, src.calls)
		}
	})
}

type busyThenSource struct {
	answer Answer
	busy   int
	calls  int
}

func (b *busyThenSource) HistoryPack(context.Context, gitpack.SHA, int, *gitpack.SHA, int64) (Answer, error) {
	b.calls++
	if b.calls <= b.busy {
		return Answer{}, ErrBusy
	}
	return b.answer, nil
}

func TestAnAnswerForAnotherCommitIsNotPublished(t *testing.T) {
	t.Parallel()
	d, c, other := open(t, 1<<20), makeChain("a", 3), makeChain("b", 3)
	src := &fakeSource{answers: []Answer{answerOf(other), {Window: nil, SinceFound: true}}}
	if _, err := d.Hydrate(t.Context(), src, c.window[0], 200); !errors.Is(err, ErrBad) || d.Bytes() != 0 {
		t.Errorf("err %v, bytes %d, want ErrBad and nothing published", err, d.Bytes())
	}
}

type stuckSource struct{ in, release chan struct{} }

func (s *stuckSource) HistoryPack(ctx context.Context, _ gitpack.SHA, _ int, _ *gitpack.SHA, _ int64) (Answer, error) {
	s.in <- struct{}{}
	select {
	case <-s.release:
	case <-ctx.Done():
	}
	return Answer{}, ctx.Err()
}

func TestACancelledHydrateLeavesAtOnceWhileAnotherRequestRunsAndIsNotAFailure(t *testing.T) {
	t.Parallel()
	d, c := open(t, 1<<20), makeChain("a", 3)
	src := &stuckSource{in: make(chan struct{}, 1), release: make(chan struct{})}
	first := make(chan error, 1)
	go func() { _, err := d.Hydrate(t.Context(), src, c.window[0], 200); first <- err }()
	<-src.in
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := d.Hydrate(ctx, src, c.window[0], 200); !errors.Is(err, context.Canceled) {
		t.Fatalf("a cancelled second hydrate gave %v, want context.Canceled", err)
	}
	close(src.release)
	<-first
	other := open(t, 1<<20)
	cctx, ccancel := context.WithCancel(t.Context())
	ccancel()
	if _, err := other.Hydrate(cctx, &fakeSource{err: ErrBusy}, c.window[0], 200); !errors.Is(err, context.Canceled) || other.Stats.FetchFailures.Load() != 0 {
		t.Errorf("a cancelled hydrate: err %v, failures %d, want context.Canceled and none", err, other.Stats.FetchFailures.Load())
	}
}
