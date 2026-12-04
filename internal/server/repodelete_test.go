package server_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/quartz"

	"github.com/majorcontext/motte/api"
	"github.com/majorcontext/motte/client"
	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/server"
	"github.com/majorcontext/motte/internal/testhook"
	"github.com/majorcontext/motte/meta"
	"github.com/majorcontext/motte/testserver"
)

const (
	sweepEvery = 30 * time.Second
	sweepGrace = 3 * sweepEvery
	delWS      = "ws-del"
	delOp      = "0123456789abcdef"
)

// delRig is a server on a mock clock that runs Sweep, with a repository to delete and a repository to keep.
type delRig struct {
	*env
	clk           *quartz.Mock
	op            *client.Client
	path, text    string
	otherText     string
	keep          []string
	main, child   string
	token, lonely string
}

// newDelRig starts the server. A grace above zero runs Sweep on a second replica with that grace, and a zero grace
// runs it on the server with the default grace.
func newDelRig(t *testing.T, f testserver.Faults, grace time.Duration) *delRig {
	t.Helper()
	ctx := t.Context()
	clk := quartz.NewMock(t)
	clk.Set(time.Now())
	trap := clk.Trap().NewTimer()
	defer trap.Close()
	opts := []testserver.Option{testserver.InMemory(), testserver.WithClock(clk), testserver.WithFaults(f)}
	if grace == 0 {
		opts = append(opts, testserver.WithSweep())
	}
	ts := testserver.Start(t, opts...)
	stack := testhook.Of(ts)
	if grace > 0 {
		replica := server.New(server.Config{Meta: stack.Meta, Bucket: stack.Bucket, Verifier: stack.Verifier, Clock: clk, Compaction: server.CompactionConfig{Interval: sweepEvery, Grace: grace}})
		sweep, stop := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() { replica.Sweep(sweep); close(done) }()
		t.Cleanup(func() { stop(); <-done; replica.Close() })
	}
	trap.MustWait(ctx).MustRelease(ctx)
	r := &delRig{env: &env{Server: ts, Stack: stack, t: t, url: ts.URL, cp: ts.Operator, node: ts.Node}, clk: clk}
	r.op = r.Client(r.operator())
	r.otherText = r.repo(false)
	r.keep, _ = r.Bucket.List(ctx, "", "", 1<<20)
	r.text = r.repo(true)
	return r
}

// repo creates a repository with a pack, a ref and a subscription. The repository to delete also gets the rest.
func (r *delRig) repo(target bool) string {
	r.t.Helper()
	ctx := r.t.Context()
	path, err := r.op.CreateRepoWithID(ctx, "id-"+strconv.FormatBool(target)+"-repo", "w", "o1")
	if err != nil {
		r.t.Fatal(err)
	}
	text := "native:" + path
	merge := r.Client(r.MergeGrant(r.t, text))
	main, err := merge.Ref(ctx, "main")
	if err != nil {
		r.t.Fatal(err)
	}
	var o objSet
	child := o.commit(map[string]string{"a": "1"}, "", "child", main.Commit)
	o.upload(r.t, r.env, text)
	if _, err := merge.SwapRef(ctx, "x", 0, child); err != nil {
		r.t.Fatal(err)
	}
	if _, err := r.op.CreateSubscription(ctx, api.CreateSubscriptionRequest{URL: "http://127.0.0.1:9/hook", Secret: secret, Repo: text}); err != nil {
		r.t.Fatal(err)
	}
	if !target {
		return text
	}
	r.path, r.main, r.child = path, main.Commit, child
	if _, err := merge.Land(ctx, text, api.LandRequest{ID: "land-done", Ref: "main", Base: main.Commit, Head: child}); err != nil {
		r.t.Fatal(err)
	}
	r.workspace(text)
	pending := meta.LandRequest{ID: "land-queued", Repo: text, Ref: "queued", Base: main.Commit, Head: child, Kind: meta.WriterMerge}
	if _, err := r.Meta.EnqueueLand(ctx, pending, r.clk.Now()); err != nil {
		r.t.Fatal(err)
	}
	r.tokens(ctx, text)
	if err := r.op.SetProtectedRefs(ctx, text, []string{"release/*"}); err != nil {
		r.t.Fatal(err)
	}
	return text
}

func (r *delRig) workspace(text string) {
	ctx := r.t.Context()
	if _, err := r.op.Claim(ctx, delWS, api.ClaimRequest{Epoch: 1, Owner: "o1", Repo: text}); err != nil {
		r.t.Fatal(err)
	}
	node := r.Client(r.NodeGrant(r.t, delWS, 1, text))
	if err := node.PutOp(ctx, "operations", delOp, []byte("op")); err != nil {
		r.t.Fatal(err)
	}
	if _, err := node.SwapOpHeads(ctx, 0, []string{delOp}); err != nil {
		r.t.Fatal(err)
	}
}

func (r *delRig) tokens(ctx context.Context, text string) {
	both, err := r.op.CreateUserToken(ctx, api.CreateUserTokenRequest{Principal: "u1", Scope: "read", Repos: []string{text, r.otherText}})
	if err != nil {
		r.t.Fatal(err)
	}
	only, err := r.op.CreateUserToken(ctx, api.CreateUserTokenRequest{Principal: "u2", Scope: "read", Repos: []string{text}})
	if err != nil {
		r.t.Fatal(err)
	}
	r.token, r.lonely = both.UserToken.ID, only.UserToken.ID
}

// pass advances the clock by d and returns when the sweep pass that d starts has ended.
func (r *delRig) pass(d time.Duration) {
	r.t.Helper()
	ctx := r.t.Context()
	trap := r.clk.Trap().NewTimer()
	defer trap.Close()
	r.clk.Advance(d)
	trap.MustWait(ctx).MustRelease(ctx)
}

func (r *delRig) deleteRoute(wantDone bool) {
	r.t.Helper()
	done, err := r.op.DeleteRepo(r.t.Context(), r.path)
	if err != nil || done != wantDone {
		r.t.Fatalf("delete route = %v, %v; want done %v", done, err, wantDone)
	}
}

func (r *delRig) keys() []string {
	r.t.Helper()
	keys, err := r.Bucket.List(r.t.Context(), "", "", 1<<20)
	if err != nil {
		r.t.Fatal(err)
	}
	return keys
}

func (r *delRig) events(text string) int {
	r.t.Helper()
	n := 0
	for p := range meta.Partitions {
		evs, err := r.Meta.Events(r.t.Context(), p, 0, 10000)
		if err != nil {
			r.t.Fatal(err)
		}
		for _, e := range evs {
			if e.Repo == text {
				n++
			}
		}
	}
	return n
}

// assertClosed checks the answers of every surface between the tombstone and the first pass.
func (r *delRig) assertClosed() {
	t, ctx := r.t, r.t.Context()
	read, merge, imp := r.Client(r.ReadGrant(t, r.text)), r.Client(r.MergeGrant(t, r.text)), r.Client(r.ImportGrant(t, r.text))
	node := r.Client(r.NodeGrant(t, delWS, 1, r.text))
	_, err := read.Object(ctx, r.child)
	refuses(t, err, client.ErrNotFound, 404)
	_, err = read.Refs(ctx)
	refuses(t, err, client.ErrNotFound, 404)
	_, err = read.File(ctx, r.text, r.child, "a")
	refuses(t, err, client.ErrNotFound, 404)
	_, err = merge.SwapRef(ctx, "y", 0, r.child)
	refuses(t, err, client.ErrNotFound, 404)
	_, err = merge.Land(ctx, r.text, api.LandRequest{Ref: "main", Base: r.main, Head: r.child})
	refuses(t, err, client.ErrNotFound, 404)
	_, err = imp.Has(ctx, []string{r.child})
	refuses(t, err, client.ErrNotFound, 404)
	_, err = node.OpHeads(ctx)
	refuses(t, err, client.ErrUnauthorized, 401)
	refuses(t, node.PutOp(ctx, "operations", "fedcba9876543210", []byte("x")), client.ErrUnauthorized, 401)
	_, err = r.op.Claim(ctx, "ws-new", api.ClaimRequest{Epoch: 1, Owner: "o1", Repo: r.text})
	refuses(t, err, client.ErrRepoForbidden, 403)
	_, err = r.op.Claim(ctx, delWS, api.ClaimRequest{Epoch: 2, Owner: "o1", Repo: r.text})
	refuses(t, err, client.ErrRepoForbidden, 403)
	refuses(t, r.op.Flush(ctx, delWS, api.FlushRequest{Epoch: 1, Generation: 1, Op: delOp, Snapshot: strings.Repeat("a", 40)}), client.ErrNotFound, 404)
	refuses(t, r.op.SetProtectedRefs(ctx, r.text, []string{"a"}), client.ErrNotFound, 404)
	_, err = r.op.CreateUserToken(ctx, api.CreateUserTokenRequest{Principal: "u3", Scope: "read", Repos: []string{r.text}})
	refuses(t, err, client.ErrNotFound, 404)
	_, err = r.op.CreateSubscription(ctx, api.CreateSubscriptionRequest{URL: "http://127.0.0.1:9/h", Secret: secret, Repo: r.text})
	refuses(t, err, client.ErrNotFound, 404)
	_, err = r.op.Repo(ctx, r.path)
	refuses(t, err, client.ErrNotFound, 404)
	_, err = r.op.CreateRepoWithID(ctx, "id-true-repo", "w", "o1")
	refuses(t, err, client.ErrRepoDeleted, 410)
	evs, _, err := r.op.Events(ctx, "", 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range evs {
		if e.Repo == r.text {
			t.Errorf("events route shows %+v of a deleted repository", e)
		}
	}
}

// assertGone checks that no key and no row of the repository is left but the scrubbed workspace and the tombstone,
// and that the other repository is whole.
func (r *delRig) assertGone() {
	t, ctx := r.t, r.t.Context()
	if got := r.keys(); !slices.Equal(got, r.keep) {
		t.Errorf("bucket keys = %v, want the keys of the other repository %v", got, r.keep)
	}
	if _, err := r.Meta.Repo(ctx, r.path); !errors.Is(err, meta.ErrRepoDeleted) {
		t.Errorf("Repo = %v, want ErrRepoDeleted", err)
	}
	if refs, _ := r.Meta.Refs(ctx, r.text); len(refs) != 0 {
		t.Errorf("refs left: %v", refs)
	}
	if pr, _ := r.Meta.ProtectedRefs(ctx, r.text); len(pr) != 0 {
		t.Errorf("protected refs left: %v", pr)
	}
	if _, err := r.Meta.Manifest(ctx, r.text); !errors.Is(err, meta.ErrNotFound) {
		t.Errorf("Manifest = %v, want ErrNotFound", err)
	}
	for _, id := range []string{"land-done", "land-queued"} {
		if _, err := r.Meta.LandItem(ctx, r.text, id); !errors.Is(err, meta.ErrNotFound) {
			t.Errorf("LandItem %s = %v, want ErrNotFound", id, err)
		}
	}
	if pend, _ := r.Meta.LandPending(ctx); len(pend) != 0 {
		t.Errorf("pending lands left: %v", pend)
	}
	if rows, _ := r.Meta.LandLogSince(ctx, r.text, "main", r.main, 10); len(rows) != 0 {
		t.Errorf("land log left: %v", rows)
	}
	if _, err := r.Meta.OpHeads(ctx, delWS); !errors.Is(err, meta.ErrNotFound) {
		t.Errorf("OpHeads = %v, want ErrNotFound", err)
	}
	if ws, _ := r.Meta.RepoWorkspaces(ctx, r.text, "", 10); !slices.Equal(ws, []string{delWS}) {
		t.Errorf("workspaces = %v, want the scrubbed %s", ws, delWS)
	}
	if n := r.events(r.text); n != 0 {
		t.Errorf("%d events left", n)
	}
	r.assertRest()
}

func (r *delRig) assertRest() {
	t, ctx := r.t, r.t.Context()
	subs, _ := r.Meta.Subscriptions(ctx)
	if len(subs) != 1 || subs[0].Repo != r.otherText {
		t.Errorf("subscriptions = %+v, want only that of the other repository", subs)
	}
	toks, _ := r.Meta.UserTokens(ctx)
	for _, tk := range toks {
		switch tk.ID {
		case r.token:
			if !slices.Equal(tk.Repos, []string{r.otherText}) || !tk.RevokedAt.IsZero() {
				t.Errorf("shared token = %+v, want only the other repository and no revoke", tk)
			}
		case r.lonely:
			if tk.RevokedAt.IsZero() {
				t.Errorf("token of the deleted repository only is not revoked: %+v", tk)
			}
		}
	}
	if refs, _ := r.Meta.Refs(ctx, r.otherText); len(refs) != 2 {
		t.Errorf("other repository refs = %v, want main and x", refs)
	}
	if n := r.events(r.otherText); n != 2 {
		t.Errorf("other repository events = %d, want 2", n)
	}
	if _, err := r.Meta.Repo(ctx, r.otherText[len("native:"):]); err != nil {
		t.Errorf("other repository: %v", err)
	}
}

func TestRepoDeleteRemovesEverythingAndFinishesAfterTheGrace(t *testing.T) {
	t.Parallel()
	r := newDelRig(t, testserver.Faults{}, sweepGrace)
	_, err := r.op.DeleteRepo(t.Context(), "nope")
	refuses(t, err, client.ErrNotFound, 404)
	r.deleteRoute(false)
	r.deleteRoute(false)
	r.assertClosed()
	dels, _ := r.Meta.RepoDeletions(t.Context())
	if len(dels) != 1 || dels[0].Repo != r.text || !dels[0].FinishedAt.IsZero() {
		t.Fatalf("tombstones = %+v, want one unfinished for %s", dels, r.text)
	}
	r.pass(sweepEvery)
	r.assertGone()
	r.deleteRoute(false)
	for range int(sweepGrace/sweepEvery) - 1 {
		r.pass(sweepEvery)
		r.deleteRoute(false)
	}
	r.pass(sweepEvery)
	r.deleteRoute(true)
	r.assertGone()
	if dels, _ := r.Meta.RepoDeletions(t.Context()); len(dels) != 0 {
		t.Errorf("unfinished tombstones after 204: %+v", dels)
	}
}

func TestRepoDeleteContinuesAfterAFailedStep(t *testing.T) {
	t.Parallel()
	var failDelete, failPurge atomic.Bool
	var deletes atomic.Int32
	faults := testserver.Faults{
		BucketDelete: func(context.Context, string) error {
			if failDelete.Load() && deletes.Add(1) == 3 {
				return errors.New("bucket down")
			}
			return nil
		},
		PurgeRepo: func(context.Context) error {
			if failPurge.CompareAndSwap(true, false) {
				return errors.New("database down")
			}
			return nil
		},
	}
	t.Run("bucket delete", func(t *testing.T) {
		r := newDelRig(t, faults, 0)
		failDelete.Store(true)
		r.deleteRoute(false)
		r.pass(sweepEvery)
		if len(r.keys()) <= len(r.keep) {
			t.Fatal("the failed delete left no key of the repository")
		}
		r.pass(sweepEvery)
		r.assertGone()
	})
	t.Run("purge", func(t *testing.T) {
		failDelete.Store(false)
		r := newDelRig(t, faults, 0)
		failPurge.Store(true)
		r.deleteRoute(false)
		r.pass(sweepEvery)
		if refs, _ := r.Meta.Refs(t.Context(), r.text); len(refs) == 0 {
			t.Fatal("the failed purge removed the refs")
		}
		r.pass(sweepEvery)
		r.assertGone()
	})
}

// gate holds the first bucket create after arm until release.
type gate struct {
	armed            atomic.Bool
	entered, release chan struct{}
}

func (g *gate) hold(ctx context.Context, _ string) error {
	if !g.armed.CompareAndSwap(true, false) {
		return nil
	}
	g.entered <- struct{}{}
	select {
	case <-g.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestRepoDeleteFailsAWriterHeldAcrossTheTombstone(t *testing.T) {
	t.Parallel()
	writers := map[string]func(r *delRig) func() error{
		"push": func(r *delRig) func() error {
			var o objSet
			o.commit(map[string]string{"p": "push"}, "", "push", r.child)
			pack, idx, _ := gitpack.Build(o.objs)
			sum := sha256.Sum256(pack)
			return func() error {
				return r.Client(r.ImportGrant(r.t, r.text)).ImportPack(r.t.Context(), hex.EncodeToString(sum[:]), idx, pack)
			}
		},
		"land": func(r *delRig) func() error {
			var o objSet
			held := o.commit(map[string]string{"h": "held"}, "", "held", r.main)
			o.upload(r.t, r.env, r.text)
			return func() error {
				_, err := r.Client(r.MergeGrant(r.t, r.text)).Land(r.t.Context(), r.text, api.LandRequest{ID: "land-held", Ref: "main", Base: r.main, Head: held})
				return err
			}
		},
	}
	for name, prepare := range writers {
		sweepFirst := name == "land"
		t.Run(name, func(t *testing.T) {
			g := &gate{entered: make(chan struct{}, 1), release: make(chan struct{})}
			r := newDelRig(t, testserver.Faults{BucketCreate: g.hold}, 0)
			write := prepare(r)
			keys, events := r.keys(), r.events(r.text)
			main, _ := r.Meta.Ref(t.Context(), r.text, "main")
			g.armed.Store(true)
			result := make(chan error, 1)
			go func() { result <- write() }()
			<-g.entered
			r.deleteRoute(false)
			close(g.release)
			if sweepFirst {
				r.pass(sweepEvery)
			}
			refuses(t, <-result, client.ErrNotFound, 404)
			if !sweepFirst {
				if got := r.keys(); !slices.Equal(got, keys) {
					t.Errorf("keys after the held writer = %v, want %v", got, keys)
				}
				if n := r.events(r.text); n != events {
					t.Errorf("events = %d, want %d", n, events)
				}
				if got, err := r.Meta.Ref(t.Context(), r.text, "main"); err != nil || got != main {
					t.Errorf("main = %+v, %v, want %+v", got, err, main)
				}
				r.pass(sweepEvery)
			}
			r.assertGone()
		})
	}
}
