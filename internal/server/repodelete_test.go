package server_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/quartz"

	"github.com/majorcontext/motte/api"
	"github.com/majorcontext/motte/client"
	"github.com/majorcontext/motte/grant"
	"github.com/majorcontext/motte/internal/bucket"
	"github.com/majorcontext/motte/internal/bucket/mem"
	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/server"
	"github.com/majorcontext/motte/internal/testhook"
	"github.com/majorcontext/motte/meta"
	"github.com/majorcontext/motte/meta/sqlite"
	"github.com/majorcontext/motte/signing"
	"github.com/majorcontext/motte/testserver"
)

const (
	sweepEvery = 30 * time.Second
	sweepGrace = 3 * sweepEvery
	delOp      = "0123456789abcdef"
)

// delShared is the one server that every case of the delete test runs on.
type delShared struct {
	base      *env
	clk       *quartz.Mock
	sw        *delSwitches
	otherText string
	keep      []string
}

// delRig is one repository to delete on the shared server, beside a repository to keep.
type delRig struct {
	*env
	*delShared
	op            *client.Client
	id, ws        string
	path, text    string
	main, child   string
	token, lonely string
}

// delSwitches are the faults that a case arms: the nth bucket delete fails, the next purge fails, and the next bucket
// create holds.
type delSwitches struct {
	failDeleteAt atomic.Int32
	deletes      atomic.Int32
	failPurge    atomic.Bool
	gate         atomic.Pointer[gate]
}

type delMeta struct {
	meta.Store
	sw *delSwitches
}

func (m delMeta) PurgeRepo(ctx context.Context, repo string, limit int, after string) (meta.PurgeResult, error) {
	if m.sw.failPurge.CompareAndSwap(true, false) {
		return meta.PurgeResult{}, errors.New("database down")
	}
	return m.Store.PurgeRepo(ctx, repo, limit, after)
}

type delBucket struct {
	bucket.Store
	sw *delSwitches
}

func (b delBucket) Unwrap() bucket.Store { return b.Store }

func (b delBucket) Delete(ctx context.Context, key, version string) error {
	if n := b.sw.failDeleteAt.Load(); n > 0 && b.sw.deletes.Add(1) == n {
		return errors.New("bucket down")
	}
	return b.Store.Delete(ctx, key, version)
}

func (b delBucket) Create(ctx context.Context, key string, data []byte) (bool, error) {
	if g := b.sw.gate.Load(); g != nil {
		if err := g.hold(ctx); err != nil {
			return false, err
		}
	}
	return b.Store.Create(ctx, key, data)
}

// newDelShared starts the server and its sweep on a mock clock, with a repository to keep.
func newDelShared(t *testing.T) *delShared {
	t.Helper()
	ctx := t.Context()
	db, err := sqlite.Open(ctx, sqlite.Memory)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	cpKey, err := signing.Generate()
	if err != nil {
		t.Fatal(err)
	}
	nodeKey, err := signing.Generate()
	if err != nil {
		t.Fatal(err)
	}
	verifier := grant.NewVerifier(
		grant.Key{Kid: "cp", Public: cpKey.Public(), Scopes: []grant.Scope{grant.ScopeNode, grant.ScopeRead, grant.ScopeWrite, grant.ScopeImport, grant.ScopeOperator, grant.ScopeMerge}},
		grant.Key{Kid: "node", Public: nodeKey.Public(), Scopes: []grant.Scope{grant.ScopeNode}})
	sw := &delSwitches{}
	clk := quartz.NewMock(t)
	clk.Set(time.Now())
	bkt := bucket.Store(delBucket{mem.New(), sw})
	srv := server.New(server.Config{Meta: delMeta{db, sw}, Bucket: bkt, Verifier: verifier, Clock: clk, Compaction: server.CompactionConfig{Interval: sweepEvery, Grace: sweepGrace}})
	hs := httptest.NewServer(srv.Handler())
	sweep, stop := context.WithCancel(context.Background())
	done := make(chan struct{})
	t.Cleanup(func() { hs.Close(); srv.Close() })
	t.Cleanup(func() { stop(); <-done })
	trap := clk.Trap().NewTimer()
	defer trap.Close()
	go func() { srv.Sweep(sweep); close(done) }()
	trap.MustWait(ctx).MustRelease(ctx)
	ts := &testserver.Server{URL: hs.URL, Operator: grant.Signer{Kid: "cp", Key: cpKey}, Node: grant.Signer{Kid: "node", Key: nodeKey}, Expire: time.Now().Add(time.Hour)}
	s := &delShared{base: &env{Server: ts, Stack: testhook.Stack{Meta: db, Bucket: bkt, Verifier: verifier}, url: hs.URL, cp: ts.Operator, node: ts.Node}, clk: clk, sw: sw}
	keeper := s.rig(t, "keep")
	s.otherText = keeper.repo(false)
	s.keep, _ = bkt.List(ctx, "", "", 1<<20)
	return s
}

// rig returns a repository to delete on the shared server, as seen by t.
func (s *delShared) rig(t *testing.T, id string) *delRig {
	t.Helper()
	e := *s.base
	e.t = t
	r := &delRig{env: &e, delShared: s, id: id, ws: "ws-" + id}
	r.op = r.Client(r.operator())
	return r
}

// repo creates a repository with a pack, a ref and a subscription. The repository to delete also gets the rest.
func (r *delRig) repo(target bool) string {
	r.t.Helper()
	ctx := r.t.Context()
	path, err := r.op.CreateRepoWithID(ctx, "id-"+r.id+"-repo", "w", "o1")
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
	if _, err := r.op.Claim(ctx, r.ws, api.ClaimRequest{Epoch: 1, Owner: "o1", Repo: text}); err != nil {
		r.t.Fatal(err)
	}
	node := r.Client(r.NodeGrant(r.t, r.ws, 1, text))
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

func (r *delRig) events() map[string]int {
	r.t.Helper()
	n := map[string]int{}
	for p := range meta.Partitions {
		evs, err := r.Meta.Events(r.t.Context(), p, 0, 10000)
		if err != nil {
			r.t.Fatal(err)
		}
		for _, e := range evs {
			n[e.Repo]++
		}
	}
	return n
}

// assertClosed checks the answers of every surface between the tombstone and the first pass.
func (r *delRig) assertClosed() {
	t, ctx := r.t, r.t.Context()
	read, merge, imp := r.Client(r.ReadGrant(t, r.text)), r.Client(r.MergeGrant(t, r.text)), r.Client(r.ImportGrant(t, r.text))
	node := r.Client(r.NodeGrant(t, r.ws, 1, r.text))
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
	_, err = r.op.Claim(ctx, r.ws, api.ClaimRequest{Epoch: 2, Owner: "o1", Repo: r.text})
	refuses(t, err, client.ErrRepoForbidden, 403)
	refuses(t, r.op.Flush(ctx, r.ws, api.FlushRequest{Epoch: 1, Generation: 1, Op: delOp, Snapshot: strings.Repeat("a", 40)}), client.ErrNotFound, 404)
	refuses(t, r.op.SetProtectedRefs(ctx, r.text, []string{"a"}), client.ErrNotFound, 404)
	_, err = r.op.CreateUserToken(ctx, api.CreateUserTokenRequest{Principal: "u3", Scope: "read", Repos: []string{r.text}})
	refuses(t, err, client.ErrNotFound, 404)
	_, err = r.op.CreateSubscription(ctx, api.CreateSubscriptionRequest{URL: "http://127.0.0.1:9/h", Secret: secret, Repo: r.text})
	refuses(t, err, client.ErrNotFound, 404)
	_, err = r.op.Repo(ctx, r.path)
	refuses(t, err, client.ErrNotFound, 404)
	_, err = r.op.CreateRepoWithID(ctx, "id-"+r.id+"-repo", "w", "o1")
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
	if _, err := r.Meta.OpHeads(ctx, r.ws); !errors.Is(err, meta.ErrNotFound) {
		t.Errorf("OpHeads = %v, want ErrNotFound", err)
	}
	if ws, _ := r.Meta.RepoWorkspaces(ctx, r.text, "", 10); !slices.Equal(ws, []string{r.ws}) {
		t.Errorf("workspaces = %v, want the scrubbed %s", ws, r.ws)
	}
	n := r.events()
	if n[r.text] != 0 {
		t.Errorf("%d events left", n[r.text])
	}
	r.assertRest(n)
}

func (r *delRig) assertRest(events map[string]int) {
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
	if n := events[r.otherText]; n != 2 {
		t.Errorf("other repository events = %d, want 2", n)
	}
	if _, err := r.Meta.Repo(ctx, r.otherText[len("native:"):]); err != nil {
		t.Errorf("other repository: %v", err)
	}
}

// finish passes the sweep until the delete is done.
func (r *delRig) finish() {
	r.t.Helper()
	for range int(sweepGrace/sweepEvery) + 1 {
		r.pass(sweepEvery)
	}
	r.deleteRoute(true)
}

// gate holds the first bucket create after it is set until release.
type gate struct {
	armed            atomic.Bool
	entered, release chan struct{}
}

func (g *gate) hold(ctx context.Context) error {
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

func TestRepoDelete(t *testing.T) {
	t.Parallel()
	s := newDelShared(t)
	t.Run("removes everything and finishes after the grace", func(t *testing.T) {
		r := s.rig(t, "main")
		r.text = r.repo(true)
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
	})
	t.Run("continues after a failed bucket delete", func(t *testing.T) {
		r := s.rig(t, "bucket")
		r.text = r.repo(true)
		s.sw.deletes.Store(0)
		s.sw.failDeleteAt.Store(3)
		defer s.sw.failDeleteAt.Store(0)
		r.deleteRoute(false)
		r.pass(sweepEvery)
		if len(r.keys()) <= len(r.keep) {
			t.Fatal("the failed delete left no key of the repository")
		}
		r.pass(sweepEvery)
		r.assertGone()
		r.finish()
	})
	t.Run("continues after a failed purge", func(t *testing.T) {
		r := s.rig(t, "purge")
		r.text = r.repo(true)
		s.sw.failPurge.Store(true)
		r.deleteRoute(false)
		r.pass(sweepEvery)
		if refs, _ := r.Meta.Refs(t.Context(), r.text); len(refs) == 0 {
			t.Fatal("the failed purge removed the refs")
		}
		r.pass(sweepEvery)
		r.assertGone()
		r.finish()
	})
	writers := []struct {
		name       string
		sweepFirst bool
		prepare    func(r *delRig) func() error
	}{
		{"push", false, func(r *delRig) func() error {
			var o objSet
			o.commit(map[string]string{"p": "push"}, "", "push", r.child)
			pack, idx, _ := gitpack.Build(o.objs)
			sum := sha256.Sum256(pack)
			return func() error {
				return r.Client(r.ImportGrant(r.t, r.text)).ImportPack(r.t.Context(), hex.EncodeToString(sum[:]), idx, pack)
			}
		}},
		{"land", true, func(r *delRig) func() error {
			var o objSet
			held := o.commit(map[string]string{"h": "held"}, "", "held", r.main)
			o.upload(r.t, r.env, r.text)
			return func() error {
				_, err := r.Client(r.MergeGrant(r.t, r.text)).Land(r.t.Context(), r.text, api.LandRequest{ID: "land-held", Ref: "main", Base: r.main, Head: held})
				return err
			}
		}},
	}
	for _, w := range writers {
		t.Run("fails a "+w.name+" held across the tombstone", func(t *testing.T) {
			r := s.rig(t, w.name)
			r.text = r.repo(true)
			g := &gate{entered: make(chan struct{}, 1), release: make(chan struct{})}
			write := w.prepare(r)
			keys, events := r.keys(), r.events()[r.text]
			main, _ := r.Meta.Ref(t.Context(), r.text, "main")
			s.sw.gate.Store(g)
			defer s.sw.gate.Store(nil)
			g.armed.Store(true)
			result := make(chan error, 1)
			go func() { result <- write() }()
			<-g.entered
			r.deleteRoute(false)
			close(g.release)
			if w.sweepFirst {
				r.pass(sweepEvery)
			}
			refuses(t, <-result, client.ErrNotFound, 404)
			if !w.sweepFirst {
				if got := r.keys(); !slices.Equal(got, keys) {
					t.Errorf("keys after the held writer = %v, want %v", got, keys)
				}
				if n := r.events()[r.text]; n != events {
					t.Errorf("events = %d, want %d", n, events)
				}
				if got, err := r.Meta.Ref(t.Context(), r.text, "main"); err != nil || got != main {
					t.Errorf("main = %+v, %v, want %+v", got, err, main)
				}
				r.pass(sweepEvery)
			}
			r.assertGone()
			r.finish()
		})
	}
}
