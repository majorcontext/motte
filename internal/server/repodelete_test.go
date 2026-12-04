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
	srv       *server.Server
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
// create or meta write of a kind holds. purges counts the PurgeRepo calls, and leaderEnd is closed when the land
// leader meets the tombstone at its next claim.
type delSwitches struct {
	failDeleteAt atomic.Int32
	deletes      atomic.Int32
	failPurge    atomic.Bool
	purges       atomic.Int32
	skew         atomic.Int64
	gate         atomic.Pointer[gate]
	swapGate     atomic.Pointer[gate]
	headsGate    atomic.Pointer[gate]
	landGate     atomic.Pointer[gate]
	claimGate    atomic.Pointer[gate]
	failList     atomic.Pointer[string]
	leaderEnd    atomic.Pointer[chan struct{}]
}

func holdAt(ctx context.Context, p *atomic.Pointer[gate]) error {
	if g := p.Load(); g != nil {
		return g.hold(ctx)
	}
	return nil
}

type delMeta struct {
	meta.Store
	sw *delSwitches
}

func (m delMeta) SwapRef(ctx context.Context, ws string, epoch uint64, repo, name string, expect int64, sha string) (meta.Ref, error) {
	if err := holdAt(ctx, &m.sw.swapGate); err != nil {
		return meta.Ref{}, err
	}
	return m.Store.SwapRef(ctx, ws, epoch, repo, name, expect, sha)
}

func (m delMeta) SwapOpHeads(ctx context.Context, ws string, epoch uint64, repo string, expect int64, heads []string) (meta.OpHeads, error) {
	if err := holdAt(ctx, &m.sw.headsGate); err != nil {
		return meta.OpHeads{}, err
	}
	return m.Store.SwapOpHeads(ctx, ws, epoch, repo, expect, heads)
}

func (m delMeta) Claim(ctx context.Context, id string, epoch uint64, owner, repo string) (meta.Workspace, error) {
	if err := holdAt(ctx, &m.sw.claimGate); err != nil {
		return meta.Workspace{}, err
	}
	return m.Store.Claim(ctx, id, epoch, owner, repo)
}

func (m delMeta) LandRef(ctx context.Context, mv meta.LandMove, owner string, now time.Time) (meta.Ref, error) {
	if err := holdAt(ctx, &m.sw.landGate); err != nil {
		return meta.Ref{}, err
	}
	return m.Store.LandRef(ctx, mv, owner, now)
}

func (m delMeta) AcquireLandLease(ctx context.Context, repo, ref, owner string, now, until time.Time) (time.Time, error) {
	got, err := m.Store.AcquireLandLease(ctx, repo, ref, owner, now, until)
	if errors.Is(err, meta.ErrRepoDeleted) {
		if end := m.sw.leaderEnd.Swap(nil); end != nil {
			close(*end)
		}
	}
	return got, err
}

func (m delMeta) PurgeRepo(ctx context.Context, repo string, limit int, after string) (meta.PurgeResult, error) {
	m.sw.purges.Add(1)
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

func (b delBucket) List(ctx context.Context, prefix, after string, limit int) ([]string, error) {
	if p := b.sw.failList.Load(); p != nil && prefix == *p {
		return nil, errors.New("bucket list stuck")
	}
	return b.Store.List(ctx, prefix, after, limit)
}

func (b delBucket) Create(ctx context.Context, key string, data []byte) (bool, error) {
	if err := holdAt(ctx, &b.sw.gate); err != nil {
		return false, err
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
	srv := server.New(server.Config{Meta: delMeta{db, sw}, Bucket: bkt, Verifier: verifier, Clock: clk, Compaction: server.CompactionConfig{Interval: sweepEvery, Grace: sweepGrace}, Now: func() time.Time { return time.Now().Add(time.Duration(sw.skew.Load())) }})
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
	s := &delShared{base: &env{Server: ts, Stack: testhook.Stack{Meta: db, Bucket: bkt, Verifier: verifier}, url: hs.URL, cp: ts.Operator, node: ts.Node}, srv: srv, clk: clk, sw: sw}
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

// holdOn arms a gate on p for the rest of the case.
func holdOn(t *testing.T, p *atomic.Pointer[gate]) *gate {
	g := &gate{entered: make(chan struct{}, 1), release: make(chan struct{})}
	p.Store(g)
	g.armed.Store(true)
	t.Cleanup(func() { p.Store(nil) })
	return g
}

func (r *delRig) mainRef() meta.Ref {
	ref, _ := r.Meta.Ref(r.t.Context(), r.text, "main")
	return ref
}

// assertUntouched checks that a writer that the tombstone overtook left no key, no event and no move of main.
func (r *delRig) assertUntouched(keys []string, events int, main meta.Ref) {
	if got := r.keys(); !slices.Equal(got, keys) {
		r.t.Errorf("keys after the held writer = %v, want %v", got, keys)
	}
	r.assertNoWrite(events, main)
}

func (r *delRig) assertNoWrite(events int, main meta.Ref) {
	if n := r.events()[r.text]; n != events {
		r.t.Errorf("events = %d, want %d", n, events)
	}
	if got := r.mainRef(); got != main {
		r.t.Errorf("main = %+v, want %+v", got, main)
	}
}

// assertNoNewKey checks that every key is one that existed before the held writer: the writer may also take the keys
// of the deleted repository.
func (r *delRig) assertNoNewKey(before []string) {
	for _, k := range r.keys() {
		if !slices.Contains(before, k) {
			r.t.Errorf("the held writer left the key %s", k)
		}
	}
}

func (s *delShared) removes(t *testing.T) {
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
}

func (s *delShared) failedBucketDelete(t *testing.T) {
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
}

func (s *delShared) stuckList(t *testing.T) {
	x, y := s.rig(t, "lx"), s.rig(t, "ly")
	before := x.keys()
	x.text = x.repo(true)
	xKeys := slices.DeleteFunc(x.keys(), func(k string) bool { return slices.Contains(before, k) })
	y.text = y.repo(true)
	const root = "repos/native/"
	xKeys = slices.DeleteFunc(xKeys, func(k string) bool { return !strings.HasPrefix(k, "repos/") })
	prefix := xKeys[0][:len(root)+strings.Index(xKeys[0][len(root):], "/")+1]
	s.sw.failList.Store(&prefix)
	defer s.sw.failList.Store(nil)
	x.deleteRoute(false)
	y.deleteRoute(false)
	x.pass(sweepEvery)
	for _, k := range x.keys() {
		if strings.HasPrefix(k, prefix) {
			continue
		}
		if strings.Contains(k, y.path) || strings.Contains(k, "ws-ly") {
			t.Errorf("key %s of the second repository is left while the first list is stuck", k)
		}
	}
	if got := len(x.keys()); got <= len(s.keep) {
		t.Fatalf("keys = %d with a stuck list, want the keys of the first repository left", got)
	}
	s.sw.failList.Store(nil)
	x.pass(sweepEvery)
	if got := x.keys(); !slices.Equal(got, s.keep) {
		t.Errorf("keys after the list recovered = %v, want %v", got, s.keep)
	}
	x.finish()
	y.deleteRoute(true)
}

func (s *delShared) failedPurge(t *testing.T) {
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
}

func (s *delShared) pagedPurge(t *testing.T) {
	r := s.rig(t, "pages")
	r.text = r.repo(true)
	server.SetSweepRows(s.srv, 1)
	defer server.SetSweepRows(s.srv, 0)
	r.deleteRoute(false)
	var pages int
	for range 100 {
		s.sw.purges.Store(0)
		r.pass(sweepEvery)
		n := int(s.sw.purges.Load())
		if n > 1 {
			t.Fatalf("one pass called PurgeRepo %d times, want at most 1", n)
		}
		pages += n
		if done, err := r.op.DeleteRepo(t.Context(), r.path); err != nil {
			t.Fatal(err)
		} else if done {
			break
		}
	}
	if pages < 3 {
		t.Errorf("the repository took %d pages, want more than the refs, workspaces and lands of one page", pages)
	}
	r.assertGone()
}

func (s *delShared) heldNodeWrites(t *testing.T) {
	r := s.rig(t, "node")
	r.text = r.repo(true)
	ctx := t.Context()
	node := r.Client(r.NodeGrant(t, r.ws, 1, r.text))
	writes := []struct {
		gate *atomic.Pointer[gate]
		do   func() error
	}{
		{&s.sw.swapGate, func() error { _, err := node.SwapRef(ctx, "n", 0, r.child); return err }},
		{&s.sw.headsGate, func() error { _, err := node.SwapOpHeads(ctx, 1, []string{delOp}); return err }},
		{&s.sw.gate, func() error { return node.PutOp(ctx, "operations", "fedcba9876543210", []byte("x")) }},
	}
	keys, events, main := r.keys(), r.events()[r.text], r.mainRef()
	results := make(chan error, len(writes))
	var gates []*gate
	for _, w := range writes {
		g := holdOn(t, w.gate)
		gates = append(gates, g)
		go func() { results <- w.do() }()
		<-g.entered
	}
	r.deleteRoute(false)
	for _, g := range gates {
		close(g.release)
	}
	for range writes {
		refuses(t, <-results, client.ErrUnauthorized, 401)
	}
	r.assertUntouched(keys, events, main)
	if _, err := r.Meta.Ref(ctx, r.text, "n"); !errors.Is(err, meta.ErrNotFound) {
		t.Errorf("ref n = %v, want ErrNotFound", err)
	}
	r.pass(sweepEvery)
	r.assertGone()
	r.finish()
}

func (s *delShared) overtakenClaim(t *testing.T) {
	r := s.rig(t, "claim")
	r.text = r.repo(true)
	ctx := t.Context()
	g := holdOn(t, &s.sw.claimGate)
	claimed := make(chan error, 1)
	go func() {
		_, err := r.op.Claim(ctx, "ws-overtaken", api.ClaimRequest{Epoch: 1, Owner: "o1", Repo: r.text})
		claimed <- err
	}()
	<-g.entered
	r.deleteRoute(false)
	close(g.release)
	refuses(t, <-claimed, client.ErrRepoForbidden, 403)
	r.pass(sweepEvery)
	r.assertGone()
	r.finish()
}

func (s *delShared) overtakenCreate(t *testing.T) {
	r := s.rig(t, "again")
	ctx := t.Context()
	g := holdOn(t, &s.sw.gate)
	first := make(chan error, 1)
	go func() {
		_, err := r.op.CreateRepoWithID(ctx, "id-again-repo", "w", "o1")
		first <- err
	}()
	<-g.entered
	s.sw.skew.Store(int64(time.Minute))
	defer s.sw.skew.Store(0)
	path, err := r.op.CreateRepoWithID(ctx, "id-again-repo", "w", "o1")
	if err != nil {
		t.Fatal(err)
	}
	r.path, r.text = path, "native:"+path
	r.deleteRoute(false)
	held := r.keys()
	close(g.release)
	refuses(t, <-first, client.ErrRepoDeleted, 410)
	for _, k := range r.keys() {
		if !slices.Contains(held, k) {
			t.Errorf("the overtaken create left the key %s", k)
		}
	}
	r.pass(sweepEvery)
	if got := r.keys(); !slices.Equal(got, r.keep) {
		t.Errorf("keys after the sweep = %v, want %v", got, r.keep)
	}
	r.finish()
}

func (s *delShared) heldPush(t *testing.T) {
	r := s.rig(t, "push")
	r.text = r.repo(true)
	var o objSet
	o.commit(map[string]string{"p": "push"}, "", "push", r.child)
	pack, idx, _ := gitpack.Build(o.objs)
	sum := sha256.Sum256(pack)
	keys, events, main := r.keys(), r.events()[r.text], r.mainRef()
	g := holdOn(t, &s.sw.gate)
	result := make(chan error, 1)
	go func() {
		result <- r.Client(r.ImportGrant(t, r.text)).ImportPack(t.Context(), hex.EncodeToString(sum[:]), idx, pack)
	}()
	<-g.entered
	r.deleteRoute(false)
	close(g.release)
	refuses(t, <-result, client.ErrNotFound, 404)
	r.assertUntouched(keys, events, main)
	r.pass(sweepEvery)
	r.assertGone()
	r.finish()
}

// heldLand returns the case of a land whose leader stops at p while the tombstone commits.
func (s *delShared) heldLand(name string, p *atomic.Pointer[gate]) func(*testing.T) {
	return func(t *testing.T) {
		r := s.rig(t, name)
		r.text = r.repo(true)
		ctx := t.Context()
		var o objSet
		head := o.commit(map[string]string{"h": "held"}, "", "held", r.main)
		o.upload(t, r.env, r.text)
		keys, events, main := r.keys(), r.events()[r.text], r.mainRef()
		g := holdOn(t, p)
		result := make(chan error, 1)
		go func() {
			_, err := r.Client(r.MergeGrant(t, r.text)).Land(ctx, r.text, api.LandRequest{ID: "land-held", Ref: "main", Base: r.main, Head: head})
			result <- err
		}()
		<-g.entered
		r.deleteRoute(false)
		r.releaseLeader(g)
		r.assertNoNewKey(keys)
		r.assertNoWrite(events, main)
		r.pass(sweepEvery)
		var ce *client.Error
		if err := <-result; !errors.As(err, &ce) || ce.Status != 404 && ce.Status != 504 {
			t.Errorf("held land = %v, want 404 or 504", err)
		}
		r.assertGone()
		r.finish()
	}
}

// releaseLeader lets the held leader go and returns when it has met the tombstone at its next claim.
func (r *delRig) releaseLeader(g *gate) {
	end := make(chan struct{})
	r.sw.leaderEnd.Store(&end)
	close(g.release)
	<-end
}

func TestRepoDelete(t *testing.T) {
	t.Parallel()
	s := newDelShared(t)
	t.Run("removes everything and finishes after the grace", s.removes)
	t.Run("continues after a failed bucket delete", s.failedBucketDelete)
	t.Run("continues with the next repository when a list is stuck", s.stuckList)
	t.Run("continues after a failed purge", s.failedPurge)
	t.Run("purges one page of rows for each pass", s.pagedPurge)
	t.Run("answers 401 to node writes held across the tombstone", s.heldNodeWrites)
	t.Run("answers 403 to a claim that a delete overtook", s.overtakenClaim)
	t.Run("answers 410 to a create that a delete overtook", s.overtakenCreate)
	t.Run("fails a push held across the tombstone", s.heldPush)
	t.Run("fails a land held at the objects", s.heldLand("land", &s.sw.gate))
	t.Run("fails a land held before the ref move", s.heldLand("between", &s.sw.landGate))
}
