package server_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/meta/smallstore"
	"go.majorcontext.com/motte/internal/server"
	mstore "go.majorcontext.com/motte/internal/store"
	"go.majorcontext.com/motte/meta"
	"go.majorcontext.com/motte/testserver"
)

type drainEnv struct {
	*env
	down atomic.Bool
	gone atomic.Bool
	hold atomic.Pointer[func(context.Context) error]
	tok  string
}

func newDrainEnv(t *testing.T, opts ...testserver.Option) *drainEnv {
	t.Helper()
	d := &drainEnv{}
	faults := testserver.Faults{BucketGet: func(context.Context, string) error {
		if d.gone.Load() {
			return fmt.Errorf("pack unreadable: %w", mstore.ErrNotFound)
		}
		return nil
	}, BucketCreate: func(ctx context.Context, _ string) error {
		if d.down.Load() {
			return errors.New("bucket down")
		}
		if h := d.hold.Load(); h != nil {
			return (*h)(ctx)
		}
		return nil
	}}
	opts = append([]testserver.Option{testserver.WithPostgres(""), testserver.WithSmallCommit(), testserver.WithFaults(faults)}, opts...)
	ts := testserver.Start(t, opts...)
	d.env = newEnvOn(t, func(testing.TB) *testserver.Server { return ts })
	d.want(d.claim("ws1", 1, repoText), 200, "")
	d.tok = d.nodeGrant("ws1", 1)
	return d
}

func (d *drainEnv) pending(t *testing.T) int64 {
	t.Helper()
	m, err := d.Meta.Manifest(context.Background(), repoText)
	if err != nil {
		t.Fatal(err)
	}
	return m.Pending
}

func (d *drainEnv) inline(t *testing.T, id string, expect int64, parent gitpack.SHA, op string) gitpack.SHA {
	t.Helper()
	c := &smallChain{}
	blob := c.git(gitpack.Blob, []byte("edit "+id+"\n"))
	tree := c.git(gitpack.Tree, treeOf("f", blob))
	commit := c.git(gitpack.Commit, commitOf(tree, parent, id))
	c.op("operations", op, []byte("operation-"+id))
	d.want(d.call(http.MethodPost, "/v1/vcs/commit-small", d.tok, c.request(id, 1, expect, op)), 200, "")
	return commit
}

func TestARefSwapPacksTheInlineBodiesFirst(t *testing.T) {
	t.Parallel()
	d := newDrainEnv(t)
	_, _, base := seedBase(t, d.env, d.tok)
	commit := d.inline(t, "c1", 0, base, opOne)
	if n := d.pending(t); n != 1 {
		t.Fatalf("pending = %d before the swap, want 1", n)
	}
	cl := d.Client(d.tok)
	if _, err := cl.SwapRef(context.Background(), "main", 0, commit.String()); err != nil {
		t.Fatal(err)
	}
	if n := d.pending(t); n != 0 {
		t.Fatalf("pending = %d after the swap, want 0: the ref moved before the bodies were packed", n)
	}
	if got, err := cl.Op(context.Background(), "operations", opOne); err != nil || string(got) != "operation-c1" {
		t.Fatalf("op = %q, %v", got, err)
	}
	if has, err := cl.Has(context.Background(), []string{commit.String()}); err != nil || !has[0] {
		t.Fatalf("has = %v, %v", has, err)
	}
}

func TestARefWriteCancelsAHintInsideItsDrainTakesTheSlotAndRetiresTheBodiesOnce(t *testing.T) {
	t.Parallel()
	d := newDrainEnv(t)
	commit := d.inline(t, "c1", 0, gitpack.SHA{}, opOne)
	entered, canceled := make(chan struct{}), make(chan struct{})
	var first sync.Once
	hold := func(ctx context.Context) error {
		held := false
		first.Do(func() { held = true })
		if !held {
			return nil
		}
		close(entered)
		<-ctx.Done()
		close(canceled)
		return ctx.Err()
	}
	d.hold.Store(&hold)
	hinted := make(chan reply, 1)
	go func() { hinted <- d.call(http.MethodPost, "/v1/vcs/drain", d.tok, nil) }()
	<-entered
	d.want(d.call(http.MethodPost, "/v1/vcs/drain", d.tok, nil), http.StatusNoContent, "")
	if _, err := d.Client(d.tok).SwapRef(context.Background(), "main", 0, commit.String()); err != nil {
		t.Fatal(err)
	}
	<-canceled
	d.want(<-hinted, http.StatusNoContent, "")
	if n := d.pending(t); n != 0 {
		t.Fatalf("pending = %d after the ref write, want 0", n)
	}
	if got, err := d.Client(d.tok).Op(context.Background(), "operations", opOne); err != nil || string(got) != "operation-c1" {
		t.Fatalf("op = %q, %v", got, err)
	}
}

func TestASmallCommitOfHeadsAloneMovesTheHeadsAndDrains(t *testing.T) {
	t.Parallel()
	for name, opts := range map[string][]testserver.Option{
		"postgres": {testserver.WithPostgres(""), testserver.WithSmallCommit()},
		"sqlite":   {testserver.WithSmallCommit()},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ts := testserver.Start(t, opts...)
			d := &drainEnv{env: newEnvOn(t, func(testing.TB) *testserver.Server { return ts })}
			d.want(d.claim("ws1", 1, repoText), 200, "")
			d.tok = d.nodeGrant("ws1", 1)
			_, _, base := seedBase(t, d.env, d.tok)
			cl := d.Client(d.tok)
			if err := cl.PutOp(t.Context(), "operations", opOne, []byte("stored before")); err != nil {
				t.Fatal(err)
			}
			req := (&smallChain{}).request("c1", 1, 0, opOne)
			for _, repeat := range []bool{false, true} {
				if repeat {
					req.Items = []api.CommitSmallItem{}
				}
				if r := d.call(http.MethodPost, "/v1/vcs/commit-small", d.tok, req); r.status != 200 || r.body["generation"] != float64(1) || r.body["repeat"] != repeat {
					t.Fatalf("commit = %d %v, want generation 1 and repeat %v", r.status, r.body, repeat)
				}
			}
			if out := d.call(http.MethodGet, "/v1/vcs/commit-small/c1", d.tok, nil); out.status != 200 || !strings.HasPrefix(fmt.Sprint(out.body["digest"]), "cmd:") {
				t.Errorf("outcome = %d %v, want a digest that no body has", out.status, out.body)
			}
			if h, err := cl.OpHeads(t.Context()); err != nil || h.Generation != 1 || !slices.Equal(h.Heads, []string{opOne}) {
				t.Fatalf("heads = %+v, %v", h, err)
			}
			commit := d.inline(t, "c2", 1, base, opTwo)
			blob := &smallChain{}
			blob.git(gitpack.Blob, nil)
			unused := &smallChain{body: []byte("in no item")}
			d.want(d.call(http.MethodPost, "/v1/vcs/commit-small", d.tok, unused.request("c3", 1, 2, opOne)), 200, "")
			for name, again := range map[string]api.CommitSmallRequest{
				"a later generation": (&smallChain{}).request("c1", 1, 3, opOne),
				"other heads":        (&smallChain{}).request("c1", 1, 0, opTwo),
				"unused bytes":       unused.request("c3", 1, 3, opOne),
				"an empty blob":      blob.request("c1", 1, 0, opOne),
			} {
				if r := d.call(http.MethodPost, "/v1/vcs/commit-small", d.tok, again); r.status != 409 || r.code != "vcs_small_refused" {
					t.Errorf("%s under the id of a stored decision = %d %v, want a refusal: the heads did not move", name, r.status, r.body)
				}
			}
			if _, err := cl.SwapRef(t.Context(), "main", 0, commit.String()); err != nil {
				t.Fatal(err)
			}
			if n := d.pending(t); n != 0 {
				t.Errorf("pending = %d after the ref write, want 0", n)
			}
		})
	}
}

func TestAFailedDrainMovesNoRefAndQueuesNoLand(t *testing.T) {
	t.Parallel()
	d := newDrainEnv(t)
	l := newLandEnv(t, d.env)
	_, _, base := seedBase(t, d.env, d.tok)
	commit := d.inline(t, "c1", 0, base, opOne)
	root, err := gitpack.ParseSHA(l.root)
	if err != nil {
		t.Fatal(err)
	}
	landed := d.inline(t, "c2", 1, root, opTwo)
	d.down.Store(true)
	ctx := context.Background()
	swapErr := func() error { _, err := d.Client(d.tok).SwapRef(ctx, "topic", 0, commit.String()); return err }()
	var apiErr *client.Error
	if !errors.As(swapErr, &apiErr) || apiErr.Code != api.CodeBusy {
		t.Fatalf("swap with the bucket down = %v, want vcs_busy", swapErr)
	}
	if _, err := d.Client(d.tok).Ref(ctx, "topic"); err == nil {
		t.Fatal("the ref exists after a failed drain")
	}
	_, landErr := l.merge.Land(ctx, l.repo, api.LandRequest{Ref: "main", Base: l.root, Head: landed.String()})
	if !errors.As(landErr, &apiErr) || apiErr.Code != api.CodeBusy {
		t.Fatalf("land with the bucket down = %v, want vcs_busy", landErr)
	}
	if tip := l.tip("main"); tip.Commit != l.root {
		t.Fatalf("main = %s after a failed drain, want the root", tip.Commit)
	}
	if n := d.pending(t); n != 2 {
		t.Fatalf("pending = %d after the failed drains, want 2", n)
	}
	d.down.Store(false)
	if _, err := d.Client(d.tok).SwapRef(ctx, "topic", 0, commit.String()); err != nil {
		t.Fatal(err)
	}
}

func TestADrainBehindALargeBacklogIsBoundedAndTheNextOneFinishes(t *testing.T) {
	t.Parallel()
	d := newDrainEnv(t, testserver.WithLimits(testserver.Limits{SmallDrain: mstore.DrainLimits{Bodies: 2, Bytes: 1 << 30}}))
	_, _, parent := seedBase(t, d.env, d.tok)
	ops := []string{opOne, opTwo, "00000000000000000000000000000003", "00000000000000000000000000000004"}
	var commit gitpack.SHA
	for i, op := range ops {
		parent = d.inline(t, "c"+op[len(op)-1:], int64(i), parent, op)
		commit = parent
	}
	cl := d.Client(d.tok)
	ctx := context.Background()
	var apiErr *client.Error
	if _, err := cl.SwapRef(ctx, "main", 0, commit.String()); !errors.As(err, &apiErr) || apiErr.Code != api.CodeBusy {
		t.Fatalf("swap behind 4 bodies with a bound of 2 = %v, want vcs_busy", err)
	}
	if n := d.pending(t); n != 2 {
		t.Fatalf("pending = %d, want the 2 bodies that the bounded drain left", n)
	}
	if _, err := cl.SwapRef(ctx, "main", 0, commit.String()); err != nil {
		t.Fatalf("the retry: %v", err)
	}
}

func TestACommitWithSixtyFourExtraBlobsHalfStoredPassesAndPacksOnce(t *testing.T) {
	t.Parallel()
	d := newDrainEnv(t)
	_, _, base := seedBase(t, d.env, d.tok)
	var stored []client.Object
	c := &smallChain{}
	var names []string
	for i := range 64 {
		data := []byte(fmt.Sprintf("extra %d\n", i))
		if i%2 == 0 {
			stored = append(stored, client.Object{Type: "blob", Data: data})
		}
		names = append(names, c.git(gitpack.Blob, data).String())
	}
	if _, err := d.Client(d.tok).PutObjects(context.Background(), stored); err != nil {
		t.Fatal(err)
	}
	blob := c.git(gitpack.Blob, []byte("edit\n"))
	tree := c.git(gitpack.Tree, treeOf("f", blob))
	commit := c.git(gitpack.Commit, commitOf(tree, base, "edit"))
	c.op("operations", opOne, []byte("o"))
	d.want(d.call(http.MethodPost, "/v1/vcs/commit-small", d.tok, c.request("c1", 1, 0, opOne)), 200, "")
	cl := d.Client(d.tok)
	if _, err := cl.SwapRef(context.Background(), "main", 0, commit.String()); err != nil {
		t.Fatal(err)
	}
	if n := d.pending(t); n != 0 {
		t.Fatalf("pending = %d after the swap", n)
	}
	if has, err := cl.Has(context.Background(), names); err != nil || slices.Contains(has, false) {
		t.Fatalf("has = %v, %v", has, err)
	}
}

type hidingMeta struct {
	countingMeta
	hide *atomic.Int64
}

func (m hidingMeta) SmallPending(ctx context.Context, repo string, limit int) ([]smallstore.Body, error) {
	if m.hide.Add(-1) >= 0 {
		return nil, nil
	}
	return m.countingMeta.SmallPending(ctx, repo, limit)
}

func hidingEnv(t *testing.T, hidden int64) *env {
	t.Helper()
	var hide, reads atomic.Int64
	hide.Store(hidden)
	ts := testserver.Start(t, testserver.WithPostgres(""), testserver.WithSmallCommit(), testserver.WithMetaWrap(func(s meta.Store) meta.Store {
		return hidingMeta{countingMeta{Store: s, sm: s.(smallstore.Store), reads: &reads}, &hide}
	}))
	e := newEnvOn(t, func(testing.TB) *testserver.Server { return ts })
	e.want(e.claim("ws1", 1, repoText), 200, "")
	return e
}

func TestARefWriteNeverNamesACommitThatOnlyABodyHolds(t *testing.T) {
	t.Parallel()
	for _, hidden := range []int64{1, 1000} {
		e := hidingEnv(t, hidden)
		tok := e.nodeGrant("ws1", 1)
		_, _, base := seedBase(t, e, tok)
		c, commit := editChain(base, "x")
		e.want(e.call(http.MethodPost, "/v1/vcs/commit-small", tok, c.request("c1", 1, 0, opOne)), 200, "")
		_, err := e.Client(tok).SwapRef(context.Background(), "main", 0, commit.String())
		var apiErr *client.Error
		switch {
		case hidden == 1 && err != nil:
			t.Errorf("a drain that missed the body once: %v, want the retry to pack it", err)
		case hidden > 1 && (!errors.As(err, &apiErr) || apiErr.Code != api.CodeBusy):
			t.Errorf("a drain that never sees the body = %v, want vcs_busy", err)
		}
		if _, err := e.Client(tok).Ref(context.Background(), "main"); (err == nil) != (hidden == 1) {
			t.Errorf("hidden %d: ref lookup = %v", hidden, err)
		}
	}
}

func TestAClosedAdmissionStillAnswersAnAcceptedRequestAndRefusesANewOne(t *testing.T) {
	t.Parallel()
	ts := testserver.Start(t, testserver.WithPostgres(""), testserver.WithSmallCommit(), testserver.WithLimits(testserver.Limits{SmallAdmission: server.SmallAdmission{High: 1, Low: 0}}))
	e := newEnvOn(t, func(testing.TB) *testserver.Server { return ts })
	e.want(e.claim("ws1", 1, repoText), 200, "")
	tok := e.nodeGrant("ws1", 1)
	_, _, base := seedBase(t, e, tok)
	c, _ := editChain(base, "one")
	e.want(e.call(http.MethodPost, "/v1/vcs/commit-small", tok, c.request("c1", 1, 0, opOne)), 200, "")
	r := e.call(http.MethodPost, "/v1/vcs/commit-small", tok, c.request("c1", 1, 0, opOne))
	e.want(r, 200, "")
	if r.body["repeat"] != true {
		t.Fatalf("replay = %v, want the stored receipt", r.body)
	}
	c2, _ := editChain(base, "two")
	e.want(e.call(http.MethodPost, "/v1/vcs/commit-small", tok, c2.request("c2", 1, 1, opOne)), 503, "vcs_small_full")
}

func TestARefToACommitThatNoPackAndNoBodyHoldsIsNotFound(t *testing.T) {
	t.Parallel()
	d := newDrainEnv(t)
	_, _, base := seedBase(t, d.env, d.tok)
	d.inline(t, "c1", 0, base, opOne)
	ghost := gitpack.Hash(gitpack.Commit, []byte("never stored"))
	var apiErr *client.Error
	_, err := d.Client(d.tok).SwapRef(context.Background(), "main", 0, ghost.String())
	if !errors.As(err, &apiErr) || apiErr.Code != api.CodeNotFound {
		t.Fatalf("swap to a commit that is nowhere = %v, want vcs_not_found", err)
	}
	if _, err := d.Client(d.tok).Ref(context.Background(), "main"); err == nil {
		t.Fatal("the ref exists")
	}
	if _, err := d.Client(d.tok).SwapRef(context.Background(), "main", 0, base.String()); err != nil {
		t.Fatalf("swap to a commit that a pack holds: %v", err)
	}
}

func TestADrainWhoseVerificationCannotReadAPackAnswers503WithRetryAfterAndKeepsTheBodies(t *testing.T) {
	t.Parallel()
	d := newDrainEnv(t)
	commit := d.inline(t, "c1", 0, gitpack.SHA{}, opOne)
	d.gone.Store(true)
	body, _ := json.Marshal(map[string]any{"expect": 0, "commit": commit.String()})
	req, _ := http.NewRequest(http.MethodPut, d.url+"/v1/vcs/refs/topic", bytes.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+d.tok)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable || resp.Header.Get("Retry-After") == "" {
		t.Fatalf("swap = %d with Retry-After %q, want 503 with one", resp.StatusCode, resp.Header.Get("Retry-After"))
	}
	d.gone.Store(false)
	if n := d.pending(t); n != 1 {
		t.Fatalf("pending = %d after the failed verification, want 1", n)
	}
	if _, err := d.Client(d.tok).Ref(context.Background(), "topic"); err == nil {
		t.Fatal("the ref exists after a failed verification")
	}
	d.gone.Store(true)
	d.want(d.call(http.MethodPost, "/v1/vcs/drain", d.tok, nil), http.StatusNoContent, "")
	d.gone.Store(false)
	if n := d.pending(t); n != 1 {
		t.Fatalf("pending = %d after a hint whose verification failed, want 1", n)
	}
	d.want(d.call(http.MethodPost, "/v1/vcs/drain", d.tok, nil), http.StatusNoContent, "")
	if n := d.pending(t); n != 0 {
		t.Fatalf("pending = %d after the hint, want 0", n)
	}
}

func TestALandReplayWithTheDrainFailingAnswersFromTheStoredLandAndNeverDrains(t *testing.T) {
	t.Parallel()
	d := newDrainEnv(t)
	l := newLandEnv(t, d.env)
	root, err := gitpack.ParseSHA(l.root)
	if err != nil {
		t.Fatal(err)
	}
	first := d.inline(t, "c1", 0, root, opOne)
	ctx := context.Background()
	req := api.LandRequest{ID: "replay-land-1", Ref: "main", Base: l.root, Head: first.String()}
	if _, err := l.merge.Land(ctx, l.repo, req); err != nil {
		t.Fatal(err)
	}
	d.inline(t, "c2", 1, first, opTwo)
	d.down.Store(true)
	if _, err := l.merge.Land(ctx, l.repo, req); err != nil {
		t.Fatalf("replay with the drain failing = %v, want the stored result", err)
	}
	other := req
	other.Head = strings.Repeat("0", 40)
	_, err = l.merge.Land(ctx, l.repo, other)
	refuses(t, err, client.ErrInvalidBody, 400)
	if err := l.merge.AckLand(ctx, l.repo, req.ID); err != nil {
		t.Fatal(err)
	}
	_, err = l.merge.Land(ctx, l.repo, req)
	refuses(t, err, client.ErrLandAcknowledged, 410)
	if n := d.pending(t); n != 1 {
		t.Fatalf("pending = %d, want the one body that no replay drained", n)
	}
}

type manifestMeta struct {
	countingMeta
	manifests *atomic.Int64
}

func (m manifestMeta) Manifest(ctx context.Context, repo string) (meta.Manifest, error) {
	m.manifests.Add(1)
	return m.countingMeta.Manifest(ctx, repo)
}

func TestARefWriteWithNoBodyPendingReadsTheManifestTwiceAndNoBody(t *testing.T) {
	t.Parallel()
	var reads, manifests atomic.Int64
	ts := testserver.Start(t, testserver.WithPostgres(""), testserver.WithSmallCommit(), testserver.WithMetaWrap(func(s meta.Store) meta.Store {
		return manifestMeta{countingMeta{Store: s, sm: s.(smallstore.Store), reads: &reads}, &manifests}
	}))
	e := newEnvOn(t, func(testing.TB) *testserver.Server { return ts })
	e.want(e.claim("ws1", 1, repoText), 200, "")
	tok := e.nodeGrant("ws1", 1)
	_, _, base := seedBase(t, e, tok)
	ctx := context.Background()
	swap := func(ref string, sha string) error { _, err := e.Client(tok).SwapRef(ctx, ref, 0, sha); return err }
	manifests.Store(0)
	if err := swap("present", base.String()); err != nil {
		t.Fatal(err)
	}
	present := manifests.Load()
	manifests.Store(0)
	var apiErr *client.Error
	if err := swap("absent", strings.Repeat("1", 40)); !errors.As(err, &apiErr) || apiErr.Code != api.CodeNotFound {
		t.Fatalf("swap to an absent commit = %v, want vcs_not_found", err)
	}
	absent := manifests.Load()
	if present != 2 || absent != 2 {
		t.Errorf("manifest reads: present target %d, absent target %d; want 2 each", present, absent)
	}
	if n := reads.Load(); n != 0 {
		t.Errorf("body reads = %d with no body pending, want 0", n)
	}
}

type enqueueMeta struct {
	countingMeta
	enqueues *atomic.Int64
}

func (m enqueueMeta) EnqueueLand(ctx context.Context, r meta.LandRequest, now time.Time) (meta.LandItem, error) {
	m.enqueues.Add(1)
	return m.countingMeta.EnqueueLand(ctx, r, now)
}

func TestAReplayOfAKnownLandIdNeverReachesTheEnqueue(t *testing.T) {
	t.Parallel()
	var reads, enqueues atomic.Int64
	ts := testserver.Start(t, testserver.WithPostgres(""), testserver.WithSmallCommit(), testserver.WithMetaWrap(func(s meta.Store) meta.Store {
		return enqueueMeta{countingMeta{Store: s, sm: s.(smallstore.Store), reads: &reads}, &enqueues}
	}))
	e := newEnvOn(t, func(testing.TB) *testserver.Server { return ts })
	e.want(e.claim("ws1", 1, repoText), 200, "")
	l := newLandEnv(t, e)
	var o objSet
	head := o.commit(map[string]string{"a": "1"}, "", "a", l.root)
	o.upload(t, e, l.repo)
	req := api.LandRequest{ID: "replay-land-2", Ref: "main", Base: l.root, Head: head}
	ctx := context.Background()
	if _, err := l.merge.Land(ctx, l.repo, req); err != nil {
		t.Fatal(err)
	}
	first := enqueues.Load()
	if _, err := l.merge.Land(ctx, l.repo, req); err != nil {
		t.Fatal(err)
	}
	if n := enqueues.Load(); n != first {
		t.Fatalf("enqueues after the replay = %d, want %d", n, first)
	}
}
