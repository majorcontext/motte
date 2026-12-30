package homereads_test

import (
	"bytes"
	"context"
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
	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/server/hometest"
	"go.majorcontext.com/motte/internal/server/servertest"
	"go.majorcontext.com/motte/internal/testhook"
	"go.majorcontext.com/motte/meta"
	"go.majorcontext.com/motte/meta/sqlite"
	"go.majorcontext.com/motte/testserver"
)

func uploads(r *hometest.Rig) (n int) {
	calls, _ := r.Seen()
	for _, c := range calls {
		if strings.HasPrefix(c, "PUT /v1/vcs/packs/") || strings.HasPrefix(c, "PUT /v1/vcs/blobs/") {
			n++
		}
	}
	return n
}

// TestAPushSendsOnlyWhatItsCommitReaches covers a snapshot, an op or another commit of the store that leaves with a
// push, also with a push that starts again after a pack, and with one whose swap has no answer. The last push shows
// that a commit which arrived does not go twice, and that this server then holds the home to it.
func TestAPushSendsOnlyWhatItsCommitReaches(t *testing.T) {
	t.Parallel()
	r := hometest.NewGuarded(t)
	base := r.Grow("base", "main")
	r.At("main", base)
	node := r.Node(1)
	pushed := r.Store(node, "pushed", base)
	next := r.Store(node, "next", pushed[2])
	private := slices.Concat(r.Store(node, "snapshot", pushed[2]), r.Store(node, "unrelated"))
	op := strings.Repeat("ab", 32)
	if err := node.PutOp(t.Context(), "operations", op, []byte("op of the workspace")); err != nil {
		t.Fatal(err)
	}
	var seen []string
	round := func(gate func(w http.ResponseWriter, q *http.Request) bool) {
		seen = append(seen, r.Sent()...)
		r.Set(gate)
	}
	lose := func(match func(*http.Request) bool) func(http.ResponseWriter, *http.Request) bool {
		var once sync.Once
		return func(w http.ResponseWriter, q *http.Request) (lost bool) {
			if match(q) {
				once.Do(func() {
					lost = true
					r.Drop(q)
					w.WriteHeader(http.StatusBadGateway)
				})
			}
			return lost
		}
	}
	round(lose(func(q *http.Request) bool { return strings.HasPrefix(q.URL.Path, "/v1/vcs/packs/") }))
	_, err := node.SwapRef(t.Context(), "topic", 0, pushed[2])
	hometest.FailsWith(t, err, 503, api.CodeHomeUnavailable, map[string]string{"home": "east", "reason": "failed"})
	round(lose(hometest.IsSwap))
	topic, err := node.SwapRef(t.Context(), "topic", 0, pushed[2])
	if err != nil || topic != r.AtHome("topic") || topic.Commit != pushed[2] {
		t.Fatalf("a push whose answer was lost = %+v, %v, and the home has %+v", topic, err, r.AtHome("topic"))
	}
	round(nil)
	_, err = node.SwapRef(t.Context(), "topic", 0, pushed[2])
	hometest.FailsWith(t, err, 409, api.CodeGenerationConflict, nil)
	if cur, ok := client.CurrentRef(err); !ok || cur != topic {
		t.Errorf("the conflict carries %+v, want %+v", cur, topic)
	}
	round(func(w http.ResponseWriter, q *http.Request) bool {
		return hometest.IsSwap(q) && hometest.AnswerNothing(w, q)
	})
	_, err = node.SwapRef(t.Context(), "main", r.AtHome("main").Generation, next[2])
	hometest.FailsWith(t, err, 503, api.CodeHomeUnavailable, map[string]string{"reason": "failed"})
	round(nil)
	if _, err := node.SwapRef(t.Context(), "main", r.AtHome("main").Generation, next[2]); err != nil {
		t.Fatal(err)
	}
	round(nil)
	fork := r.Grow("fork", "main", base)
	r.Refused("main", api.CodeHomeRefRewritten, "not_descended", next[2], fork, "main")
	want := slices.Concat(pushed, pushed, next)
	slices.Sort(want)
	slices.Sort(seen)
	if !slices.Equal(seen, want) {
		t.Errorf("sent %v, want %v", seen, want)
	}
	has, err := client.New(r.Home.URL, client.StaticGrant(r.Home.ReadGrant(t, hometest.Repo)), hometest.Patient).Has(t.Context(), private)
	if err != nil || slices.Contains(has, true) {
		t.Errorf("the home holds of the private objects: %v, %v", has, err)
	}
	rows, _, err := testhook.Of(r.Home).Meta.Audit(t.Context(), meta.AuditFilter{Repo: hometest.Repo}, "", 10)
	if err != nil || len(rows) == 0 {
		t.Fatalf("audit = %+v, %v", rows, err)
	}
	for _, row := range rows {
		if row.Actor.Class != meta.KeyServer {
			continue
		}
		who, err := r.Operator().HomeActor(t.Context(), row.Actor.Principal)
		if err != nil || who.Creator != hometest.Creator || who.Home != "east" || row.Actor.Label != "" {
			t.Errorf("the home names %+v, which is %+v, %v", row.Actor, who, err)
		}
	}
	if ref, err := node.Ref(t.Context(), "topic"); err != nil || ref.Home != "east" || ref.Commit != topic.Commit {
		t.Errorf("a read of the ref = %+v, %v, want one that names the home", ref, err)
	}
	round(lose(func(q *http.Request) bool { return q.Method == http.MethodDelete }))
	if err := node.DeleteRef(t.Context(), "topic", topic.Generation); err != nil {
		t.Fatalf("a delete whose answer was lost: %v", err)
	}
	_, err = r.Reader().Ref(t.Context(), "topic")
	hometest.FailsWith(t, err, 404, api.CodeNotFound, map[string]string{"home": "east"})
}

// TestAPushThatWasCutGoesOnAfterTheLastWindow covers a long push that starts from nothing each time, and one whose
// commit is not complete at the home: a file entry that names a commit.
func TestAPushThatWasCutGoesOnAfterTheLastWindow(t *testing.T) {
	t.Parallel()
	r := hometest.New(t)
	node := r.Node(1)
	var objs []gitpack.Object
	var tip string
	for i := range 1030 {
		var parents []string
		if tip != "" {
			parents = []string{tip}
		}
		add, sha := hometest.CommitOn(fmt.Sprint("n", i), parents...)
		objs, tip = append(objs, add...), sha
	}
	names := r.Put(node, objs)
	packs := 0
	r.Set(func(w http.ResponseWriter, q *http.Request) bool {
		if strings.HasPrefix(q.URL.Path, "/v1/vcs/packs/") {
			packs++
			return packs == 2 && hometest.AnswerNothing(w, q)
		}
		return false
	})
	_, err := node.SwapRef(t.Context(), "long", 0, tip)
	hometest.FailsWith(t, err, 503, api.CodeHomeUnavailable, map[string]string{"reason": "failed"})
	if _, err := node.SwapRef(t.Context(), "long", 0, tip); err != nil {
		t.Fatal(err)
	}
	sent := len(r.Sent())
	if want := len(names) + 3*(1030-1024); sent != want {
		t.Errorf("sent %d objects, want %d: only the last window twice", sent, want)
	}
	home := client.New(r.Home.URL, client.StaticGrant(r.Home.ReadGrant(t, hometest.Repo)), hometest.Patient)
	has, err := home.Has(t.Context(), names)
	if err != nil || slices.Contains(has, false) {
		t.Errorf("the home lacks a part of the push: %v", err)
	}

	inner := r.Store(node, "inner")
	raw, _ := gitpack.ParseSHA(inner[2])
	objs, _ = hometest.CommitOn("outer")
	objs[1].Data = append([]byte("100644 f\x00"), raw[:]...)
	objs[2].Data = append([]byte("tree "+gitpack.Hash(gitpack.Tree, objs[1].Data).String()), objs[2].Data[45:]...)
	outer := r.Put(node, objs[1:])
	_, err = node.SwapRef(t.Context(), "outer", 0, outer[1])
	hometest.FailsWith(t, err, 400, api.CodeObjectInvalid, nil)
	if has, err := home.Has(t.Context(), outer); err != nil || slices.Contains(has, true) {
		t.Errorf("the home holds of the refused commit: %v, %v", has, err)
	}
}

// TestAPushThatMustFailSendsNothing covers a commit that a home gets although it will refuse the ref.
func TestAPushThatMustFailSendsNothing(t *testing.T) {
	t.Parallel()
	r := hometest.NewGuarded(t)
	base := r.Grow("base", "main")
	r.Grow("tagged", "refs/tags/v1")
	r.Grow("held", "release/1")
	r.Grow("pinned", "pin")
	homeOp := client.New(r.Home.URL, client.StaticGrant(r.Home.OperatorGrant(t)), hometest.Patient)
	if err := homeOp.SetProtectedRefs(t.Context(), hometest.Repo, []string{"release/*"}); err != nil {
		t.Fatal(err)
	}
	if err := homeOp.SetFixedRefs(t.Context(), hometest.Repo, []string{"pin"}); err != nil {
		t.Fatal(err)
	}
	node := r.Node(1)
	r.At("main", base)
	side := r.Store(node, "side")[2]
	r.Set(nil)
	for _, tc := range []struct {
		ref    string
		expect int64
		commit string
		status int
		code   api.Code
	}{
		{"main", r.AtHome("main").Generation, side, 409, api.CodeNotFastForward},
		{"main", 0, side, 409, api.CodeGenerationConflict},
		{"new", 7, side, 409, api.CodeGenerationConflict},
		{"new", 0, strings.Repeat("a", 40), 404, api.CodeNotFound},
		{"refs/tags/v1", r.AtHome("refs/tags/v1").Generation, side, 403, api.CodeRefFixed},
		{"pin", r.AtHome("pin").Generation, side, 403, api.CodeRefFixed},
		{"release/1", r.AtHome("release/1").Generation, side, 403, api.CodeRefProtected},
		{"release/2", 0, side, 403, api.CodeRefProtected},
	} {
		_, err := node.SwapRef(t.Context(), tc.ref, tc.expect, tc.commit)
		hometest.FailsWith(t, err, tc.status, tc.code, nil)
	}
	hometest.FailsWith(t, node.DeleteRef(t.Context(), "main", r.AtHome("main").Generation), 403, api.CodeRefProtected, nil)
	if _, err := node.SwapRef(t.Context(), "new", 0, base); err != nil || r.AtHome("new").Commit != base {
		t.Errorf("a new ref on a commit of the home: %v", err)
	}
	if n := uploads(r); n != 0 {
		t.Errorf("%d uploads for pushes that fail or bring nothing, want none", n)
	}
	r.Set(hometest.AnswerNothing)
	_, err := node.SwapRef(t.Context(), "other", 0, side)
	hometest.FailsWith(t, err, 503, api.CodeHomeUnavailable, map[string]string{"home": "east", "reason": "failed"})
	if n := uploads(r); n != 0 {
		t.Errorf("%d uploads to a home that is down, want none", n)
	}
}

// TestAPushGoesOnAfterItsRequestAndMovesNoRefForALostClaim covers a push that starts again with each request, and a ref
// that moves for a workspace that lost its claim while the commit was on its way. A large blob goes beside the packs.
func TestAPushGoesOnAfterItsRequestAndMovesNoRefForALostClaim(t *testing.T) {
	t.Parallel()
	r := hometest.New(t, testserver.WithLimits(testserver.Limits{HomeWait: time.Millisecond, HomeCall: time.Minute}))
	node := r.Node(1)
	large := bytes.Repeat([]byte("large "), gitpack.MaxObjectBytes/6+1)
	blob := gitpack.Hash(gitpack.Blob, large)
	if err := node.PutBlob(t.Context(), blob.String(), int64(len(large)), bytes.NewReader(large)); err != nil {
		t.Fatal(err)
	}
	objs, _ := hometest.CommitOn("x")
	objs[1].Data = append([]byte("100644 f\x00"), blob[:]...)
	objs[2].Data = append([]byte("tree "+gitpack.Hash(gitpack.Tree, objs[1].Data).String()), objs[2].Data[45:]...)
	names, err := node.PutObjects(t.Context(), []client.Object{{Type: "tree", Data: objs[1].Data}, {Type: "commit", Data: objs[2].Data}})
	if err != nil {
		t.Fatal(err)
	}
	sha := names[1]
	free := make(chan struct{})
	r.Set(func(_ http.ResponseWriter, q *http.Request) bool {
		if strings.HasPrefix(q.URL.Path, "/v1/vcs/blobs/") {
			<-free
		}
		return false
	})
	want := map[string]string{"home": "east", "commit": sha, "retry_after_ms": "3000"}
	for range 3 {
		_, err := node.SwapRef(t.Context(), "topic", 0, sha)
		hometest.FailsWith(t, err, 503, api.CodeHomePushing, want)
	}
	close(free)
	for {
		_, err = node.SwapRef(t.Context(), "topic", 0, sha)
		if err == nil {
			break
		}
		hometest.FailsWith(t, err, 503, api.CodeHomePushing, want)
	}
	if n := uploads(r); n != 2 || r.AtHome("topic").Commit != sha {
		t.Errorf("%d uploads of one commit, want one blob and one pack; the home has %+v", n, r.AtHome("topic"))
	}

	r = hometest.New(t)
	node = r.Node(1)
	sha = r.Store(node, "late")[2]
	r.Set(func(_ http.ResponseWriter, q *http.Request) bool {
		if strings.HasPrefix(q.URL.Path, "/v1/vcs/packs/") {
			r.Node(2)
		}
		return false
	})
	_, err = node.SwapRef(t.Context(), "topic", 0, sha)
	hometest.FailsWith(t, err, 409, api.CodeClaimLost, nil)
	if calls, _ := r.Seen(); slices.ContainsFunc(calls, func(c string) bool { return strings.HasPrefix(c, "PUT /v1/vcs/refs/") }) {
		t.Errorf("calls = %v, want no write of a ref for the lost claim", calls)
	}
}

type countedMeta struct {
	meta.Store
	mu         sync.Mutex
	calls      []string
	failRecord atomic.Bool
}

func (m *countedMeta) AddHomeRefs(ctx context.Context, repo, id string, refs map[string]string) (int, error) {
	if m.failRecord.Load() && refs["forward"] != "" {
		return 0, fmt.Errorf("cannot add")
	}
	return m.Store.AddHomeRefs(ctx, repo, id, refs)
}
func (m *countedMeta) MoveHomeRef(ctx context.Context, move meta.HomeRefMove) error {
	if m.failRecord.Load() && move.Commit != "" {
		return fmt.Errorf("cannot move")
	}
	return m.Store.MoveHomeRef(ctx, move)
}

func (m *countedMeta) note(name string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls = append(m.calls, name)
}

func (m *countedMeta) Live(ctx context.Context, ws string, epoch uint64, repo string) (meta.Fence, error) {
	m.note("Live")
	return m.Store.Live(ctx, ws, epoch, repo)
}

func (m *countedMeta) Repo(ctx context.Context, path string) (meta.Repo, error) {
	m.note("Repo")
	return m.Store.Repo(ctx, path)
}

func (m *countedMeta) RefRules(ctx context.Context, repo string) (meta.RefRules, error) {
	m.note("RefRules")
	return m.Store.RefRules(ctx, repo)
}

func (m *countedMeta) SwapRef(ctx context.Context, ws string, epoch uint64, repo, name string, expect int64, sha string) (meta.Ref, error) {
	m.note("SwapRef")
	return m.Store.SwapRef(ctx, ws, epoch, repo, name, expect, sha)
}

func (m *countedMeta) DeleteRef(ctx context.Context, ws string, epoch uint64, repo, name string, expect int64) error {
	m.note("DeleteRef")
	return m.Store.DeleteRef(ctx, ws, epoch, repo, name, expect)
}

// TestAPushToThisServerTakesNoStepMore covers a cost that a repository with no home elsewhere would pay for homes.
func TestAPushToThisServerTakesNoStepMore(t *testing.T) {
	t.Parallel()
	db, err := sqlite.Open(t.Context(), sqlite.Memory)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	store := &countedMeta{Store: db}
	r := hometest.NewOn(t, testserver.WithMeta(store))
	here := "gh:acme/widgets"
	if _, err := r.Operator().Claim(t.Context(), "ws2", api.ClaimRequest{Epoch: 1, Owner: "o", Repo: here}); err != nil {
		t.Fatal(err)
	}
	node := client.New(r.Near.URL, client.StaticGrant(r.Near.NodeGrant(t, "ws2", 1, here)), hometest.Patient)
	sha := r.Store(node, "here")[2]
	store.calls = nil
	ref, err := node.SwapRef(t.Context(), "topic", 0, sha)
	if err != nil {
		t.Fatal(err)
	}
	if err := node.DeleteRef(t.Context(), "topic", ref.Generation); err != nil {
		t.Fatal(err)
	}
	if want := []string{"Live", "RefRules", "SwapRef", "Live", "RefRules", "DeleteRef"}; !slices.Equal(store.calls, want) {
		t.Errorf("calls = %v, want %v", store.calls, want)
	}
	t.Run("a push to the home reports a missing record and a read repairs it", func(t *testing.T) {
		ctx := t.Context()
		if err := r.Operator().SetHomeGuards(ctx, hometest.Path, api.HomeGuards{Forward: []string{"forward"}}); err != nil {
			t.Fatal(err)
		}
		n := r.Node(1)
		first := r.Store(n, "first")[2]
		second := r.Store(n, "second", first)[2]
		var was api.Ref
		for _, commit := range []string{first, second} {
			r.Set(func(_ http.ResponseWriter, q *http.Request) bool {
				if hometest.IsSwap(q) {
					store.failRecord.Store(true)
				}
				return false
			})
			got, err := n.SwapRef(ctx, "forward", was.Generation, commit)

			store.failRecord.Store(false)
			if err != nil || got.Commit != commit || got.Generation != r.AtHome("forward").Generation || r.AtHome("forward").Commit != commit {
				t.Fatalf("push = %+v, %v", got, err)
			}
			if !got.RecordPending {
				t.Errorf("push gave plain success: %+v", got)
			}
			if cur, err := db.HomeRef(ctx, hometest.Repo, "forward"); err != nil || cur != was.Commit {
				t.Fatalf("before read = %s, %v, want %s", cur, err, was.Commit)
			}
			r.At("forward", commit)
			if cur, err := db.HomeRef(ctx, hometest.Repo, "forward"); err != nil || cur != commit {
				t.Fatalf("after read = %s, %v, want %s", cur, err, commit)
			}
			was = got
		}
	})
}

// TestAReleaseTagGoesStraightToTheHome covers a person or a job that gets no word on where an annotated tag goes, a grant
// that moves more than the tag, and a mirror that waits for the event at the wrong server.
func TestAReleaseTagGoesStraightToTheHome(t *testing.T) {
	t.Parallel()
	const tagRef = "refs/tags/v1"
	ctx := t.Context()
	r := hometest.NewGuarded(t)
	r.At("main", r.Grow("base", "main"))
	operator := client.New(r.Home.URL, client.StaticGrant(r.Home.OperatorGrant(t)), hometest.Patient)
	tags := []string{"refs/tags/*"}
	if err := operator.SetFixedRefs(ctx, hometest.Repo, tags); err != nil {
		t.Fatal(err)
	}
	clone := t.TempDir()
	git := func(s *testserver.Server, ok bool, args ...string) string {
		job := s.Mint(t, s.Operator, grant.Claims{Scope: grant.ScopeMerge, Repo: hometest.Repo, Refs: []string{"refs/tags/v*"}})
		g := servertest.GitEnv{Env: &servertest.Env{Server: s, T: t}}
		for i, a := range args {
			if a == "URL" {
				args[i] = g.Remote(hometest.Path, job)
			}
		}
		return g.Git(clone, ok, args...)
	}
	git(r.Home, true, "init", "-q")
	git(r.Home, true, "fetch", "URL", "main")
	git(r.Home, true, "tag", "-a", "-m", "v1", "v1", "FETCH_HEAD")
	tag := git(r.Home, true, "rev-parse", tagRef)
	const refused = `remote: the home of the repository is the server "east": use its refs, lands and git routes on that server`
	if out := git(r.Near, false, "push", "URL", tagRef); !strings.Contains(out, refused) {
		t.Errorf("a push to this server = %s", out)
	}
	protect := func(tags []string) {
		if err := operator.SetProtectedRefs(ctx, hometest.Repo, tags); err != nil {
			t.Fatal(err)
		}
	}
	protect(tags)
	git(r.Home, false, "push", "URL", tagRef)
	protect(nil)
	git(r.Home, true, "push", "URL", tagRef)
	if out := git(r.Home, false, "push", "--force", "URL", "FETCH_HEAD:refs/heads/topic", ":"+tagRef); !strings.Contains(out, "not in the grant") || !strings.Contains(out, "fixed") {
		t.Errorf("a push of a branch and a delete of the tag = %s", out)
	}
	r.At(tagRef, tag)
	for s, want := range map[*testserver.Server]bool{r.Home: true, r.Near: false} {
		events, _, err := client.New(s.URL, client.StaticGrant(s.OperatorGrant(t)), hometest.Patient).Events(ctx, "", 100)
		if got := slices.ContainsFunc(events, func(e api.Event) bool { return e.Ref == tagRef }); err != nil || got != want {
			t.Errorf("the server %s has an event of the tag: %v, %v, want %v", s.URL, got, err, want)
		}
	}
	_, err := r.Node(1).SwapRef(ctx, "refs/tags/v2", 0, tag)
	hometest.FailsWith(t, err, 409, api.CodeHomeElsewhere, map[string]string{"home": "east"})
}
