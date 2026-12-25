package homereads_test

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/testhook"
	"go.majorcontext.com/motte/meta"
	"go.majorcontext.com/motte/meta/sqlite"
	"go.majorcontext.com/motte/testserver"
)

const creator = "ada@example.com"

func (r *rig) node(epoch uint64) *client.Client {
	r.t.Helper()
	if _, err := r.operator().Claim(r.t.Context(), "ws1", api.ClaimRequest{Epoch: epoch, Owner: "o", Repo: repo, Creator: creator}); err != nil {
		r.t.Fatal(err)
	}
	return client.New(r.near.URL, client.StaticGrant(r.near.NodeGrant(r.t, "ws1", epoch, repo)), patient)
}

func (r *rig) put(node *client.Client, objs []gitpack.Object) (names []string) {
	r.t.Helper()
	for part := range slices.Chunk(objs, 1000) {
		put := make([]client.Object, len(part))
		for i, o := range part {
			put[i] = client.Object{Type: o.Type.String(), Data: o.Data}
		}
		got, err := node.PutObjects(r.t.Context(), put)
		if err != nil {
			r.t.Fatal(err)
		}
		names = append(names, got...)
	}
	return names
}

// store puts a commit with one file into near and returns the names of its objects, the commit last.
func (r *rig) store(node *client.Client, content string, parents ...string) []string {
	r.t.Helper()
	objs, _ := commitOn(content, parents...)
	return r.put(node, objs)
}

func (r *rig) atHome(ref string) api.Ref {
	r.t.Helper()
	got, err := client.New(r.home.URL, client.StaticGrant(r.home.ReadGrant(r.t, repo)), patient).Ref(r.t.Context(), ref)
	if err != nil {
		r.t.Fatal(err)
	}
	return got
}

func (r *rig) uploads() (n int) {
	calls, _ := r.seen()
	for _, c := range calls {
		if strings.HasPrefix(c, "PUT /v1/vcs/packs/") || strings.HasPrefix(c, "PUT /v1/vcs/blobs/") {
			n++
		}
	}
	return n
}

func isSwap(q *http.Request) bool {
	return q.Method == http.MethodPut && strings.HasPrefix(q.URL.Path, "/v1/vcs/refs/")
}

// TestAPushSendsOnlyWhatItsCommitReaches covers a snapshot, an op or another commit of the store that leaves with a
// push, also with a push that starts again after a pack, and with one whose swap has no answer. The last push shows
// that a commit which arrived does not go twice, and that this server then holds the home to it.
func TestAPushSendsOnlyWhatItsCommitReaches(t *testing.T) {
	t.Parallel()
	r := newGuardedRig(t)
	base := r.grow("base", "main")
	r.at("main", base)
	node := r.node(1)
	pushed := r.store(node, "pushed", base)
	next := r.store(node, "next", pushed[2])
	private := slices.Concat(r.store(node, "snapshot", pushed[2]), r.store(node, "unrelated"))
	op := strings.Repeat("ab", 32)
	if err := node.PutOp(t.Context(), "operations", op, []byte("op of the workspace")); err != nil {
		t.Fatal(err)
	}
	var seen []string
	round := func(gate func(w http.ResponseWriter, q *http.Request) bool) {
		r.mu.Lock()
		seen = append(seen, r.sent...)
		r.mu.Unlock()
		r.set(gate)
	}
	lose := func(match func(*http.Request) bool) func(http.ResponseWriter, *http.Request) bool {
		var once sync.Once
		return func(w http.ResponseWriter, q *http.Request) (lost bool) {
			if match(q) {
				once.Do(func() {
					lost = true
					r.forward(&bytesOnly{header: http.Header{}}, q, nil)
					w.WriteHeader(http.StatusBadGateway)
				})
			}
			return lost
		}
	}
	round(lose(func(q *http.Request) bool { return strings.HasPrefix(q.URL.Path, "/v1/vcs/packs/") }))
	_, err := node.SwapRef(t.Context(), "topic", 0, pushed[2])
	failsWith(t, err, 503, api.CodeHomeUnavailable, map[string]string{"home": "east", "reason": "failed"})
	round(lose(isSwap))
	topic, err := node.SwapRef(t.Context(), "topic", 0, pushed[2])
	if err != nil || topic != r.atHome("topic") || topic.Commit != pushed[2] {
		t.Fatalf("a push whose answer was lost = %+v, %v, and the home has %+v", topic, err, r.atHome("topic"))
	}
	round(nil)
	_, err = node.SwapRef(t.Context(), "topic", 0, pushed[2])
	failsWith(t, err, 409, api.CodeGenerationConflict, nil)
	if cur, ok := client.CurrentRef(err); !ok || cur != topic {
		t.Errorf("the conflict carries %+v, want %+v", cur, topic)
	}
	round(func(w http.ResponseWriter, q *http.Request) bool { return isSwap(q) && answerNothing(w, q) })
	_, err = node.SwapRef(t.Context(), "main", r.atHome("main").Generation, next[2])
	failsWith(t, err, 503, api.CodeHomeUnavailable, map[string]string{"reason": "failed"})
	round(nil)
	if _, err := node.SwapRef(t.Context(), "main", r.atHome("main").Generation, next[2]); err != nil {
		t.Fatal(err)
	}
	round(nil)
	fork := r.grow("fork", "main", base)
	r.refused("main", api.CodeHomeRefRewritten, "not_descended", next[2], fork, "main")
	want := slices.Concat(pushed, pushed, next)
	slices.Sort(want)
	slices.Sort(seen)
	if !slices.Equal(seen, want) {
		t.Errorf("sent %v, want %v", seen, want)
	}
	has, err := client.New(r.home.URL, client.StaticGrant(r.home.ReadGrant(t, repo)), patient).Has(t.Context(), private)
	if err != nil || slices.Contains(has, true) {
		t.Errorf("the home holds of the private objects: %v, %v", has, err)
	}
	rows, _, err := testhook.Of(r.home).Meta.Audit(t.Context(), meta.AuditFilter{Repo: repo}, "", 10)
	if err != nil || len(rows) == 0 {
		t.Fatalf("audit = %+v, %v", rows, err)
	}
	for _, row := range rows {
		if row.Actor.Class != meta.KeyServer {
			continue
		}
		who, err := r.operator().HomeActor(t.Context(), row.Actor.Principal)
		if err != nil || who.Creator != creator || who.Home != "east" || row.Actor.Label != "" {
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
	_, err = r.reader().Ref(t.Context(), "topic")
	failsWith(t, err, 404, api.CodeNotFound, map[string]string{"home": "east"})
}

// TestAPushThatWasCutGoesOnAfterTheLastWindow covers a long push that starts from nothing each time, and one whose
// commit is not complete at the home: a file entry that names a commit.
func TestAPushThatWasCutGoesOnAfterTheLastWindow(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	node := r.node(1)
	var objs []gitpack.Object
	var tip string
	for i := range 1030 {
		var parents []string
		if tip != "" {
			parents = []string{tip}
		}
		add, sha := commitOn(fmt.Sprint("n", i), parents...)
		objs, tip = append(objs, add...), sha
	}
	names := r.put(node, objs)
	packs := 0
	r.set(func(w http.ResponseWriter, q *http.Request) bool {
		if strings.HasPrefix(q.URL.Path, "/v1/vcs/packs/") {
			packs++
			return packs == 2 && answerNothing(w, q)
		}
		return false
	})
	_, err := node.SwapRef(t.Context(), "long", 0, tip)
	failsWith(t, err, 503, api.CodeHomeUnavailable, map[string]string{"reason": "failed"})
	if _, err := node.SwapRef(t.Context(), "long", 0, tip); err != nil {
		t.Fatal(err)
	}
	r.mu.Lock()
	sent := len(r.sent)
	r.mu.Unlock()
	if want := len(names) + 3*(1030-1024); sent != want {
		t.Errorf("sent %d objects, want %d: only the last window twice", sent, want)
	}
	home := client.New(r.home.URL, client.StaticGrant(r.home.ReadGrant(t, repo)), patient)
	has, err := home.Has(t.Context(), names)
	if err != nil || slices.Contains(has, false) {
		t.Errorf("the home lacks a part of the push: %v", err)
	}

	inner := r.store(node, "inner")
	raw, _ := gitpack.ParseSHA(inner[2])
	objs, _ = commitOn("outer")
	objs[1].Data = append([]byte("100644 f\x00"), raw[:]...)
	objs[2].Data = append([]byte("tree "+gitpack.Hash(gitpack.Tree, objs[1].Data).String()), objs[2].Data[45:]...)
	outer := r.put(node, objs[1:])
	_, err = node.SwapRef(t.Context(), "outer", 0, outer[1])
	failsWith(t, err, 400, api.CodeObjectInvalid, nil)
	if has, err := home.Has(t.Context(), outer); err != nil || slices.Contains(has, true) {
		t.Errorf("the home holds of the refused commit: %v, %v", has, err)
	}
}

type bytesOnly struct {
	bytes.Buffer
	header http.Header
}

func (b *bytesOnly) Header() http.Header { return b.header }
func (b *bytesOnly) WriteHeader(int)     {}

// TestAPushThatMustFailSendsNothing covers a commit that a home gets although it will refuse the ref.
func TestAPushThatMustFailSendsNothing(t *testing.T) {
	t.Parallel()
	r := newGuardedRig(t)
	base := r.grow("base", "main")
	r.grow("tagged", "refs/tags/v1")
	r.grow("held", "release/1")
	r.grow("pinned", "pin")
	homeOp := client.New(r.home.URL, client.StaticGrant(r.home.OperatorGrant(t)), patient)
	if err := homeOp.SetProtectedRefs(t.Context(), repo, []string{"release/*"}); err != nil {
		t.Fatal(err)
	}
	if err := homeOp.SetFixedRefs(t.Context(), repo, []string{"pin"}); err != nil {
		t.Fatal(err)
	}
	node := r.node(1)
	r.at("main", base)
	side := r.store(node, "side")[2]
	r.set(nil)
	for _, tc := range []struct {
		ref    string
		expect int64
		commit string
		status int
		code   api.Code
	}{
		{"main", r.atHome("main").Generation, side, 409, api.CodeNotFastForward},
		{"main", 0, side, 409, api.CodeGenerationConflict},
		{"new", 7, side, 409, api.CodeGenerationConflict},
		{"new", 0, strings.Repeat("a", 40), 404, api.CodeNotFound},
		{"refs/tags/v1", r.atHome("refs/tags/v1").Generation, side, 403, api.CodeRefFixed},
		{"pin", r.atHome("pin").Generation, side, 403, api.CodeRefFixed},
		{"release/1", r.atHome("release/1").Generation, side, 403, api.CodeRefProtected},
		{"release/2", 0, side, 403, api.CodeRefProtected},
	} {
		_, err := node.SwapRef(t.Context(), tc.ref, tc.expect, tc.commit)
		failsWith(t, err, tc.status, tc.code, nil)
	}
	failsWith(t, node.DeleteRef(t.Context(), "main", r.atHome("main").Generation), 403, api.CodeRefProtected, nil)
	if _, err := node.SwapRef(t.Context(), "new", 0, base); err != nil || r.atHome("new").Commit != base {
		t.Errorf("a new ref on a commit of the home: %v", err)
	}
	if n := r.uploads(); n != 0 {
		t.Errorf("%d uploads for pushes that fail or bring nothing, want none", n)
	}
	r.set(answerNothing)
	_, err := node.SwapRef(t.Context(), "other", 0, side)
	failsWith(t, err, 503, api.CodeHomeUnavailable, map[string]string{"home": "east", "reason": "failed"})
	if n := r.uploads(); n != 0 {
		t.Errorf("%d uploads to a home that is down, want none", n)
	}
}

// TestAPushGoesOnAfterItsRequestAndMovesNoRefForALostClaim covers a push that starts again with each request, and a ref
// that moves for a workspace that lost its claim while the commit was on its way. A large blob goes beside the packs.
func TestAPushGoesOnAfterItsRequestAndMovesNoRefForALostClaim(t *testing.T) {
	t.Parallel()
	r := newRig(t, testserver.WithLimits(testserver.Limits{HomeWait: time.Millisecond, HomeCall: time.Minute}))
	node := r.node(1)
	large := bytes.Repeat([]byte("large "), gitpack.MaxObjectBytes/6+1)
	blob := gitpack.Hash(gitpack.Blob, large)
	if err := node.PutBlob(t.Context(), blob.String(), int64(len(large)), bytes.NewReader(large)); err != nil {
		t.Fatal(err)
	}
	objs, _ := commitOn("x")
	objs[1].Data = append([]byte("100644 f\x00"), blob[:]...)
	objs[2].Data = append([]byte("tree "+gitpack.Hash(gitpack.Tree, objs[1].Data).String()), objs[2].Data[45:]...)
	names, err := node.PutObjects(t.Context(), []client.Object{{Type: "tree", Data: objs[1].Data}, {Type: "commit", Data: objs[2].Data}})
	if err != nil {
		t.Fatal(err)
	}
	sha := names[1]
	free := make(chan struct{})
	r.set(func(_ http.ResponseWriter, q *http.Request) bool {
		if strings.HasPrefix(q.URL.Path, "/v1/vcs/blobs/") {
			<-free
		}
		return false
	})
	want := map[string]string{"home": "east", "commit": sha, "retry_after_ms": "3000"}
	for range 3 {
		_, err := node.SwapRef(t.Context(), "topic", 0, sha)
		failsWith(t, err, 503, api.CodeHomePushing, want)
	}
	close(free)
	for {
		_, err = node.SwapRef(t.Context(), "topic", 0, sha)
		if err == nil {
			break
		}
		failsWith(t, err, 503, api.CodeHomePushing, want)
	}
	if n := r.uploads(); n != 2 || r.atHome("topic").Commit != sha {
		t.Errorf("%d uploads of one commit, want one blob and one pack; the home has %+v", n, r.atHome("topic"))
	}

	r = newRig(t)
	node = r.node(1)
	sha = r.store(node, "late")[2]
	r.set(func(_ http.ResponseWriter, q *http.Request) bool {
		if strings.HasPrefix(q.URL.Path, "/v1/vcs/packs/") {
			r.node(2)
		}
		return false
	})
	_, err = node.SwapRef(t.Context(), "topic", 0, sha)
	failsWith(t, err, 409, api.CodeClaimLost, nil)
	if calls, _ := r.seen(); slices.ContainsFunc(calls, func(c string) bool { return strings.HasPrefix(c, "PUT /v1/vcs/refs/") }) {
		t.Errorf("calls = %v, want no write of a ref for the lost claim", calls)
	}
}

type countedMeta struct {
	meta.Store
	mu    sync.Mutex
	calls []string
}

func (m *countedMeta) note(name string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls = append(m.calls, name)
}

func (m *countedMeta) Live(ctx context.Context, ws string, epoch uint64, repo string) error {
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
	r := newRigOn(t, testserver.WithMeta(store))
	here := "gh:acme/widgets"
	if _, err := r.operator().Claim(t.Context(), "ws2", api.ClaimRequest{Epoch: 1, Owner: "o", Repo: here}); err != nil {
		t.Fatal(err)
	}
	node := client.New(r.near.URL, client.StaticGrant(r.near.NodeGrant(t, "ws2", 1, here)), patient)
	sha := r.store(node, "here")[2]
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
}
