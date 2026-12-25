package homereads_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.majorcontext.com/tools/testcount"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/identity/devicekey"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/testhook"
	"go.majorcontext.com/motte/signing"
	"go.majorcontext.com/motte/testserver"
)

const (
	path = "repo_00000000000000000000000001"
	repo = "native:" + path
)

// patient lets a call take as long as a loaded machine needs: the tests set their time limits at the server.
var patient = client.WithBudget(0)

// rig is a repository on two servers. The refs live at home, and near reaches home only through front.
type rig struct {
	t          *testing.T
	home, near *testserver.Server
	key        grant.Signer
	front      string
	mu         sync.Mutex
	// gate, when set, sees each call to home first and answers it when it returns true.
	gate  func(w http.ResponseWriter, r *http.Request) bool
	calls []string
	haves [][]string
	// sent are the names of the objects of the packs that near sent to home.
	sent []string
	// skipped is how far the clock of both servers is ahead.
	skipped atomic.Int64
	keys    *devicekey.Verifier
}

func (r *rig) now() time.Time { return time.Now().Add(time.Duration(r.skipped.Load())) }

func newRig(t *testing.T, opts ...testserver.Option) *rig {
	t.Helper()
	return newRigOn(t, testserver.InMemory(), opts...)
}

// newRigOn is newRig with the metadata of the server that reads from home in near.
func newRigOn(t *testing.T, near testserver.Option, opts ...testserver.Option) *rig {
	t.Helper()
	return newRigWith(t, near, api.PutRepoRequest{Name: "n", Owner: "o", Home: "east", Guards: &api.HomeGuards{}}, opts...)
}

func newRigWith(t *testing.T, near testserver.Option, repoOfNear api.PutRepoRequest, opts ...testserver.Option) *rig {
	t.Helper()
	r := &rig{t: t}
	testcount.Add(t, testcount.Servers)
	front := httptest.NewServer(http.HandlerFunc(r.serve))
	t.Cleanup(front.Close)
	r.front = front.URL
	priv, err := signing.Generate()
	if err != nil {
		t.Fatal(err)
	}
	r.key = grant.Signer{Kid: signing.KeyID("sk_", priv.Public()), Key: priv}
	v := &devicekey.Verifier{Now: r.now}
	r.home = testserver.Start(t, testserver.InMemory(), testserver.WithNow(r.now), testserver.WithAudience(front.URL), testserver.WithDeviceKeys(v))
	v.Keys = testhook.Of(r.home).Meta
	r.keys = v
	r.near = testserver.Start(t, append([]testserver.Option{near, testserver.WithNow(r.now), testserver.WithHistory(), testserver.WithHomeAt("east", front.URL, r.key)}, opts...)...)
	op := client.New(r.home.URL, client.StaticGrant(r.home.OperatorGrant(t)), patient)
	if err := op.PutRepo(t.Context(), path, api.PutRepoRequest{Name: "n", Owner: "o"}); err != nil {
		t.Fatal(err)
	}
	if _, err := op.CreateKey(t.Context(), api.CreateKeyRequest{Principal: "west", PublicKey: base64.StdEncoding.EncodeToString(priv.Public().Raw()), Class: "server", Scopes: []string{"read", "write"}, Repos: []string{repo}}); err != nil {
		t.Fatal(err)
	}
	if err := r.operator().PutRepo(t.Context(), path, repoOfNear); err != nil {
		t.Fatal(err)
	}
	return r
}

func (r *rig) operator() *client.Client {
	return client.New(r.near.URL, client.StaticGrant(r.near.OperatorGrant(r.t)), patient)
}

func (r *rig) set(gate func(w http.ResponseWriter, q *http.Request) bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.gate, r.calls, r.haves, r.sent = gate, nil, nil, nil
}

func (r *rig) seen() ([]string, [][]string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.calls), slices.Clone(r.haves)
}

func (r *rig) serve(w http.ResponseWriter, q *http.Request) {
	body, _ := io.ReadAll(q.Body)
	q.Body = io.NopCloser(bytes.NewReader(body))
	r.mu.Lock()
	gate := r.gate
	r.calls = append(r.calls, q.Method+" "+q.URL.Path)
	if strings.HasPrefix(q.URL.Path, "/v1/vcs/packs/") {
		var req api.ImportPackRequest
		_ = json.Unmarshal(body, &req)
		pack, _ := base64.StdEncoding.DecodeString(req.Pack)
		objs, _ := gitpack.Unpack(q.Context(), pack, nil)
		for _, o := range objs {
			r.sent = append(r.sent, gitpack.Hash(o.Type, o.Data).String())
		}
	}
	if q.URL.Path == "/v1/vcs/copy" {
		var req api.CopyRequest
		_ = json.Unmarshal(body, &req)
		r.haves = append(r.haves, req.Have)
	}
	r.mu.Unlock()
	if gate == nil || !gate(w, q) {
		r.forward(w, q, nil)
	}
}

// forward answers with the answer of home. keep, when set, sees each frame of a copy; an error of it cuts the answer.
func (r *rig) forward(w http.ResponseWriter, q *http.Request, keep func(i int, f *api.HistoryFrame) (bool, error)) {
	out, _ := http.NewRequestWithContext(q.Context(), q.Method, r.home.URL+q.URL.RequestURI(), q.Body)
	out.Header, out.ContentLength = q.Header.Clone(), q.ContentLength
	resp, err := http.DefaultClient.Do(out)
	if err != nil {
		panic(http.ErrAbortHandler)
	}
	defer resp.Body.Close()
	for k, vs := range resp.Header {
		w.Header()[k] = vs
	}
	w.WriteHeader(resp.StatusCode)
	if keep == nil {
		_, _ = io.Copy(w, resp.Body)
		return
	}
	in := bufio.NewReader(resp.Body)
	for i := 0; ; i++ {
		f, err := api.ReadHistoryFrame(in)
		if err != nil {
			panic(http.ErrAbortHandler)
		}
		if f.Tag == api.FrameEnd {
			_ = api.WriteEndFrame(w)
			return
		}
		ok, err := keep(i, &f)
		if err != nil {
			_ = http.NewResponseController(w).Flush()
			panic(http.ErrAbortHandler)
		}
		if ok {
			_ = api.WriteHistoryFrame(w, f.Tag, f.Data)
		}
	}
}

func (r *rig) reader() *client.Client {
	return client.New(r.near.URL, client.StaticGrant(r.near.ReadGrant(r.t, repo)), patient)
}

func (r *rig) importTo(c *client.Client, objs []gitpack.Object) {
	r.t.Helper()
	pack, idx, _ := gitpack.Build(objs)
	sum := sha256.Sum256(pack)
	if err := c.ImportPack(r.t.Context(), hex.EncodeToString(sum[:]), idx, pack); err != nil {
		r.t.Fatal(err)
	}
}

func (r *rig) push(objs []gitpack.Object, ref, sha string) {
	r.t.Helper()
	r.importTo(client.New(r.home.URL, client.StaticGrant(r.home.ImportGrant(r.t, repo)), patient), objs)
	c := client.New(r.home.URL, client.StaticGrant(r.home.MergeGrant(r.t, repo)), patient)
	cur, err := c.Ref(r.t.Context(), ref)
	if err != nil && !errors.Is(err, client.ErrNotFound) {
		r.t.Fatal(err)
	}
	if _, err := c.SwapRef(r.t.Context(), ref, cur.Generation, sha); err != nil {
		r.t.Fatal(err)
	}
}

func (r *rig) holds(sha string) bool {
	r.t.Helper()
	has, err := r.reader().Has(r.t.Context(), []string{sha})
	if err != nil {
		r.t.Fatal(err)
	}
	return has[0]
}

// commitOn returns the objects of a commit with one file.
func commitOn(content string, parents ...string) ([]gitpack.Object, string) {
	return commitWith("100644", content, parents...)
}

func commitWith(mode, content string, parents ...string) ([]gitpack.Object, string) {
	blob := gitpack.Object{Type: gitpack.Blob, Data: []byte(content)}
	sha := gitpack.Hash(gitpack.Blob, blob.Data)
	tree := gitpack.Object{Type: gitpack.Tree, Data: append([]byte(mode+" f\x00"), sha[:]...)}
	var b strings.Builder
	fmt.Fprintf(&b, "tree %s\n", gitpack.Hash(gitpack.Tree, tree.Data))
	for _, p := range parents {
		fmt.Fprintf(&b, "parent %s\n", p)
	}
	b.WriteString("author a <a@example.com> 1700000000 +0000\ncommitter a <a@example.com> 1700000000 +0000\n\nc\n")
	c := gitpack.Object{Type: gitpack.Commit, Data: []byte(b.String())}
	return []gitpack.Object{blob, tree, c}, gitpack.Hash(gitpack.Commit, c.Data).String()
}

func (r *rig) line(n int, parent string) string {
	r.t.Helper()
	var objs []gitpack.Object
	for i := range n {
		var parents []string
		if parent != "" {
			parents = []string{parent}
		}
		add, sha := commitOn(fmt.Sprint(i, parent), parents...)
		objs, parent = append(objs, add...), sha
	}
	r.push(objs, "topic", parent)
	return parent
}

func failsWith(t *testing.T, err error, status int, code api.Code, details map[string]string) {
	t.Helper()
	var ce *client.Error
	if !errors.As(err, &ce) || ce.Status != status || ce.Code != code {
		t.Fatalf("error = %v, want status %d code %s", err, status, code)
	}
	for k, want := range details {
		if got := fmt.Sprint(ce.Details[k]); got != want {
			t.Errorf("details of %s have %s = %q, want %q", code, k, got, want)
		}
	}
}

func answerNothing(w http.ResponseWriter, _ *http.Request) bool {
	w.WriteHeader(http.StatusBadGateway)
	return true
}

// TestARefReadGivesTheTipOfTheHomeWithItsHistory covers an old tip after a move at the home, a tip whose commit is not
// here yet, and a held commit that needs the home.
func TestARefReadGivesTheTipOfTheHomeWithItsHistory(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	ctx, c := t.Context(), r.reader()
	one := r.line(3, "")
	ref, err := c.Ref(ctx, "topic")
	if err != nil || ref.Commit != one || ref.Generation == 0 {
		t.Fatalf("ref = %+v, %v, want %s", ref, err, one)
	}
	if walk, err := c.CommitWalk(ctx, one, 10); err != nil || len(walk) != 3 {
		t.Fatalf("walk = %d commits, %v", len(walk), err)
	}
	if f, err := c.File(ctx, repo, one, "f"); err != nil || !strings.HasPrefix(string(f), "2") {
		t.Errorf("file = %q, %v", f, err)
	}
	two := r.line(1, one)
	r.set(nil)
	if ref, err = c.Ref(ctx, "topic"); err != nil || ref.Commit != two {
		t.Fatalf("ref after a move = %+v, %v, want %s", ref, err, two)
	}
	if _, haves := r.seen(); len(haves) != 1 || !slices.Equal(haves[0], []string{one}) {
		t.Errorf("haves = %v, want one copy from %s", haves, one)
	}
	side, sideSHA := commitOn("side", one)
	r.push(side, "side", sideSHA)
	refs, err := c.Refs(ctx)
	if err != nil || len(refs) != 3 || r.holds(sideSHA) {
		t.Errorf("refs = %+v, %v, and the list copied a commit: %v", refs, err, r.holds(sideSHA))
	}
	if commit, err := c.Commit(ctx, sideSHA); err != nil || !slices.Equal(commit.Parents, []string{one}) {
		t.Errorf("commit = %+v, %v", commit, err)
	}
	tag := gitpack.Object{Type: gitpack.Tag, Data: []byte("object " + two + "\ntype commit\ntag v1\ntagger a <a@example.com> 1700000000 +0000\n\nv1\n")}
	tagSHA := gitpack.Hash(gitpack.Tag, tag.Data).String()
	absent := strings.Repeat("a", 40)
	_, err = c.Commit(ctx, absent)
	failsWith(t, err, 404, api.CodeNotFound, nil)
	_, err = c.Ref(ctx, "none")
	failsWith(t, err, 404, api.CodeNotFound, nil)
	r.push([]gitpack.Object{tag}, "refs/heads-of/none", two)
	if _, err := c.Commit(ctx, tagSHA); err == nil || !r.holds(tagSHA) {
		t.Errorf("a read of a tag = %v, held %v", err, r.holds(tagSHA))
	}

	r.set(answerNothing)
	want := map[string]string{"home": "east", "reason": "failed", "retry_after_ms": "3000"}
	_, err = c.Ref(ctx, "topic")
	failsWith(t, err, 503, api.CodeHomeUnavailable, want)
	_, err = c.Refs(ctx)
	failsWith(t, err, 503, api.CodeHomeUnavailable, want)
	_, err = c.Commit(ctx, absent)
	failsWith(t, err, 503, api.CodeHomeUnavailable, want)
	before, _ := r.seen()
	if _, err := c.Commit(ctx, two); err != nil {
		t.Errorf("a held commit with the home down: %v", err)
	}
	r.holds(absent)
	if _, err := c.Blobs(ctx, []string{absent}); err == nil {
		t.Error("a blob that no server has = no error")
	}
	if after, _ := r.seen(); len(after) != len(before) {
		t.Errorf("a held commit, a has or a blob read called the home: %v", after[len(before):])
	}
}

// TestACopyThatIsCutGoesOnFromTheLastWindow covers a restart from nothing, and a held commit without its history.
func TestACopyThatIsCutGoesOnFromTheLastWindow(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	tip := r.line(1500, "")
	r.set(func(w http.ResponseWriter, q *http.Request) bool {
		if q.URL.Path != "/v1/vcs/copy" {
			return false
		}
		windows := 0
		r.forward(w, q, func(_ int, f *api.HistoryFrame) (bool, error) {
			if windows == 1 {
				return false, errors.New("cut")
			}
			if f.Tag == api.FrameHistoryWindow {
				windows++
			}
			return true, nil
		})
		return true
	})
	_, err := r.reader().Commit(t.Context(), tip)
	failsWith(t, err, 503, api.CodeHomeUnavailable, map[string]string{"reason": "unreachable"})
	r.set(nil)
	if walk, err := r.reader().CommitWalk(t.Context(), tip, 2000); err != nil || len(walk) != 1500 {
		t.Fatalf("walk = %d commits, %v", len(walk), err)
	}
	if _, haves := r.seen(); len(haves) != 2 || len(haves[1]) != 1 {
		t.Errorf("the haves of the second copy = %v, want a commit of the first", haves)
	}
}

// TestContentThatIsNotWhatTheHistoryNamesIsNeverHeld covers a home that leaves an object out or changes it.
func TestContentThatIsNotWhatTheHistoryNamesIsNeverHeld(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	objs, sha := commitOn("good")
	r.push(objs, "topic", sha)
	r.set(func(w http.ResponseWriter, q *http.Request) bool {
		if q.URL.Path != "/v1/vcs/copy" {
			return false
		}
		r.forward(w, q, func(_ int, f *api.HistoryFrame) (bool, error) {
			if f.Tag == api.FrameHistoryPack {
				bad := slices.Clone(objs)
				bad[0].Data = []byte("evil")
				f.Data, _, _ = gitpack.Build(bad)
			}
			return true, nil
		})
		return true
	})
	want := map[string]string{"home": "east", "reason": "bad_content", "commit": sha, "object": gitpack.Hash(gitpack.Blob, []byte("good")).String()}
	for range 2 {
		_, err := r.reader().Commit(t.Context(), sha)
		failsWith(t, err, 503, api.CodeHomeUnavailable, want)
	}
	if calls, _ := r.seen(); len(calls) != 1 {
		t.Errorf("calls = %v, want one copy and then a pause", calls)
	}
	if r.holds(sha) {
		t.Error("the server holds the commit without its blob")
	}
	resp, err := http.Get(r.near.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if text, _ := io.ReadAll(resp.Body); !strings.Contains(string(text), `motte_home_bad_content_total{home="east"} 1`) {
		t.Error("the metrics do not count the copy")
	}
}

// TestAPartOfACopyThatIsWrongIsBadContent covers a home that sends a tree with no blob, or a tag with no commit, which a
// later pack could build on, one that names a large blob which it lacks, and one that sends a frame out of shape.
func TestAPartOfACopyThatIsWrongIsBadContent(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	objs, sha := commitOn("good")
	r.push(objs, "topic", sha)
	blob := gitpack.Hash(gitpack.Blob, objs[0].Data).String()
	tag := gitpack.Object{Type: gitpack.Tag, Data: []byte("object " + sha + "\ntype commit\ntag v1\n\nm\n")}
	pack := func(objs ...gitpack.Object) api.HistoryFrame {
		data, _, _ := gitpack.Build(objs)
		return api.HistoryFrame{Tag: api.FrameHistoryPack, Data: data}
	}
	odd, oddSHA := commitWith("xxxxxx", "good")
	typed, typedSHA := commitWith("40000", "good")
	onBlob, onBlobSHA := commitOn("good", blob)
	for name, tc := range map[string]struct {
		part   api.HistoryFrame
		object any
	}{
		"a tree": {pack(objs[1]), blob}, "a commit": {pack(objs[2]), gitpack.Hash(gitpack.Tree, objs[1].Data).String()}, "a tag": {pack(tag), sha},
		"a large blob": {api.HistoryFrame{Tag: api.FrameHistoryLarge, Data: []byte(`{"blobs":["` + strings.Repeat("a", 40) + `"]}`)}, strings.Repeat("a", 40)},
		"a mode":       {pack(odd...), nil},
		"a subtree":    {pack(typed...), blob},
		"a parent":     {pack(onBlob...), blob},
		"a held blob":  {pack(typed[1:]...), blob},
		"no JSON":      {api.HistoryFrame{Tag: api.FrameHistoryWindow, Data: []byte("{")}, nil},
		"no such tag":  {api.HistoryFrame{Tag: 99}, nil},
	} {
		near := testserver.Start(t, testserver.InMemory(), testserver.WithHistory(), testserver.WithHomeAt("east", r.front, r.key))
		if err := client.New(near.URL, client.StaticGrant(near.OperatorGrant(t)), patient).PutRepo(t.Context(), path, api.PutRepoRequest{Name: "n", Owner: "o", Home: "east", Guards: &api.HomeGuards{}}); err != nil {
			t.Fatal(err)
		}
		r.set(func(w http.ResponseWriter, q *http.Request) bool {
			if q.URL.Path != "/v1/vcs/copy" {
				return false
			}
			r.forward(w, q, func(_ int, f *api.HistoryFrame) (bool, error) {
				if f.Tag == api.FrameHistoryPack {
					if name == "a held blob" {
						first := pack(typed[0])
						_ = api.WriteHistoryFrame(w, first.Tag, first.Data)
					}
					*f = tc.part
				}
				return true, nil
			})
			return true
		})
		reader := client.New(near.URL, client.StaticGrant(near.ReadGrant(t, repo)), patient)
		_, err := reader.Commit(t.Context(), sha)
		t.Log(name)
		failsWith(t, err, 503, api.CodeHomeUnavailable, map[string]string{"reason": "bad_content", "object": fmt.Sprint(tc.object)})
		if has, err := reader.Has(t.Context(), []string{oddSHA, typedSHA, onBlobSHA}); err != nil || slices.Contains(has, true) {
			t.Errorf("the server holds a commit that no walk can read: %v, %v", has, err)
		}
	}
}

// TestACommitThatIsBrokenAtTheHomeIsBadContent covers a hole and a tree with no readable mode in the store of the home,
// which a reader must not take for a commit that does not exist, and an old mode, which a copy must not refuse.
func TestACommitThatIsBrokenAtTheHomeIsBadContent(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		mode string
		from int
		ok   bool
	}{{"100644", 1, false}, {"xxxxxx", 0, false}, {"40000", 0, false}, {"100664", 0, true}} {
		r := newRig(t)
		objs, sha := commitWith(tc.mode, "old")
		r.push(objs[tc.from:], "topic", sha)
		_, err := r.reader().Commit(t.Context(), sha)
		if !tc.ok {
			failsWith(t, err, 503, api.CodeHomeUnavailable, map[string]string{"reason": "bad_content", "commit": sha})
		} else if err != nil {
			t.Errorf("a commit with the mode %s: %v", tc.mode, err)
		}
	}
}

// TestATagOfABlobIsAFileAndNeverACommit covers a tag of a blob: a copy takes it where a file entry names it, as the
// walk of the home does, and not as the commit that a reader asks for.
func TestATagOfABlobIsAFileAndNeverACommit(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	blob := gitpack.Object{Type: gitpack.Blob, Data: []byte("good")}
	tag := gitpack.Object{Type: gitpack.Tag, Data: []byte("object " + gitpack.Hash(blob.Type, blob.Data).String() + "\ntype blob\ntag v1\n\nm\n")}
	blobSHA, tagSHA := gitpack.Hash(blob.Type, blob.Data), gitpack.Hash(tag.Type, tag.Data)
	objs, _ := commitOn("good")
	objs[1].Data = append(append([]byte("100644 f\x00"), blobSHA[:]...), append([]byte("100644 t\x00"), tagSHA[:]...)...)
	objs[2].Data = append([]byte("tree "+gitpack.Hash(gitpack.Tree, objs[1].Data).String()), objs[2].Data[45:]...)
	sha := gitpack.Hash(gitpack.Commit, objs[2].Data).String()
	r.set(func(w http.ResponseWriter, q *http.Request) bool {
		if q.URL.Path != "/v1/vcs/copy" {
			return false
		}
		data, _, _ := gitpack.Build([]gitpack.Object{blob, tag})
		w.Header().Set("Content-Type", api.CopyType)
		_ = api.WriteHistoryFrame(w, api.FrameCopyChain, []byte(`{"commits":[]}`))
		_ = api.WriteHistoryFrame(w, api.FrameHistoryPack, data)
		_ = api.WriteHistoryFrame(w, api.FrameHistoryWindow, []byte(`{"commits":0,"complete":true}`))
		_ = api.WriteEndFrame(w)
		return true
	})
	_, err := r.reader().Commit(t.Context(), tagSHA.String())
	failsWith(t, err, 503, api.CodeHomeUnavailable, map[string]string{"reason": "bad_content", "object": blobSHA.String()})
	if r.holds(tagSHA.String()) {
		t.Error("the server holds a tag of a blob as the commit of a reader")
	}

	r = newRig(t)
	r.push(append(objs, tag), "topic", sha)
	if _, err := r.reader().Commit(t.Context(), sha); err != nil {
		t.Errorf("a commit with a file entry that names a tag: %v", err)
	}
}

// TestARequestStopsWaitingAndTheCopyGoesOn covers a caller that reads "missing" while the copy runs.
func TestARequestStopsWaitingAndTheCopyGoesOn(t *testing.T) {
	t.Parallel()
	r := newRig(t, testserver.WithLimits(testserver.Limits{HomeWait: time.Millisecond}))
	objs, sha := commitOn("slow")
	r.push(objs, "topic", sha)
	free, served := make(chan struct{}), make(chan struct{})
	r.set(func(w http.ResponseWriter, q *http.Request) bool {
		if q.URL.Path != "/v1/vcs/copy" {
			return false
		}
		<-free
		r.forward(w, q, nil)
		close(served)
		return true
	})
	want := map[string]string{"home": "east", "commit": sha, "retry_after_ms": "3000"}
	for range 3 {
		_, err := r.reader().Ref(t.Context(), "topic")
		failsWith(t, err, 503, api.CodeHomeCopying, want)
		_, err = r.reader().Commit(t.Context(), sha)
		failsWith(t, err, 503, api.CodeHomeCopying, want)
	}
	close(free)
	<-served
	for !r.holds(sha) {
		if t.Context().Err() != nil {
			t.Fatal(context.Cause(t.Context()))
		}
	}
	calls, _ := r.seen()
	if n := len(slices.DeleteFunc(calls, func(c string) bool { return c != "POST /v1/vcs/copy" })); n != 1 {
		t.Errorf("%d copies of one commit, want 1", n)
	}
}

// TestAHomeThatRefusesOrStallsHasAReasonOfItsOwn covers a stalled home that holds a read, and a lost key that reads as
// a missing ref. A large blob comes beside the packs.
func TestAHomeThatRefusesOrStallsHasAReasonOfItsOwn(t *testing.T) {
	t.Parallel()
	r := newRig(t, testserver.WithLimits(testserver.Limits{HomeCall: 100 * time.Millisecond}))
	r.set(func(_ http.ResponseWriter, q *http.Request) bool { <-q.Context().Done(); return true })
	_, err := r.reader().Ref(t.Context(), "topic")
	failsWith(t, err, 503, api.CodeHomeUnavailable, map[string]string{"reason": "timeout"})
	r.set(func(w http.ResponseWriter, _ *http.Request) bool { w.WriteHeader(http.StatusUnauthorized); return true })
	_, err = r.reader().Ref(t.Context(), "topic")
	failsWith(t, err, 503, api.CodeHomeUnavailable, map[string]string{"reason": "refused"})

	big := make([]byte, gitpack.MaxObjectBytes+1)
	blob := gitpack.Hash(gitpack.Blob, big)
	if err := client.New(r.home.URL, client.StaticGrant(r.home.ImportGrant(t, repo)), patient).PutBlob(t.Context(), blob.String(), int64(len(big)), bytes.NewReader(big)); err != nil {
		t.Fatal(err)
	}
	objs, _ := commitOn("small")
	objs[1].Data = append(objs[1].Data, append([]byte("100644 g\x00"), blob[:]...)...)
	objs[2].Data = bytes.Replace(objs[2].Data, objs[2].Data[5:45], []byte(gitpack.Hash(gitpack.Tree, objs[1].Data).String()), 1)
	sha := gitpack.Hash(gitpack.Commit, objs[2].Data).String()
	r.push(objs, "topic", sha)
	r.set(nil)
	if _, err := r.reader().Commit(t.Context(), sha); err != nil || !r.holds(blob.String()) {
		t.Errorf("a commit with a large blob: %v, blob held %v", err, r.holds(blob.String()))
	}
}

// TestTheCopyRouteServesOnlyAnotherServer covers a person or a node that reads whole histories through the route.
func TestTheCopyRouteServesOnlyAnotherServer(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	sha := r.line(1, "")
	for _, token := range []string{r.home.ReadGrant(t, repo), r.home.OperatorGrant(t), r.home.WriteGrant(t, repo)} {
		err := client.New(r.home.URL, client.StaticGrant(token), patient).CopyCommit(t.Context(), sha, nil, nil)
		failsWith(t, err, 403, api.CodeRepoForbidden, nil)
	}
}
