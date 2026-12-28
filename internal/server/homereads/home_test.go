package homereads_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/identity/devicekey"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/server/hometest"
	"go.majorcontext.com/motte/internal/testhook"
	"go.majorcontext.com/motte/signing"
	"go.majorcontext.com/motte/testserver"
)

// TestARefReadGivesTheTipOfTheHomeWithItsHistory covers an old tip after a move at the home, a tip whose commit is not
// here yet, and a held commit that needs the home.
func TestARefReadGivesTheTipOfTheHomeWithItsHistory(t *testing.T) {
	t.Parallel()
	r := hometest.New(t)
	ctx, c := t.Context(), r.Reader()
	one := r.Line(3, "")
	ref, err := c.Ref(ctx, "topic")
	if err != nil || ref.Commit != one || ref.Generation == 0 {
		t.Fatalf("ref = %+v, %v, want %s", ref, err, one)
	}
	if walk, err := c.CommitWalk(ctx, one, 10); err != nil || len(walk) != 3 {
		t.Fatalf("walk = %d commits, %v", len(walk), err)
	}
	if f, err := c.File(ctx, hometest.Repo, one, "f"); err != nil || !strings.HasPrefix(string(f), "2") {
		t.Errorf("file = %q, %v", f, err)
	}
	two := r.Line(1, one)
	r.Set(nil)
	if ref, err = c.Ref(ctx, "topic"); err != nil || ref.Commit != two {
		t.Fatalf("ref after a move = %+v, %v, want %s", ref, err, two)
	}
	if _, haves := r.Seen(); len(haves) != 1 || !slices.Equal(haves[0], []string{one}) {
		t.Errorf("haves = %v, want one copy from %s", haves, one)
	}
	side, sideSHA := hometest.CommitOn("side", one)
	r.Push(side, "side", sideSHA)
	refs, err := c.Refs(ctx)
	if err != nil || len(refs) != 3 || r.Holds(sideSHA) {
		t.Errorf("refs = %+v, %v, and the list copied a commit: %v", refs, err, r.Holds(sideSHA))
	}
	if commit, err := c.Commit(ctx, sideSHA); err != nil || !slices.Equal(commit.Parents, []string{one}) {
		t.Errorf("commit = %+v, %v", commit, err)
	}
	tag := gitpack.Object{Type: gitpack.Tag, Data: []byte("object " + two + "\ntype commit\ntag v1\ntagger a <a@example.com> 1700000000 +0000\n\nv1\n")}
	tagSHA := gitpack.Hash(gitpack.Tag, tag.Data).String()
	absent := strings.Repeat("a", 40)
	_, err = c.Commit(ctx, absent)
	hometest.FailsWith(t, err, 404, api.CodeNotFound, nil)
	_, err = c.Ref(ctx, "none")
	hometest.FailsWith(t, err, 404, api.CodeNotFound, nil)
	r.Push([]gitpack.Object{tag}, "refs/heads-of/none", two)
	if _, err := c.Commit(ctx, tagSHA); err == nil || !r.Holds(tagSHA) {
		t.Errorf("a read of a tag = %v, held %v", err, r.Holds(tagSHA))
	}

	r.Set(hometest.AnswerNothing)
	want := map[string]string{"home": "east", "reason": "failed", "retry_after_ms": "3000"}
	_, err = c.Ref(ctx, "topic")
	hometest.FailsWith(t, err, 503, api.CodeHomeUnavailable, want)
	_, err = c.Refs(ctx)
	hometest.FailsWith(t, err, 503, api.CodeHomeUnavailable, want)
	_, err = c.Commit(ctx, absent)
	hometest.FailsWith(t, err, 503, api.CodeHomeUnavailable, want)
	before, _ := r.Seen()
	if _, err := c.Commit(ctx, two); err != nil {
		t.Errorf("a held commit with the home down: %v", err)
	}
	r.Holds(absent)
	if _, err := c.Blobs(ctx, []string{absent}); err == nil {
		t.Error("a blob that no server has = no error")
	}
	if after, _ := r.Seen(); len(after) != len(before) {
		t.Errorf("a held commit, a has or a blob read called the home: %v", after[len(before):])
	}
}

// TestACopyThatIsCutGoesOnFromTheLastWindow covers a restart from nothing, and a held commit without its history.
func TestACopyThatIsCutGoesOnFromTheLastWindow(t *testing.T) {
	t.Parallel()
	r := hometest.New(t)
	tip := r.Line(1500, "")
	r.Set(func(w http.ResponseWriter, q *http.Request) bool {
		if q.URL.Path != "/v1/vcs/copy" {
			return false
		}
		windows := 0
		r.Forward(w, q, func(_ int, f *api.HistoryFrame) (bool, error) {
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
	_, err := r.Reader().Commit(t.Context(), tip)
	hometest.FailsWith(t, err, 503, api.CodeHomeUnavailable, map[string]string{"reason": "unreachable"})
	r.Set(nil)
	if walk, err := r.Reader().CommitWalk(t.Context(), tip, 2000); err != nil || len(walk) != 1500 {
		t.Fatalf("walk = %d commits, %v", len(walk), err)
	}
	if _, haves := r.Seen(); len(haves) != 2 || len(haves[1]) != 1 {
		t.Errorf("the haves of the second copy = %v, want a commit of the first", haves)
	}
}

// TestContentThatIsNotWhatTheHistoryNamesIsNeverHeld covers a home that leaves an object out or changes it.
func TestContentThatIsNotWhatTheHistoryNamesIsNeverHeld(t *testing.T) {
	t.Parallel()
	r := hometest.New(t)
	objs, sha := hometest.CommitOn("good")
	r.Push(objs, "topic", sha)
	r.Set(func(w http.ResponseWriter, q *http.Request) bool {
		if q.URL.Path != "/v1/vcs/copy" {
			return false
		}
		r.Forward(w, q, func(_ int, f *api.HistoryFrame) (bool, error) {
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
		_, err := r.Reader().Commit(t.Context(), sha)
		hometest.FailsWith(t, err, 503, api.CodeHomeUnavailable, want)
	}
	if calls, _ := r.Seen(); len(calls) != 1 {
		t.Errorf("calls = %v, want one copy and then a pause", calls)
	}
	if r.Holds(sha) {
		t.Error("the server holds the commit without its blob")
	}
	resp, err := http.Get(r.Near.URL + "/metrics")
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
	r := hometest.New(t)
	objs, sha := hometest.CommitOn("good")
	r.Push(objs, "topic", sha)
	blob := gitpack.Hash(gitpack.Blob, objs[0].Data).String()
	tag := gitpack.Object{Type: gitpack.Tag, Data: []byte("object " + sha + "\ntype commit\ntag v1\n\nm\n")}
	pack := func(objs ...gitpack.Object) api.HistoryFrame {
		data, _, _ := gitpack.Build(objs)
		return api.HistoryFrame{Tag: api.FrameHistoryPack, Data: data}
	}
	odd, oddSHA := hometest.CommitWith("xxxxxx", "good")
	typed, typedSHA := hometest.CommitWith("40000", "good")
	onBlob, onBlobSHA := hometest.CommitOn("good", blob)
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
		near := testserver.Start(t, testserver.InMemory(), testserver.WithHistory(), testserver.WithHomeAt("east", r.Front, r.Key))
		if err := client.New(near.URL, client.StaticGrant(near.OperatorGrant(t)), hometest.Patient).PutRepo(t.Context(), hometest.Path, api.PutRepoRequest{Name: "n", Owner: "o", Home: "east", Guards: &api.HomeGuards{}}); err != nil {
			t.Fatal(err)
		}
		r.Set(func(w http.ResponseWriter, q *http.Request) bool {
			if q.URL.Path != "/v1/vcs/copy" {
				return false
			}
			r.Forward(w, q, func(_ int, f *api.HistoryFrame) (bool, error) {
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
		reader := client.New(near.URL, client.StaticGrant(near.ReadGrant(t, hometest.Repo)), hometest.Patient)
		_, err := reader.Commit(t.Context(), sha)
		t.Log(name)
		hometest.FailsWith(t, err, 503, api.CodeHomeUnavailable, map[string]string{"reason": "bad_content", "object": fmt.Sprint(tc.object)})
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
		r := hometest.New(t)
		objs, sha := hometest.CommitWith(tc.mode, "old")
		r.Push(objs[tc.from:], "topic", sha)
		_, err := r.Reader().Commit(t.Context(), sha)
		if !tc.ok {
			hometest.FailsWith(t, err, 503, api.CodeHomeUnavailable, map[string]string{"reason": "bad_content", "commit": sha})
		} else if err != nil {
			t.Errorf("a commit with the mode %s: %v", tc.mode, err)
		}
	}
}

// TestATagOfABlobIsAFileAndNeverACommit covers a tag of a blob: a copy takes it where a file entry names it, as the
// walk of the home does, and not as the commit that a reader asks for.
func TestATagOfABlobIsAFileAndNeverACommit(t *testing.T) {
	t.Parallel()
	r := hometest.New(t)
	blob := gitpack.Object{Type: gitpack.Blob, Data: []byte("good")}
	tag := gitpack.Object{Type: gitpack.Tag, Data: []byte("object " + gitpack.Hash(blob.Type, blob.Data).String() + "\ntype blob\ntag v1\n\nm\n")}
	blobSHA, tagSHA := gitpack.Hash(blob.Type, blob.Data), gitpack.Hash(tag.Type, tag.Data)
	objs, _ := hometest.CommitOn("good")
	objs[1].Data = append(append([]byte("100644 f\x00"), blobSHA[:]...), append([]byte("100644 t\x00"), tagSHA[:]...)...)
	objs[2].Data = append([]byte("tree "+gitpack.Hash(gitpack.Tree, objs[1].Data).String()), objs[2].Data[45:]...)
	sha := gitpack.Hash(gitpack.Commit, objs[2].Data).String()
	r.Set(func(w http.ResponseWriter, q *http.Request) bool {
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
	_, err := r.Reader().Commit(t.Context(), tagSHA.String())
	hometest.FailsWith(t, err, 503, api.CodeHomeUnavailable, map[string]string{"reason": "bad_content", "object": blobSHA.String()})
	if r.Holds(tagSHA.String()) {
		t.Error("the server holds a tag of a blob as the commit of a reader")
	}

	r = hometest.New(t)
	r.Push(append(objs, tag), "topic", sha)
	if _, err := r.Reader().Commit(t.Context(), sha); err != nil {
		t.Errorf("a commit with a file entry that names a tag: %v", err)
	}
}

// TestARequestStopsWaitingAndTheCopyGoesOn covers a caller that reads "missing" while the copy runs.
func TestARequestStopsWaitingAndTheCopyGoesOn(t *testing.T) {
	t.Parallel()
	r := hometest.New(t, testserver.WithLimits(testserver.Limits{HomeWait: time.Millisecond}))
	objs, sha := hometest.CommitOn("slow")
	r.Push(objs, "topic", sha)
	free, served := make(chan struct{}), make(chan struct{})
	r.Set(func(w http.ResponseWriter, q *http.Request) bool {
		if q.URL.Path != "/v1/vcs/copy" {
			return false
		}
		<-free
		r.Forward(w, q, nil)
		close(served)
		return true
	})
	want := map[string]string{"home": "east", "commit": sha, "retry_after_ms": "3000"}
	for range 3 {
		_, err := r.Reader().Ref(t.Context(), "topic")
		hometest.FailsWith(t, err, 503, api.CodeHomeCopying, want)
		_, err = r.Reader().Commit(t.Context(), sha)
		hometest.FailsWith(t, err, 503, api.CodeHomeCopying, want)
	}
	close(free)
	<-served
	for !r.Holds(sha) {
		if t.Context().Err() != nil {
			t.Fatal(context.Cause(t.Context()))
		}
	}
	calls, _ := r.Seen()
	if n := len(slices.DeleteFunc(calls, func(c string) bool { return c != "POST /v1/vcs/copy" })); n != 1 {
		t.Errorf("%d copies of one commit, want 1", n)
	}
}

// TestAHomeThatRefusesOrStallsHasAReasonOfItsOwn covers a stalled home that holds a read, and a lost key that reads as
// a missing ref. A large blob comes beside the packs.
func TestAHomeThatRefusesOrStallsHasAReasonOfItsOwn(t *testing.T) {
	t.Parallel()
	r := hometest.New(t, testserver.WithLimits(testserver.Limits{HomeCall: 100 * time.Millisecond}))
	r.Set(func(_ http.ResponseWriter, q *http.Request) bool { <-q.Context().Done(); return true })
	_, err := r.Reader().Ref(t.Context(), "topic")
	hometest.FailsWith(t, err, 503, api.CodeHomeUnavailable, map[string]string{"reason": "timeout"})
	r.Set(func(w http.ResponseWriter, _ *http.Request) bool { w.WriteHeader(http.StatusUnauthorized); return true })
	_, err = r.Reader().Ref(t.Context(), "topic")
	hometest.FailsWith(t, err, 503, api.CodeHomeUnavailable, map[string]string{"reason": "refused"})

	big := make([]byte, gitpack.MaxObjectBytes+1)
	blob := gitpack.Hash(gitpack.Blob, big)
	if err := client.New(r.Home.URL, client.StaticGrant(r.Home.ImportGrant(t, hometest.Repo)), hometest.Patient).PutBlob(t.Context(), blob.String(), int64(len(big)), bytes.NewReader(big)); err != nil {
		t.Fatal(err)
	}
	objs, _ := hometest.CommitOn("small")
	objs[1].Data = append(objs[1].Data, append([]byte("100644 g\x00"), blob[:]...)...)
	objs[2].Data = bytes.Replace(objs[2].Data, objs[2].Data[5:45], []byte(gitpack.Hash(gitpack.Tree, objs[1].Data).String()), 1)
	sha := gitpack.Hash(gitpack.Commit, objs[2].Data).String()
	r.Push(objs, "topic", sha)
	r.Set(nil)
	if _, err := r.Reader().Commit(t.Context(), sha); err != nil || !r.Holds(blob.String()) {
		t.Errorf("a commit with a large blob: %v, blob held %v", err, r.Holds(blob.String()))
	}
}

// TestTheCopyRouteServesOnlyAnotherServer covers a person or a node that reads whole histories through the route.
func TestTheCopyRouteServesOnlyAnotherServer(t *testing.T) {
	t.Parallel()
	r := hometest.New(t)
	sha := r.Line(1, "")
	for _, token := range []string{r.Home.ReadGrant(t, hometest.Repo), r.Home.OperatorGrant(t), r.Home.WriteGrant(t, hometest.Repo)} {
		err := client.New(r.Home.URL, client.StaticGrant(token), hometest.Patient).CopyCommit(t.Context(), sha, nil, nil)
		hometest.FailsWith(t, err, 403, api.CodeRepoForbidden, nil)
	}
}

// TestARegisteredKeyReadsFromTheHome covers the reads of a key for a repository whose home is another server, and a key
// without that repository, which must cause no call to the home.
func TestARegisteredKeyReadsFromTheHome(t *testing.T) {
	t.Parallel()
	v := &devicekey.Verifier{Now: time.Now}
	r := hometest.New(t, testserver.WithDeviceKeys(v), testserver.WithSearch())
	v.Keys = testhook.Of(r.Near).Meta
	signer := func(repo string) grant.Signer {
		priv, err := signing.Generate()
		if err != nil {
			t.Fatal(err)
		}
		k, err := r.Operator().CreateKey(t.Context(), api.CreateKeyRequest{Principal: "p@x.test", PublicKey: base64.StdEncoding.EncodeToString(priv.Public().Raw()), Class: "file", Scopes: []string{"read"}, Repos: []string{repo}})
		if err != nil {
			t.Fatal(err)
		}
		return grant.Signer{Kid: k.Kid, Key: priv}
	}
	objs, tip := hometest.CommitOn("needle")
	r.Push(objs, "topic", tip)
	blob, tree := gitpack.Hash(gitpack.Blob, objs[0].Data).String(), gitpack.Hash(gitpack.Tree, objs[1].Data).String()
	ask := func(s grant.Signer, granted, path string) (int, string) {
		method, body := "GET", ""
		if path == "search" {
			method, body = "POST", `{"commit":"`+tip+`","pattern":"needle"}`
		}
		tok, err := s.Mint(grant.Claims{Scope: grant.ScopeRead, Repo: granted, Exp: time.Now().Add(time.Minute).Unix()})
		if err != nil {
			t.Fatal(err)
		}
		req, _ := http.NewRequest(method, r.Near.URL+"/v1/vcs/"+path+"?repo="+url.QueryEscape(hometest.Repo), strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+tok)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		text, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(text)
	}
	paths := []string{"commits/" + tip, "refs", "refs/topic", "commit-walk/" + tip, "trees/" + tree, "tree-index/" + tree, "blobs/" + blob, "search"}
	const elsewhere = "native:repo_00000000000000000000000002"
	other := signer(elsewhere)
	r.Set(nil)
	for _, path := range paths {
		if status, _ := ask(other, hometest.Repo, path); status != 401 {
			t.Errorf("%s with a key without the repository answered %d, want 401", path, status)
		}
		if status, _ := ask(other, elsewhere, path); status != 403 {
			t.Errorf("%s with a grant of another repository answered %d, want 403", path, status)
		}
	}
	if calls, _ := r.Seen(); len(calls) != 0 {
		t.Errorf("the refused reads called the home: %v", calls)
	}
	reader := signer(hometest.Repo)
	for _, path := range paths {
		if status, body := ask(reader, hometest.Repo, path); status != 200 || strings.HasPrefix(path, "refs") && !strings.Contains(body, tip) {
			t.Errorf("%s answered %d %.200q, want 200", path, status, body)
		}
	}
	calls, haves := r.Seen()
	refs := slices.DeleteFunc(calls, func(c string) bool { return !strings.HasPrefix(c, "GET /v1/vcs/refs") })
	if len(refs) != 2 || len(haves) != 1 {
		t.Errorf("the reads made the ref calls %v and %d copies, want a call for each read of refs and one copy", refs, len(haves))
	}
}
