package historyroutes_test

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/quartz"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/testserver"
)

func historySetup(t *testing.T, start historyStart, opts ...testserver.Option) *env {
	t.Helper()
	e := newEnvOn(t, start(opts...))
	e.want(e.claim("ws1", 1, repoText), 200, "")
	return e
}

func TestContractHistory(t *testing.T) {
	onEveryHistoryBackend(t, map[string]func(*testing.T, historyStart){
		"scope":          historyScopeOnWarmAndColdPaths,
		"cursor pruning": diffCursorDoesNotPayAgainForWhatItSent,
		"merge base":     mergeBaseMatchesTheFullGraph,
		"bounds":         func(t *testing.T, start historyStart) { historyRequestsAreBounded(t, start, false) },
		"bounds warm-up": func(t *testing.T, start historyStart) { historyRequestsAreBounded(t, start, true) },
		"additive":       historyRoutesAreAdditiveAndACallerFallsBack,
	}, map[string]func(*testing.T, *historyShared){
		"cursor bytes":      diffCursorMakesProgressAndPreservesBytePaths,
		"first parent":      diffOfFirstParentEqualsTheNetTreeDiff,
		"log input":         logPagesStayOnTheirInput,
		"shallow":           shallowHistoryIsIncompleteAndNeverARoot,
		"oversized changes": logCommitWithOversizedChangesIsMarkedAndPagesThroughDiff,
		"oversized data":    logCommitWithOversizedRawDataIsOmittedAndTheFirstCommitAlwaysFits,
		"empty terminal":    emptyTerminalPagesSucceed,
		"deltified":         historyOverObjectsStoredAsDeltas,
	})
}

func TestAServiceWithoutTheHistoryRoutesAnswersNotFound(t *testing.T) {
	t.Parallel()
	e := newEnvOn(t, sqliteBackend)
	e.want(e.claim("ws1", 1, repoText), 200, "")
	sha := strings.Repeat("a", 40)
	good, bad := map[string]string{"read": e.readGrant(repoText), "node": e.nodeGrant("ws1", 1)}, "not-a-grant"
	for _, r := range []struct {
		method, path string
		body         any
	}{
		{"GET", "/v1/vcs/diff?to=" + sha + "&first_parent=1", nil},
		{"GET", "/v1/vcs/log/" + sha + "?first_parent=1", nil},
		{"POST", "/v1/vcs/merge-base", map[string]any{"commits": []string{sha, sha}}},
	} {
		tokens := map[string]string{"bad": bad}
		for k, v := range good {
			tokens[k] = v
		}
		for name, tok := range tokens {
			got := e.call(r.method, r.path, tok, r.body)
			msg, _ := got.body["error"].(map[string]any)["message"].(string)
			if got.status != http.StatusNotFound || got.code != string(api.CodeNotFound) || msg != "Not Found" {
				t.Errorf("%s %s with a %s grant answered %d %s %q, want 404 vcs_not_found with the message of a route that does not exist", r.method, r.path, name, got.status, got.code, msg)
			}
		}
	}
	c := e.Client(e.readGrant(repoText))
	ctx := context.Background()
	if _, err := c.Diff(ctx, sha, client.DiffOptions{FirstParent: true}); !errorsIs(err, client.ErrNotFound) {
		t.Errorf("Diff = %v, want ErrNotFound", err)
	}
	if _, err := c.Log(ctx, sha, client.LogOptions{}); !errorsIs(err, client.ErrNotFound) {
		t.Errorf("Log = %v, want ErrNotFound", err)
	}
	if _, err := c.MergeBase(ctx, sha, sha); !errorsIs(err, client.ErrNotFound) {
		t.Errorf("MergeBase = %v, want ErrNotFound", err)
	}
}

func errorsIs(err, target error) bool {
	for ; err != nil; err = unwrap(err) {
		if err == target {
			return true
		}
	}
	return false
}

func unwrap(err error) error {
	u, ok := err.(interface{ Unwrap() error })
	if !ok {
		return nil
	}
	return u.Unwrap()
}

func historyScopeOnWarmAndColdPaths(t *testing.T, start historyStart) {
	t.Parallel()
	e := newEnvOn(t, start(testserver.WithReplicas(1)))
	e.want(e.claim("ws1", 1, repoText), 200, "")
	ctx := context.Background()
	op := e.Client(e.operator())
	path, err := op.CreateRepo(ctx, "second", "o1")
	if err != nil {
		t.Fatal(err)
	}
	second := "native:" + path
	e.want(e.claim("ws2", 1, second), 200, "")
	var f1, f2 hfix
	a := f1.commit(hfiles("a", "1", "b", "1"), "one")
	b := f1.commit(hfiles("a", "2", "b", "2"), "two", a)
	f2.commit(hfiles("z", "1"), "other")
	f1.upload(t, e, repoText)
	f2.upload(t, e, second)
	readA, nodeA, readB, nodeB := e.readGrant(repoText), e.nodeGrant("ws1", 1), e.readGrant(second), e.NodeGrant(t, "ws2", 1, second)
	cursor := *e.diffPage(readA, "to="+b+"&from="+a+"&limit=1").Next
	probe := func(base, token string, commit, other string, cur string) []string {
		var out []string
		results := func(s int, body []byte) {
			out = append(out, fmt.Sprintf("%d %s", s, errCode(body)))
		}
		results(e.rawAt(base, "GET", "/v1/vcs/diff?to="+commit+"&first_parent=1", token, nil))
		results(e.rawAt(base, "GET", "/v1/vcs/log/"+commit+"?first_parent=1&changes=names", token, nil))
		results(e.rawAt(base, "POST", "/v1/vcs/merge-base", token, map[string]any{"commits": []string{commit, other}}))
		if cur != "" {
			results(e.rawAt(base, "GET", "/v1/vcs/diff?to="+commit+"&from="+other+"&after="+url.QueryEscape(cur), token, nil))
		}
		return out
	}
	replica := e.Replicas[0]
	for name, token := range map[string]string{"read": readA, "node": nodeA} {
		for i, got := range probe(e.url, token, b, a, cursor) {
			if !strings.HasPrefix(got, "200") {
				t.Fatalf("warm %s probe %d: %s", name, i, got)
			}
		}
	}
	type refusal struct {
		name   string
		token  string
		status int
		code   string
	}
	check := func(label string, refusals []refusal) {
		for _, r := range refusals {
			warm := probe(e.url, r.token, b, a, cursor)
			cold := probe(replica, r.token, b, a, cursor)
			for i := range warm {
				if warm[i] != cold[i] {
					t.Errorf("%s %s probe %d: warm %q, cold %q, want the same", label, r.name, i, warm[i], cold[i])
				}
				if r.status != 0 && !(i == 3 && warm[i] == "400 invalid_body") && warm[i] != fmt.Sprintf("%d %s", r.status, r.code) {
					t.Errorf("%s %s probe %d = %q, want %d %s", label, r.name, i, warm[i], r.status, r.code)
				}
			}
		}
	}
	check("other repository", []refusal{{"read of the other repository", readB, 404, "vcs_not_found"}})
	for i, got := range probe(e.url, readB, b, a, cursor) {
		if strings.HasPrefix(got, "200") {
			t.Errorf("a cursor or commit of another repository returned data on probe %d: %s", i, got)
		}
	}
	check("wrong scope", []refusal{
		{"write", e.WriteGrant(t, repoText), 403, "vcs_repo_forbidden"},
		{"import", e.importGrant(repoText), 403, "vcs_repo_forbidden"},
		{"merge", e.MergeGrant(t, repoText), 403, "vcs_repo_forbidden"},
		{"operator", e.operator(), 403, "vcs_repo_forbidden"},
	})
	for range 2 {
		if err := op.DeleteWorkspace(ctx, "ws1"); err != nil {
			t.Fatal(err)
		}
	}
	check("deleted workspace", []refusal{{"node", nodeA, 401, "unauthorized"}})
	if _, err := op.DeleteRepo(ctx, path); err != nil {
		t.Fatal(err)
	}
	check("deleted repository", []refusal{{"read", readB, 404, "vcs_not_found"}, {"node", nodeB, 401, "unauthorized"}})
}

func diffCursorMakesProgressAndPreservesBytePaths(t *testing.T, h *historyShared) {
	t.Parallel()
	e, repoText := h.repo(t)
	otherRepoText := repoText + "-other"
	var f hfix
	base := hmodel{
		"x": {"100644", "file"}, "x-": {"100644", "1"}, "x.go": {"100644", "1"}, "x0": {"100644", "1"},
		"y/z": {"100644", "deep"}, "keep": {"100644", "same"}, "run.sh": {"100644", "#!/bin/sh"},
		"d\xc3\x28": {"100644", "bad-1"}, "bin\xff/inner": {"100644", "bad-2"},
	}
	next := base.without("x", "y/z", "bin\xff/inner").
		with("x/child", hleaf{"100644", "child"}).with("x-", hleaf{"100644", "2"}).with("x.go", hleaf{"100644", "2"}).with("x0", hleaf{"100644", "2"}).
		with("y", hleaf{"100644", "now a file"}).with("run.sh", hleaf{"100755", "#!/bin/sh"}).
		with("link", hleaf{"120000", "keep"}).with("sub", hleaf{"160000", strings.Repeat("ab", 20)}).
		with("\xff\xfe", hleaf{"100644", "raw"}).with("d\xc3\x28", hleaf{"100644", "bad-1b"})
	a := f.commit(base, "a")
	b := f.commit(next, "b", a)
	c := f.commit(next.with("zzz", hleaf{"100644", "z"}), "c", b)
	f.upload(t, e, repoText)
	var g hfix
	g.objs = append(g.objs, f.objs...)
	g.upload(t, e, otherRepoText)
	read := e.readGrant(repoText)
	want := oracle(base, next)
	for _, limit := range []int{1, 2, 3, 1000} {
		pages := e.diffPages(read, "to="+b+"&from="+a, limit)
		sameWants(t, fmt.Sprintf("limit %d", limit), joined(t, pages), want)
		if pages[0].From == nil || *pages[0].From != a || pages[0].To != b {
			t.Errorf("from and to = %v %s, want %s %s", pages[0].From, pages[0].To, a, b)
		}
	}
	forms := e.diffPages(read, "to="+b+"&first_parent=1", 1)
	sameWants(t, "first_parent form", joined(t, forms), want)
	raw := 0
	for _, p := range e.diffPages(read, "to="+b+"&from="+a, 1) {
		for _, c := range p.Changes {
			if c.PathB64 != nil {
				raw++
				if c.Path != nil {
					t.Errorf("a change has path and path_b64")
				}
			}
		}
	}
	if raw != 3 {
		t.Errorf("%d changes with path_b64, want 3 (two bad paths of one side and \\xff\\xfe)", raw)
	}
	cursor := *e.diffPage(read, "to="+b+"&from="+a+"&limit=2").Next
	other := e.readGrant(otherRepoText)
	for _, tc := range []struct{ name, token, query string }{
		{"another pair", read, "to=" + c + "&from=" + a},
		{"the other form", read, "to=" + b + "&first_parent=1"},
		{"another repository with the same commits", other, "to=" + b + "&from=" + a},
		{"another to", read, "to=" + a + "&from=" + b},
	} {
		s, body := e.diffQuery(tc.token, tc.query+"&after="+url.QueryEscape(cursor))
		e.wantRefusal(s, body, 400, "invalid_body", "a cursor of "+tc.name)
	}
	if s, _ := e.diffQuery(other, "to="+b+"&from="+a); s != 200 {
		t.Errorf("the second repository does not answer the same two commits: %d", s)
	}
	for _, junk := range []string{"!!!", "AAAA", strings.Repeat("A", 4000)} {
		s, body := e.diffQuery(read, "to="+b+"&from="+a+"&after="+url.QueryEscape(junk))
		e.wantRefusal(s, body, 400, "invalid_body", "a cursor that does not decode")
	}
	exact := `{"path":"link","old":null,"new":{"mode":"120000","id":"` + gitpack.Hash(gitpack.Blob, []byte("keep")).String() + `"}}`
	whole := e.diffPage(read, "to="+b+"&from="+a)
	if whole.Next != nil {
		t.Errorf("a diff inside the bounds has a cursor %q", *whole.Next)
	}
	_, all, _ := e.raw("GET", "/v1/vcs/diff?to="+b+"&from="+a, read, nil)
	if !strings.HasPrefix(string(all), `{"from":"`+a+`","to":"`+b+`","changes":[`) || !strings.Contains(string(all), exact) || strings.Contains(string(all), `": `) || strings.Contains(string(all), `, "`) {
		t.Errorf("the answer is not the compact JSON of the contract (want %s inside):\n%s", exact, all)
	}
}

func historyTrace(t *testing.T) (traceID string, header string) {
	t.Helper()
	traceInMemory()
	var tid [16]byte
	var sid [8]byte
	_, _ = rand.Read(tid[:])
	_, _ = rand.Read(sid[:])
	traceID = hex.EncodeToString(tid[:])
	return traceID, "00-" + traceID + "-" + hex.EncodeToString(sid[:]) + "-01"
}

func spanAttrs(t *testing.T, traceID, name string) map[string]string {
	t.Helper()
	for _, s := range spans.GetSpans() {
		if s.SpanContext.TraceID().String() == traceID && s.Name == name {
			out := map[string]string{}
			for _, kv := range s.Attributes {
				out[string(kv.Key)] = kv.Value.Emit()
			}
			return out
		}
	}
	t.Fatalf("no span %s in trace %s", name, traceID)
	return nil
}

func diffCursorDoesNotPayAgainForWhatItSent(t *testing.T, start historyStart) {
	t.Parallel()
	l := lowHistory
	l.HistoryEntries = 64
	l.HistoryTrees = 16 << 10
	e := historySetup(t, start, testserver.WithLimits(l))
	var f hfix
	build := func(version string) hmodel {
		m := hmodel{}
		for d := range 8 {
			for s := range 8 {
				for k := range 2 {
					m[fmt.Sprintf("d%d/s%d/f%d", d, s, k)] = hleaf{"100644", version + fmt.Sprint(d, s, k)}
				}
			}
		}
		return m
	}
	oldM, newM := build("old"), build("new")
	a := f.commit(oldM, "a")
	b := f.commit(newM, "b", a)
	f.upload(t, e, repoText)
	read := e.readGrant(repoText)
	want := oracle(oldM, newM)
	var got []hwant
	var trees []int
	after := ""
	for page := range 200 {
		traceID, parent := historyTrace(t)
		q := "/v1/vcs/diff?to=" + b + "&from=" + a
		if after != "" {
			q += "&after=" + url.QueryEscape(after)
		}
		req, _ := http.NewRequest("GET", e.url+q, nil)
		req.Header.Set("Authorization", "Bearer "+read)
		req.Header.Set("traceparent", parent)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		var d hdiff
		err = json.NewDecoder(resp.Body).Decode(&d)
		resp.Body.Close()
		if resp.StatusCode != 200 || err != nil {
			t.Fatalf("page %d: %d %v", page, resp.StatusCode, err)
		}
		attrs := spanAttrs(t, traceID, "vcs.serve.diff")
		n, _ := strconv.Atoi(attrs["entries"])
		tr, _ := strconv.Atoi(attrs["trees"])
		if n > 64 || tr == 0 {
			t.Errorf("page %d read %d entries in %d trees, want 1 to 64 entries", page, n, tr)
		}
		trees = append(trees, tr)
		got = append(got, wants(t, d.Changes)...)
		if d.Next == nil {
			break
		}
		if len(d.Changes) == 0 {
			t.Fatalf("page %d has a cursor and no change", page)
		}
		after = *d.Next
	}
	sameWants(t, "the pages joined", got, want)
	if len(trees) < 4 {
		t.Fatalf("the diff took %d pages, want the bounds passed many times", len(trees))
	}
	for i, n := range trees {
		if n > trees[0]+4 {
			t.Errorf("page %d read %d trees, page 0 read %d: a page pays again for what earlier pages sent", i, n, trees[0])
		}
	}
}

func diffOfFirstParentEqualsTheNetTreeDiff(t *testing.T, h *historyShared) {
	t.Parallel()
	e, repoText := h.repo(t)
	var f hfix
	root := f.commit(hfiles("a", "1", "d/b", "1"), "root")
	second := f.commit(hfiles("a", "2", "d/b", "1", "c", "1"), "second", root)
	side := f.commit(hfiles("a", "1", "d/b", "9", "s", "side"), "side", root)
	merge := f.commit(hfiles("a", "2", "d/b", "1", "c", "1", "m", "merged"), "merge", second, side)
	f.upload(t, e, repoText)
	read := e.readGrant(repoText)
	parents := map[string]string{second: root, merge: second}
	for _, to := range []string{root, second, side, merge} {
		parent, hasParent := parents[to]
		if to == side {
			parent, hasParent = root, true
		}
		oldModel := hmodel{}
		if hasParent {
			oldModel = f.model[parent]
		}
		want := oracle(oldModel, f.model[to])
		fp := e.diffPages(read, "to="+to+"&first_parent=1", 2)
		sameWants(t, "first parent of "+to, joined(t, fp), want)
		if hasParent {
			explicit := e.diffPages(read, "to="+to+"&from="+parent, 2)
			sameWants(t, "from of "+to, joined(t, explicit), want)
			if fp[0].From == nil || *fp[0].From != parent {
				t.Errorf("from of %s = %v, want %s", to, fp[0].From, parent)
			}
		} else if fp[0].From != nil {
			t.Errorf("from of the root commit = %s, want null", *fp[0].From)
		}
	}
	for _, q := range []string{"to=" + merge, "to=" + merge + "&from=" + root + "&first_parent=1", "from=" + root, "to=" + merge + "&first_parent=0", "to=" + merge + "&first_parent=1&limit=0", "to=" + merge + "&first_parent=1&limit=10001", "to=" + merge + "&first_parent=1&limit=x", "to=" + merge + "&first_parent=1&extra=1", "to=" + strings.ToUpper(merge) + "&first_parent=1", "to=" + merge + "&from=abc"} {
		s, body := e.diffQuery(read, q)
		e.wantRefusal(s, body, 400, "vcs_object_invalid", "diff?"+q)
	}
	s, body := e.diffQuery(read, "to="+strings.Repeat("c", 40)+"&first_parent=1")
	e.wantRefusal(s, body, 404, "vcs_not_found", "an unknown commit")
	s, body = e.diffQuery(read, "to="+f.add2(t, e, repoText, gitpack.Blob, "just a blob")+"&first_parent=1")
	e.wantRefusal(s, body, 400, "vcs_object_invalid", "an object of another type")
}

func (f *hfix) add2(t testing.TB, e *env, repo string, typ gitpack.Type, content string) string {
	t.Helper()
	id := f.add(typ, []byte(content))
	uploadObjects(t, e, repo, []gitpack.Object{{Type: typ, Data: []byte(content)}})
	return id
}

func logPagesStayOnTheirInput(t *testing.T, h *historyShared) {
	t.Parallel()
	e, repoText := h.repo(t)
	var f hfix
	c1 := f.commit(hfiles("a", "1"), "c1")
	c2 := f.commit(hfiles("a", "2"), "c2", c1)
	o1 := f.commit(hfiles("a", "1", "o", "1"), "o1", c1)
	o2 := f.commit(hfiles("a", "1", "o", "2", "p", "2"), "o2", o1)
	c3 := f.commit(hfiles("a", "2", "c", "3"), "c3", c2, o2)
	c4 := f.commit(hfiles("a", "2", "c", "4"), "c4", c3)
	m2 := f.commit(hfiles("a", "2", "c", "4", "m", "1"), "m2", c4, o1)
	c5 := f.commit(hfiles("a", "5", "c", "4", "m", "1"), "c5", m2)
	f.upload(t, e, repoText)
	read := e.readGrant(repoText)
	wantChain := []string{c5, m2, c4, c3, c2, c1}
	parent := map[string]string{c5: m2, m2: c4, c4: c3, c3: c2, c2: c1}
	for limit := 1; limit <= len(wantChain)+1; limit++ {
		var ids []string
		pages := e.logPages(read, c5, "first_parent=1&limit="+strconv.Itoa(limit))
		for i, p := range pages {
			if len(p.Commits) > limit {
				t.Errorf("limit %d: page of %d commits", limit, len(p.Commits))
			}
			last := p.Commits[len(p.Commits)-1]
			if p.Next != nil && *p.Next != parent[last.ID] {
				t.Errorf("limit %d: next = %s, want the first parent of %s", limit, *p.Next, last.ID)
			}
			if p.Next == nil && (p.End == nil || *p.End != "root") {
				t.Errorf("limit %d: last page end = %v, want root", limit, p.End)
			}
			if p.Next != nil && p.End != nil {
				t.Errorf("limit %d page %d has next and end", limit, i)
			}
			for _, c := range p.Commits {
				ids = append(ids, c.ID)
				if c.State != "" || c.Changes != nil {
					t.Errorf("a commit of a log without changes=names has state %q", c.State)
				}
				if c.Size == nil || c.Data == nil {
					t.Errorf("commit %s has size %v and data %v", c.ID, c.Size, c.Data)
				}
			}
		}
		if !slices.Equal(ids, wantChain) {
			t.Errorf("limit %d: chain %v, want %v", limit, ids, wantChain)
		}
	}
	s, body := e.logQuery(read, c5, "")
	e.wantRefusal(s, body, 400, "vcs_object_invalid", "a log without first_parent")
	for _, q := range []string{"first_parent=0", "first_parent=1&limit=0", "first_parent=1&limit=1001", "first_parent=1&changes=all", "first_parent=1&changes=names&limit=257", "first_parent=1&x=1"} {
		s, body := e.logQuery(read, c5, q)
		e.wantRefusal(s, body, 400, "vcs_object_invalid", "log?"+q)
	}
	pages := e.logPages(read, c5, "first_parent=1&changes=names&limit=4")
	got := map[string]hlogCommit{}
	for _, p := range pages {
		for _, c := range p.Commits {
			got[c.ID] = c
		}
	}
	for id, par := range parent {
		c := got[id]
		if c.State != "ok" || c.Changes == nil {
			t.Fatalf("commit %s: state %q changes %v, want ok", id, c.State, c.Changes)
		}
		sameWants(t, "changes of "+id, wants(t, c.Changes), oracle(f.model[par], f.model[id]))
	}
	rootC := got[c1]
	sameWants(t, "changes of the root commit", wants(t, rootC.Changes), oracle(hmodel{}, f.model[c1]))
	if rootC.State != "ok" {
		t.Errorf("the root commit state = %q", rootC.State)
	}
	_, raw := e.logQuery(read, c3, "first_parent=1&changes=names&limit=1")
	if !strings.Contains(string(raw), `"state":"ok","changes":[`) {
		t.Errorf("the answer does not carry the state and the changes in order: %s", raw)
	}
}

func shallowHistoryIsIncompleteAndNeverARoot(t *testing.T, h *historyShared) {
	t.Parallel()
	e, repoText := h.repo(t)
	var f hfix
	c1 := f.commit(hfiles("a", "1"), "c1")
	c2 := f.commit(hfiles("a", "2"), "c2", c1)
	c3 := f.commit(hfiles("a", "3"), "c3", c2)
	d2 := f.commit(hfiles("a", "1", "d", "2"), "d2", c1)
	d3 := f.commit(hfiles("a", "1", "d", "3"), "d3", d2)
	m := hmodel{"a": {"100644", "9"}}
	treeless := f.commit(m, "treeless", c3)
	treeID := f.tree(m)
	f.upload(t, e, repoText, c1, treeID)
	read := e.readGrant(repoText)
	pages := e.logPages(read, c3, "first_parent=1&limit=10")
	if len(pages) != 1 || len(pages[0].Commits) != 2 || pages[0].Next != nil || pages[0].End == nil || *pages[0].End != "missing" {
		t.Fatalf("log of the shallow chain = %+v, want [c3 c2] with end missing", pages)
	}
	named := e.logPages(read, c3, "first_parent=1&changes=names&limit=10")[0]
	states := []string{named.Commits[0].State, named.Commits[1].State}
	if !slices.Equal(states, []string{"ok", "incomplete"}) || named.Commits[1].Changes != nil {
		t.Errorf("states = %v changes of the boundary = %v, want ok then incomplete with null changes", states, named.Commits[1].Changes)
	}
	var raw struct {
		Commits []map[string]json.RawMessage `json:"commits"`
	}
	_, body := e.logQuery(read, c3, "first_parent=1&changes=names&limit=10")
	_ = json.Unmarshal(body, &raw)
	if string(raw.Commits[1]["changes"]) != "null" {
		t.Errorf("changes of an incomplete commit = %s, want null", raw.Commits[1]["changes"])
	}
	s, body := e.diffQuery(read, "to="+c2+"&first_parent=1")
	e.wantRefusal(s, body, 409, "vcs_history_incomplete", "a first-parent diff of the boundary commit")
	tl := e.logPages(read, treeless, "first_parent=1&changes=names&limit=3")[0]
	if tl.Commits[0].State != "incomplete" || tl.Commits[0].Changes != nil || tl.Commits[1].State != "ok" {
		t.Errorf("the commit whose tree is missing: %+v", tl.Commits)
	}
	s, body = e.diffQuery(read, "to="+treeless+"&from="+c3)
	e.wantRefusal(s, body, 409, "vcs_history_incomplete", "a diff that needs a missing tree")
	for _, pair := range [][2]string{{c3, d3}, {d3, c3}, {c2, d2}} {
		s, body := e.mergeBase(read, pair[0], pair[1])
		e.wantRefusal(s, body, 409, "vcs_history_incomplete", fmt.Sprintf("merge-base across the missing commit %v", pair))
	}
}

func logCommitWithOversizedChangesIsMarkedAndPagesThroughDiff(t *testing.T, h *historyShared) {
	t.Parallel()
	e, repoText := h.repo(t)
	var f hfix
	wide := hmodel{}
	for i := range 60 {
		wide[fmt.Sprintf("w/f%02d", i)] = hleaf{"100644", "same"}
	}
	ok := hmodel{"seed": {"100644", "0"}}
	prev := f.commit(ok, "seed")
	cur := ok
	ids := map[string]string{}
	step := func(name string, m hmodel) {
		prev = f.commit(m, name, prev)
		ids[name] = prev
		cur = m
	}
	bigChanges := cur
	for i := range 40 {
		bigChanges = bigChanges.with(fmt.Sprintf("dir/file%02d", i), hleaf{"100644", fmt.Sprint(i)})
	}
	step("ok1", cur.with("n", hleaf{"100644", "1"}))
	step("bigjson", bigChanges)
	step("ok2", bigChanges.with("n", hleaf{"100644", "2"}))
	withWide := bigChanges.with("n", hleaf{"100644", "2"})
	for p, l := range wide {
		withWide = withWide.with(p, l)
	}
	step("widebase", withWide)
	step("bigentries", withWide.with("w/f00", hleaf{"100644", "changed"}))
	step("ok3", withWide.with("w/f00", hleaf{"100644", "changed"}).with("n", hleaf{"100644", "3"}))
	long := strings.Repeat("p", 60)
	step("longpath", f.model[prev].with("aa", hleaf{"100644", "short"}).with(long, hleaf{"100644", "long"}))
	step("ok4", f.model[prev].with("n", hleaf{"100644", "4"}))
	f.upload(t, e, repoText)
	read := e.readGrant(repoText)
	top := ids["ok4"]
	chain := []string{"ok4", "longpath", "ok3", "bigentries", "widebase", "ok2", "bigjson", "ok1"}
	states := map[string]string{"bigjson": "paged", "widebase": "paged", "bigentries": "paged", "longpath": "paged"}
	check := func(label string, page hlog) {
		for _, c := range page.Commits {
			var name string
			for n, id := range ids {
				if id == c.ID {
					name = n
				}
			}
			want := states[name]
			if want == "" {
				want = "ok"
			}
			if c.State != want {
				t.Errorf("%s: commit %s has state %q, want %q", label, name, c.State, want)
			}
			if (c.State == "ok") != (c.Changes != nil) {
				t.Errorf("%s: commit %s state %s with changes %v", label, name, c.State, c.Changes)
			}
		}
	}
	for _, limit := range []int{1, 2, 3, 8} {
		var seen []string
		for _, p := range e.logPages(read, top, "first_parent=1&changes=names&limit="+strconv.Itoa(limit)) {
			check(fmt.Sprintf("limit %d", limit), p)
			for _, c := range p.Commits {
				seen = append(seen, c.ID)
			}
		}
		if len(seen) != len(chain)+1 {
			t.Errorf("limit %d: %d commits, want %d", limit, len(seen), len(chain)+1)
		}
	}
	for _, name := range []string{"bigjson", "widebase"} {
		id := ids[name]
		parentModel := f.model[ids[chain[slices.Index(chain, name)+1]]]
		pages := e.diffPages(read, "to="+id+"&first_parent=1", 7)
		sameWants(t, "diff of "+name, joined(t, pages), oracle(parentModel, f.model[id]))
		if len(pages) < 2 && name == "bigjson" {
			t.Errorf("diff of %s took %d page, want pages", name, len(pages))
		}
	}
	id := ids["bigentries"]
	pages := e.diffPages(read, "to="+id+"&first_parent=1", 5)
	sameWants(t, "diff of bigentries", joined(t, pages), oracle(f.model[ids["widebase"]], f.model[id]))
	long1 := ids["longpath"]
	page := e.diffPage(read, "to="+long1+"&first_parent=1&limit=5")
	if len(page.Changes) != 1 || page.Changes[0].want(t).path != "aa" || page.Next == nil {
		t.Fatalf("diff of the commit with the long path: %+v, want the one change before the path and a cursor", page)
	}
	s, body := e.diffQuery(read, "to="+long1+"&first_parent=1&limit=5&after="+url.QueryEscape(*page.Next))
	e.wantRefusal(s, body, 413, "vcs_history_too_large", "the page that starts at the long path")
}

func logCommitWithOversizedRawDataIsOmittedAndTheFirstCommitAlwaysFits(t *testing.T, h *historyShared) {
	t.Parallel()
	e, repoText := h.repo(t)
	var f hfix
	prev := ""
	var ids []string
	sizes := []int{1500, 700, 820, 830, 825, 2000}
	for i := range 30 {
		pad := sizes[i%len(sizes)]
		msg := fmt.Sprintf("c%02d ", i) + strings.Repeat("m", pad)
		var id string
		if prev == "" {
			id = f.commit(hfiles("a", fmt.Sprint(i)), msg)
		} else {
			id = f.commit(hfiles("a", fmt.Sprint(i)), msg, prev)
		}
		ids = append(ids, id)
		prev = id
	}
	f.upload(t, e, repoText)
	read := e.readGrant(repoText)
	tip := ids[len(ids)-1]
	var seen []string
	next := tip
	for range 40 {
		page, raw := e.logPage(read, next, "first_parent=1&limit=1000")
		if len(raw) > int(lowHistory.HistoryPage) {
			t.Errorf("a page of %d bytes, over the cap of %d", len(raw), lowHistory.HistoryPage)
		}
		if len(page.Commits) == 0 {
			t.Fatal("a page with no commit")
		}
		for _, c := range page.Commits {
			seen = append(seen, c.ID)
			if c.Size == nil {
				t.Fatalf("commit %s has no size", c.ID)
			}
			switch {
			case *c.Size > lowHistory.HistoryCommitData && c.Data != nil:
				t.Errorf("commit %s of %d bytes is sent inline", c.ID, *c.Size)
			case *c.Size <= lowHistory.HistoryCommitData && c.Data == nil:
				t.Errorf("commit %s of %d bytes is left out", c.ID, *c.Size)
			case c.Data != nil:
				data, err := base64.StdEncoding.DecodeString(*c.Data)
				if err != nil || int64(len(data)) != *c.Size || gitpack.Hash(gitpack.Commit, data).String() != c.ID {
					t.Errorf("commit %s: inline data of %d bytes does not match its name and size %d (%v)", c.ID, len(data), *c.Size, err)
				}
			default:
				s, body, _ := e.raw("GET", "/v1/vcs/objects/"+c.ID, read, nil)
				var o api.Object
				_ = json.Unmarshal(body, &o)
				data, _ := base64.StdEncoding.DecodeString(o.Data)
				if s != 200 || int64(len(data)) != *c.Size || gitpack.Hash(gitpack.Commit, data).String() != c.ID {
					t.Errorf("the omitted commit %s is not returned by the object route with the same name and size: %d %d bytes", c.ID, s, len(data))
				}
			}
		}
		if page.Next == nil {
			break
		}
		next = *page.Next
	}
	if len(seen) != len(ids) {
		t.Errorf("read %d commits, want %d", len(seen), len(ids))
	}
	huge := f.commit(hfiles("a", "h"), strings.Repeat("h", 3000), tip)
	uploadObjects(t, e, repoText, f.objectsOf(huge))
	page, raw := e.logPage(read, huge, "first_parent=1&limit=1")
	if len(page.Commits) != 1 || len(raw) > int(lowHistory.HistoryPage) || page.Commits[0].Data != nil || page.Commits[0].Size == nil {
		t.Errorf("a first commit over the data bound: %d commits, %d bytes, data %v", len(page.Commits), len(raw), page.Commits[0].Data)
	}
	over := f.commit(hfiles("a", "o"), strings.Repeat("o", int(lowHistory.HistoryTrees)+1), tip)
	uploadObjects(t, e, repoText, f.objectsOf(over))
	s, body := e.diffQuery(read, "to="+over+"&first_parent=1")
	e.wantRefusal(s, body, 413, "vcs_history_too_large", "a named commit over the peak of the diff")
}

func emptyTerminalPagesSucceed(t *testing.T, h *historyShared) {
	t.Parallel()
	e, repoText := h.repo(t)
	var f hfix
	a := f.commit(hfiles("a", "1", "b", "2"), "a")
	same := f.commit(hfiles("a", "1", "b", "2"), "same", a)
	dirsA := f.commit(hfiles("a", "1").with("e1", hleaf{"40000", ""}).with("e2/inner", hleaf{"40000", ""}), "dirs a", same)
	dirsB := f.commit(hfiles("a", "1").with("e3", hleaf{"40000", ""}), "dirs b", dirsA)
	three := f.commit(hfiles("a", "1", "n1", "1", "n2", "1", "n3", "1"), "three", dirsB)
	f.upload(t, e, repoText)
	read := e.readGrant(repoText)
	for _, tc := range []struct{ name, query string }{
		{"equal trees", "to=" + same + "&from=" + a},
		{"equal trees first parent", "to=" + same + "&first_parent=1"},
		{"directories only", "to=" + dirsB + "&from=" + dirsA},
		{"a tree and itself", "to=" + a + "&from=" + a},
	} {
		d := e.diffPage(read, tc.query)
		if d.Changes == nil || len(d.Changes) != 0 || d.Next != nil {
			t.Errorf("%s: changes %v next %v, want [] and null", tc.name, d.Changes, d.Next)
		}
		_, body, _ := e.raw("GET", "/v1/vcs/diff?"+tc.query, read, nil)
		if !strings.Contains(string(body), `"changes":[]`) || !strings.HasSuffix(strings.TrimSpace(string(body)), `"next":null}`) {
			t.Errorf("%s: body %s", tc.name, body)
		}
	}
	pages := e.diffPages(read, "to="+three+"&from="+dirsB, 3)
	sameWants(t, "a diff of exactly limit changes", joined(t, pages), oracle(f.model[dirsB], f.model[three]))
	switch len(pages) {
	case 1:
		if pages[0].Next != nil {
			t.Errorf("one page with a cursor")
		}
	case 2:
		if len(pages[1].Changes) != 0 || pages[1].Next != nil {
			t.Errorf("the exhausted cursor answered %d changes and next %v", len(pages[1].Changes), pages[1].Next)
		}
	default:
		t.Errorf("a diff of exactly limit changes took %d pages", len(pages))
	}
	if len(pages) == 2 {
		if pages[0].Next == nil {
			t.Errorf("two pages and no cursor on the first")
		}
	}
}

type hgraph struct {
	f       hfix
	parents map[string][]string
}

func (g *hgraph) node(name string, when int64, parents ...string) string {
	id := g.f.commitAt(hfiles("n", name), when, name, parents...)
	if g.parents == nil {
		g.parents = map[string][]string{}
	}
	g.parents[id] = parents
	return id
}

func (g *hgraph) ancestors(id string) map[string]bool {
	out := map[string]bool{}
	stack := []string{id}
	for len(stack) > 0 {
		c := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if out[c] {
			continue
		}
		out[c] = true
		stack = append(stack, g.parents[c]...)
	}
	return out
}

func (g *hgraph) bases(a, b string) []string {
	common := map[string]bool{}
	ab := g.ancestors(b)
	for c := range g.ancestors(a) {
		if ab[c] {
			common[c] = true
		}
	}
	var out []string
	for c := range common {
		best := true
		for d := range common {
			if d != c && g.ancestors(d)[c] {
				best = false
			}
		}
		if best {
			out = append(out, c)
		}
	}
	slices.Sort(out)
	if out == nil {
		out = []string{}
	}
	return out
}

func mergeBaseMatchesTheFullGraph(t *testing.T, start historyStart) {
	t.Parallel()
	l := lowHistory
	l.HistorySteps, l.HistoryCommits = 4096, 1024
	e := historySetup(t, start, testserver.WithLimits(l))
	var g hgraph
	const t0 = 1600000000
	root := g.node("root", t0)
	c1 := g.node("c1", t0+10, root)
	c2 := g.node("c2", t0+20, c1)
	c3 := g.node("c3", t0+30, c2)
	br1 := g.node("br1", t0+40, c1)
	br2 := g.node("br2", t0+50, br1)
	x := g.node("x", t0+60, c3)
	y := g.node("y", t0+61, br2)
	xy := g.node("xy", t0+70, x, y)
	yx := g.node("yx", t0+71, y, x)
	tx := g.node("tx", t0+80, xy)
	ty := g.node("ty", t0+81, yx)
	lone := g.node("lone", t0+5)
	loneChild := g.node("lone-child", t0+6, lone)
	skew1 := g.node("skew1", t0+500, root)
	skew2 := g.node("skew2", t0+1, skew1)
	skew3 := g.node("skew3", t0+900, skew2)
	skewSide := g.node("skew-side", t0+2, skew1)
	imp1 := g.node("imp1", t0+100, c3, br2)
	imp2 := g.node("imp2", t0+101, imp1, skew3)
	imp3 := g.node("imp3", t0+102, imp1, lone)
	d1 := g.node("d1", t0+200, c3)
	d2 := g.node("d2", t0+201, c3, d1)
	d3 := g.node("d3", t0+202, d1, d2)
	d4 := g.node("d4", t0+203, d2, d3)
	d5 := g.node("d5", t0+204, d4, d3, d1)
	g.f.upload(t, e, repoText)
	read := e.readGrant(repoText)
	pairs := [][2]string{
		{c3, br2}, {br2, c3}, {x, y}, {tx, ty}, {xy, yx}, {c3, c1}, {c1, c3}, {c3, c3}, {root, tx}, {lone, root}, {loneChild, ty}, {lone, lone},
		{skew3, skewSide}, {skewSide, skew3}, {skew3, c3}, {imp2, imp3}, {imp2, ty}, {d5, d4}, {d5, c3}, {d3, d2}, {d5, x},
	}
	for _, p := range pairs {
		got := e.bases(read, p[0], p[1])
		if want := g.bases(p[0], p[1]); !slices.Equal(got, want) {
			t.Errorf("merge-base %s %s = %v, want %v", p[0], p[1], got, want)
		}
	}
	if got := e.bases(read, xy, yx); len(got) != 2 {
		t.Errorf("the criss-cross has %d bases, want 2", len(got))
	}
	if got := e.bases(read, loneChild, ty); len(got) != 0 {
		t.Errorf("unrelated roots have bases %v", got)
	}
	for name, body := range map[string]any{
		"one name":    map[string]any{"commits": []string{c1}},
		"three names": map[string]any{"commits": []string{c1, c2, c3}},
		"no list":     map[string]any{},
		"not json":    "x",
	} {
		s, b, _ := e.raw("POST", "/v1/vcs/merge-base", read, body)
		e.wantRefusal(s, b, 400, "invalid_body", name)
	}
	s, b := e.mergeBase(read, strings.ToUpper(c1), c2)
	e.wantRefusal(s, b, 400, "vcs_object_invalid", "an upper case name")
	s, b = e.mergeBase(read, c1, strings.Repeat("e", 40))
	e.wantRefusal(s, b, 404, "vcs_not_found", "an unknown commit")
}

func historyRequestsAreBounded(t *testing.T, start historyStart, warm bool) {
	t.Parallel()
	mock := quartz.NewMock(t)
	var hold atomic.Bool
	var triggers atomic.Pointer[[]string]
	var fire, inflight atomic.Bool
	var heldIDs atomic.Pointer[[]string]
	release := make(chan struct{})
	entered := make(chan struct{}, 1)
	faults := testserver.Faults{BucketGet: func(ctx context.Context, key string) error {
		if ids := triggers.Load(); ids != nil && strings.HasSuffix(key, ".pack") {
			for _, id := range *ids {
				if strings.Contains(key, id) {
					if inflight.Load() && fire.CompareAndSwap(true, false) {
						until := mock.Now().Add(lowHistory.HistoryDeadline)
						for mock.Now().Before(until) {
							_, w := mock.AdvanceNext()
							w.MustWait(context.Background())
						}
					}
				}
			}
		}
		if ids := heldIDs.Load(); ids != nil && strings.HasSuffix(key, ".pack") {
			for _, id := range *ids {
				if strings.Contains(key, id) && hold.CompareAndSwap(true, false) {
					entered <- struct{}{}
					select {
					case <-ctx.Done():
						return ctx.Err()
					case <-release:
						return nil
					}
				}
			}
		}
		return nil
	}}
	noWarm := lowHistory
	if !warm {
		noWarm.HistoryWarmCommits = -1
	}
	e := historySetup(t, start, testserver.WithClock(mock), testserver.WithFaults(faults), testserver.WithLimits(noWarm))
	var g hgraph
	const t0 = 1600000000
	chainTip := g.node("n0", t0)
	for i := 1; i < 30; i++ {
		chainTip = g.node(fmt.Sprint("n", i), t0+int64(i), chainTip)
	}
	lone := g.node("lone", t0)
	var layer []string
	for i := range 3 {
		layer = append(layer, g.node(fmt.Sprint("l0-", i), t0+int64(i)))
	}
	for depth := 1; depth <= 6; depth++ {
		var next []string
		for i := range 3 {
			next = append(next, g.node(fmt.Sprint("l", depth, "-", i), t0+int64(depth*10+i), layer...))
		}
		layer = next
	}
	ladderTop := layer[0]
	wide := hmodel{}
	for i := range 1100 {
		wide[fmt.Sprintf("big/f%04d", i)] = hleaf{"100644", "c"}
	}
	wideCommit := g.f.commit(wide, "wide")
	emptyCommit := g.f.commit(hmodel{}, "empty")
	g.f.upload(t, e, repoText)
	read := e.readGrant(repoText)
	s, b := e.mergeBase(read, ladderTop, lone)
	e.wantRefusal(s, b, 413, "vcs_history_too_large", "a walk over the steps with fewer commits than the bound")
	s, b = e.mergeBase(read, chainTip, lone)
	e.wantRefusal(s, b, 413, "vcs_history_too_large", "a walk over the commits")
	if got := e.bases(read, chainTip, chainTip); len(got) != 1 || got[0] != chainTip {
		t.Errorf("a walk of one commit answered %v", got)
	}
	s, b = e.diffQuery(read, "to="+wideCommit+"&from="+emptyCommit)
	e.wantRefusal(s, b, 413, "vcs_history_too_large", "a page that reaches the bound of entries before its first change")

	var f hfix
	type pair struct{ older, mid, tip string }
	var packs []string
	all := map[string][]string{}
	build := func(tag string) pair {
		older := f.commit(hfiles("a", tag+"0", "keep", tag), tag+"older")
		mid := f.commit(hfiles("a", tag+"1", "keep", tag), tag+"mid", older)
		tip := f.commit(hfiles("a", tag+"2", "keep", tag), tag+"tip", mid)
		oldObjs := f.objectsOf(older)
		oldSet := map[string]bool{}
		for _, o := range oldObjs {
			oldSet[gitpack.Hash(o.Type, o.Data).String()] = true
		}
		var rest []gitpack.Object
		for _, o := range f.objectsOf(tip, mid) {
			if !oldSet[gitpack.Hash(o.Type, o.Data).String()] {
				rest = append(rest, o)
			}
		}
		first := uploadObjects(t, e, repoText, oldObjs)
		packs = append(packs, first)
		last := uploadObjects(t, e, repoText, rest)
		all[tag] = []string{first, last}
		return pair{older, mid, tip}
	}
	before, after, cancelled := build("a"), build("b"), build("c")
	_ = cancelled.older

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	ids := all["c"]
	heldIDs.Store(&ids)
	hold.Store(true)
	go func() {
		_, err := e.Client(read).Log(ctx, cancelled.tip, client.LogOptions{Changes: true})
		done <- err
	}()
	<-entered
	cancel()
	if err := <-done; err == nil {
		t.Error("a cancelled request answered")
	}
	close(release)
	heldIDs.Store(nil)

	trap := mock.Trap().AfterFunc("history")
	inRequest := func(f func()) {
		ctx, stop := context.WithTimeout(context.Background(), time.Minute)
		defer stop()
		released := make(chan struct{})
		go func() {
			defer close(released)
			call := trap.MustWait(ctx)
			inflight.Store(true)
			fire.Store(true)
			call.MustRelease(ctx)
		}()
		f()
		<-released
		inflight.Store(false)
	}
	triggers.Store(&packs)
	read = e.readGrant(repoText)
	var reply logReply
	inRequest(func() { reply = e.logPageAt(t, read, before.mid, "first_parent=1&changes=names&limit=5") })
	if reply.status != 504 || errCode(reply.body) != "vcs_history_timeout" {
		t.Errorf("a deadline before the first row answered %d %s, want 504 vcs_history_timeout", reply.status, reply.body)
	}
	read = e.readGrant(repoText)
	if warm {
		trap.Close()
		triggers.Store(nil)
		return
	}
	inRequest(func() { reply = e.logPageAt(t, read, after.tip, "first_parent=1&changes=names&limit=5") })
	var l hlog
	_ = json.Unmarshal(reply.body, &l)
	if reply.status != 200 || len(l.Commits) != 1 || l.Commits[0].ID != after.tip || l.Commits[0].State != "ok" || l.Next == nil || *l.Next != after.mid {
		t.Errorf("a deadline after the first row: %d %s, want the tip alone and next the middle commit", reply.status, reply.body)
	}
	trap.Close()
	triggers.Store(nil)
	read = e.readGrant(repoText)
	whole := e.logPages(read, after.tip, "first_parent=1&changes=names&limit=5")
	if len(whole) != 1 || len(whole[0].Commits) != 3 || whole[0].Commits[1].State != "ok" || whole[0].Commits[2].State != "ok" {
		t.Errorf("the log of the same commits without a deadline: %+v", whole)
	}
}

type logReply struct {
	status int
	body   []byte
}

func (e *env) logPageAt(t *testing.T, token, sha, query string) logReply {
	t.Helper()
	s, b := e.logQuery(token, sha, query)
	return logReply{s, b}
}

func historyRoutesAreAdditiveAndACallerFallsBack(t *testing.T, start historyStart) {
	t.Parallel()
	var creates atomic.Int64
	var armed atomic.Bool
	e := historySetup(t, start, testserver.WithFaults(testserver.Faults{BucketCreate: func(context.Context, string) error {
		if armed.Load() {
			creates.Add(1)
		}
		return nil
	}}))
	off := newEnvOn(t, sqliteBackend)
	off.want(off.claim("ws1", 1, repoText), 200, "")
	var f hfix
	a := f.commit(hfiles("a", "1", "d/b", "1"), "a")
	b := f.commit(hfiles("a", "2", "d/b", "1"), "b", a)
	f.upload(t, e, repoText)
	f.upload(t, off, repoText)
	e.Settle()
	read, offRead := e.readGrant(repoText), off.readGrant(repoText)
	for _, path := range []string{"/v1/vcs/commits/" + b, "/v1/vcs/commit-walk/" + b + "?limit=10", "/v1/vcs/objects/" + b, "/v1/vcs/refs"} {
		s1, b1, _ := e.raw("GET", path, read, nil)
		s2, b2, _ := off.raw("GET", path, offRead, nil)
		if s1 != s2 || string(b1) != string(b2) {
			t.Errorf("%s answers %d %s with the history routes and %d %s without", path, s1, b1, s2, b2)
		}
	}
	armed.Store(true)
	e.diffPages(read, "to="+b+"&from="+a, 1)
	e.logPages(read, b, "first_parent=1&changes=names&limit=1")
	e.bases(read, a, b)
	e.diffPage(read, "to="+b+"&first_parent=1")
	e.Settle()
	if n := creates.Load(); n != 0 {
		t.Errorf("history requests created %d objects in the bucket", n)
	}
	rd := off.Client(offRead)
	ctx := context.Background()
	if _, err := rd.Diff(ctx, b, client.DiffOptions{FirstParent: true}); !errorsIs(err, client.ErrNotFound) {
		t.Fatalf("Diff on a service without the routes = %v, want ErrNotFound", err)
	}
	if c, err := rd.Commit(ctx, b); err != nil || len(c.Parents) != 1 || c.Parents[0] != a {
		t.Errorf("the fallback read of the commit = %+v, %v", c, err)
	}
	tr, err := rd.Trees(ctx, f.model2tree(b), 100)
	if err != nil || len(tr.Trees) == 0 {
		t.Errorf("the fallback read of the trees = %v, %v", tr, err)
	}
	if _, err := e.Client(read).Diff(ctx, strings.Repeat("d", 40), client.DiffOptions{FirstParent: true}); !errorsIs(err, client.ErrNotFound) {
		t.Errorf("Diff of a missing commit = %v, want ErrNotFound", err)
	}
	if _, err := e.Client(read).Commit(ctx, strings.Repeat("d", 40)); !errorsIs(err, client.ErrNotFound) {
		t.Errorf("Commit of a missing commit = %v, want ErrNotFound", err)
	}
}

func (f *hfix) model2tree(commit string) string {
	for _, o := range f.objs {
		if o.Type == gitpack.Commit && gitpack.Hash(o.Type, o.Data).String() == commit {
			return string(o.Data[5:45])
		}
	}
	return ""
}

func historyOverObjectsStoredAsDeltas(t *testing.T, h *historyShared) {
	t.Parallel()
	e, repoText := h.repo(t)
	var f hfix
	var ids []string
	var parents []string
	for i := range 6 {
		m := hfiles("a", "1", "b", "2", "c", "3").with("d/e", hleaf{"100644", fmt.Sprint("v", i)})
		id := f.commit(m, fmt.Sprint("c", i), parents...)
		parents = []string{id}
		ids = append(ids, id)
	}
	uploadDeltified(t, e, repoText, f.objs)
	read := e.readGrant(repoText)
	tip := ids[len(ids)-1]
	pages := e.logPages(read, tip, "first_parent=1&changes=names&limit=10")
	var got []hlogCommit
	for _, p := range pages {
		got = append(got, p.Commits...)
	}
	if len(got) != len(ids) {
		t.Fatalf("a log of %d commits whose objects are deltas answered %d", len(ids), len(got))
	}
	for i, c := range got {
		if c.State != "ok" || c.ID != ids[len(ids)-1-i] {
			t.Errorf("commit %d: %s %s, want %s ok", i, c.ID, c.State, ids[len(ids)-1-i])
		}
	}
	sameWants(t, "a diff over deltified trees", joined(t, e.diffPages(read, "to="+tip+"&from="+ids[0], 10)), oracle(f.model[ids[0]], f.model[tip]))
	if got := e.bases(read, tip, ids[2]); len(got) != 1 || got[0] != ids[2] {
		t.Errorf("a merge base over deltified commits answered %v, want %s", got, ids[2])
	}
}
