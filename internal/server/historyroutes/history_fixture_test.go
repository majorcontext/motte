package historyroutes_test

import (
	"bytes"
	"compress/zlib"
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/meta/d1test"
	"go.majorcontext.com/motte/meta/d1"
	"go.majorcontext.com/motte/testserver"
)

var lowHistory = testserver.Limits{
	HistoryDeadline:      10 * time.Second,
	HistoryPage:          16 << 10,
	HistoryTrees:         32 << 10,
	HistoryEntries:       512,
	HistoryCommitData:    1 << 10,
	HistoryCommitChanges: 2 << 10,
	HistoryCommitTrees:   4 << 10,
	HistoryCommitEntries: 48,
	HistorySteps:         64,
	HistoryCommits:       24,
	HistoryPath:          48,
}

type historyStart func(opts ...testserver.Option) backend

func historyStartOn(base func(testing.TB) []testserver.Option) historyStart {
	return func(opts ...testserver.Option) backend {
		return func(t testing.TB) *testserver.Server {
			all := append(base(t), testserver.WithHistory(), testserver.WithLimits(lowHistory))
			return testserver.Start(t, append(all, opts...)...)
		}
	}
}

var everyHistoryStart = []struct {
	name  string
	start historyStart
}{
	{"sqlite", historyStartOn(func(testing.TB) []testserver.Option { return nil })},
	{"postgres", historyStartOn(func(testing.TB) []testserver.Option { return []testserver.Option{testserver.WithPostgres("")} })},
	{"d1", historyStartOn(func(t testing.TB) []testserver.Option {
		st, err := d1.Open(context.Background(), d1test.Start(t), d1test.Token)
		if err != nil {
			t.Fatal(err)
		}
		return []testserver.Option{testserver.WithMeta(st)}
	})},
	{"mem", historyStartOn(func(testing.TB) []testserver.Option { return []testserver.Option{testserver.InMemory()} })},
}

type historyShared struct {
	base *env
	next atomic.Int64
}

func (h *historyShared) repo(t *testing.T) (*env, string) {
	t.Helper()
	n := h.next.Add(1)
	e, text := *h.base, fmt.Sprintf("gh:acme/h%d", n)
	e.t = t
	e.want(e.claim(fmt.Sprintf("ws%d", n), 1, text), 200, "")
	return &e, text
}

func onEveryHistoryBackend(t *testing.T, own map[string]func(*testing.T, historyStart), shared map[string]func(*testing.T, *historyShared)) {
	t.Helper()
	t.Parallel()
	for _, bk := range everyHistoryStart {
		t.Run(bk.name, func(t *testing.T) {
			t.Parallel()
			h := &historyShared{base: newEnvOn(t, bk.start())}
			for name, fn := range own {
				t.Run(name, func(t *testing.T) { fn(t, bk.start) })
			}
			for name, fn := range shared {
				t.Run(name, func(t *testing.T) { fn(t, h) })
			}
		})
	}
}

type hleaf struct{ mode, content string }

type hmodel map[string]hleaf

func hfiles(kv ...string) hmodel {
	m := hmodel{}
	for i := 0; i < len(kv); i += 2 {
		m[kv[i]] = hleaf{"100644", kv[i+1]}
	}
	return m
}

func (m hmodel) with(path string, l hleaf) hmodel {
	out := hmodel{}
	for k, v := range m {
		out[k] = v
	}
	out[path] = l
	return out
}

func (m hmodel) without(paths ...string) hmodel {
	out := hmodel{}
	for k, v := range m {
		if !slices.Contains(paths, k) {
			out[k] = v
		}
	}
	return out
}

func (l hleaf) sha() string {
	if l.mode == "160000" {
		return l.content
	}
	return gitpack.Hash(gitpack.Blob, []byte(l.content)).String()
}

type hwant struct{ path, old, new string }

func (w hwant) String() string { return fmt.Sprintf("%q %q %q", w.path, w.old, w.new) }

func side(l hleaf, ok bool) string {
	if !ok {
		return ""
	}
	return l.mode + " " + l.sha()
}

func oracle(a, b hmodel) []hwant {
	paths := map[string]bool{}
	for p, l := range a {
		if l.mode != "40000" {
			paths[p] = true
		}
	}
	for p, l := range b {
		if l.mode != "40000" {
			paths[p] = true
		}
	}
	var out []hwant
	for p := range paths {
		la, oka := a[p]
		lb, okb := b[p]
		if oka && okb && la.mode == lb.mode && la.sha() == lb.sha() {
			continue
		}
		out = append(out, hwant{p, side(la, oka), side(lb, okb)})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].path < out[j].path })
	return out
}

type hfix struct {
	objs  []gitpack.Object
	clock int64
	model map[string]hmodel
}

func (f *hfix) add(t gitpack.Type, data []byte) string {
	f.objs = append(f.objs, gitpack.Object{Type: t, Data: data})
	return gitpack.Hash(t, data).String()
}

type tnode struct {
	files map[string]hleaf
	dirs  map[string]*tnode
}

func newNode() *tnode { return &tnode{files: map[string]hleaf{}, dirs: map[string]*tnode{}} }

func (f *hfix) treeOf(n *tnode) string {
	type ent struct {
		name string
		mode string
		sha  string
	}
	var ents []ent
	for name, l := range n.files {
		sha := l.sha()
		if l.mode != "160000" {
			sha = f.add(gitpack.Blob, []byte(l.content))
		}
		ents = append(ents, ent{name, l.mode, sha})
	}
	for name, d := range n.dirs {
		ents = append(ents, ent{name + "/", "40000", f.treeOf(d)})
	}
	sort.Slice(ents, func(i, j int) bool { return ents[i].name < ents[j].name })
	var data []byte
	for _, e := range ents {
		raw, _ := hex.DecodeString(e.sha)
		data = append(data, e.mode+" "+strings.TrimSuffix(e.name, "/")+"\x00"...)
		data = append(data, raw...)
	}
	return f.add(gitpack.Tree, data)
}

func (f *hfix) tree(m hmodel) string {
	root := newNode()
	for p, l := range m {
		parts := strings.Split(p, "/")
		n := root
		for _, d := range parts[:len(parts)-1] {
			if n.dirs[d] == nil {
				n.dirs[d] = newNode()
			}
			n = n.dirs[d]
		}
		last := parts[len(parts)-1]
		if l.mode == "40000" {
			if n.dirs[last] == nil {
				n.dirs[last] = newNode()
			}
			continue
		}
		n.files[last] = l
	}
	return f.treeOf(root)
}

func (f *hfix) commit(m hmodel, msg string, parents ...string) string {
	f.clock++
	return f.commitAt(m, 1600000000+f.clock*60, msg, parents...)
}

func (f *hfix) commitAt(m hmodel, when int64, msg string, parents ...string) string {
	var b strings.Builder
	b.WriteString("tree " + f.tree(m) + "\n")
	for _, p := range parents {
		b.WriteString("parent " + p + "\n")
	}
	stamp := strconv.FormatInt(when, 10) + " +0000"
	b.WriteString("author Ada <ada@example.com> " + stamp + "\ncommitter Grace <grace@example.com> " + stamp + "\n\n" + msg + "\n")
	id := f.add(gitpack.Commit, []byte(b.String()))
	if f.model == nil {
		f.model = map[string]hmodel{}
	}
	f.model[id] = m
	return id
}

func (f *hfix) upload(t testing.TB, e *env, repo string, drop ...string) string {
	t.Helper()
	var objs []gitpack.Object
	for _, o := range f.objs {
		if !slices.Contains(drop, gitpack.Hash(o.Type, o.Data).String()) {
			objs = append(objs, o)
		}
	}
	return uploadObjects(t, e, repo, objs)
}

func uploadObjects(t testing.TB, e *env, repo string, objs []gitpack.Object) string {
	t.Helper()
	pack, idx, _ := gitpack.Build(objs)
	sum := sha256.Sum256(pack)
	id := hex.EncodeToString(sum[:])
	if err := e.Client(e.importGrant(repo)).ImportPack(context.Background(), id, idx, pack); err != nil {
		t.Fatal(err)
	}
	return id
}

func uploadDeltified(t testing.TB, e *env, repo string, objs []gitpack.Object) {
	t.Helper()
	pack, idx := deltifiedPack(t, objs)
	sum := sha256.Sum256(pack)
	if err := e.Client(e.importGrant(repo)).ImportPack(context.Background(), hex.EncodeToString(sum[:]), idx, pack); err != nil {
		t.Fatal(err)
	}
}

func deltifiedPack(t testing.TB, objs []gitpack.Object) (pack, idx []byte) {
	t.Helper()
	var entries [][]byte
	prev := map[gitpack.Type]gitpack.Object{}
	seen := map[gitpack.SHA]bool{}
	for _, o := range objs {
		if name := gitpack.Hash(o.Type, o.Data); seen[name] {
			continue
		} else {
			seen[name] = true
		}
		b, ok := prev[o.Type]
		prev[o.Type] = o
		if !ok || o.Type == gitpack.Blob {
			entries = append(entries, packEntry(byte(o.Type), o.Data, nil))
			continue
		}
		name := gitpack.Hash(b.Type, b.Data)
		d := append(binary.AppendUvarint(nil, uint64(len(b.Data))), binary.AppendUvarint(nil, uint64(len(o.Data)))...)
		for r := o.Data; len(r) > 0; {
			n := min(len(r), 127)
			d = append(append(d, byte(n)), r[:n]...)
			r = r[n:]
		}
		entries = append(entries, packEntry(7, d, name[:]))
	}
	body := binary.BigEndian.AppendUint32([]byte("PACK\x00\x00\x00\x02"), uint32(len(entries)))
	body = append(body, bytes.Join(entries, nil)...)
	sum := sha1.Sum(body)
	pack = append(body, sum[:]...)
	idx, _, err := gitpack.IndexPack(context.Background(), pack)
	if err != nil {
		t.Fatal(err)
	}
	return pack, idx
}

func packEntry(typ byte, data, extra []byte) []byte {
	var b bytes.Buffer
	size := len(data)
	c := typ<<4 | byte(size&15)
	size >>= 4
	for size > 0 {
		b.WriteByte(c | 0x80)
		c = byte(size & 0x7f)
		size >>= 7
	}
	b.WriteByte(c)
	b.Write(extra)
	zw := zlib.NewWriter(&b)
	_, _ = zw.Write(data)
	_ = zw.Close()
	return b.Bytes()
}

func (f *hfix) split(ids ...string) (in, out []gitpack.Object) {
	want := map[string]bool{}
	for _, id := range ids {
		want[id] = true
	}
	for _, o := range f.objs {
		if want[gitpack.Hash(o.Type, o.Data).String()] {
			in = append(in, o)
		} else {
			out = append(out, o)
		}
	}
	return in, out
}

func (f *hfix) objectsOf(commit string, others ...string) []gitpack.Object {
	var out []gitpack.Object
	seen := map[string]bool{}
	add := func(id string) {
		for _, o := range f.objs {
			h := gitpack.Hash(o.Type, o.Data).String()
			if h == id && !seen[h] {
				seen[h] = true
				out = append(out, o)
			}
		}
	}
	var walk func(id string)
	walk = func(id string) {
		add(id)
		for _, o := range f.objs {
			if gitpack.Hash(o.Type, o.Data).String() != id {
				continue
			}
			switch o.Type {
			case gitpack.Commit:
				walk(string(o.Data[5:45]))
			case gitpack.Tree:
				data := o.Data
				for len(data) > 0 {
					sp := bytes.IndexByte(data, ' ')
					nul := bytes.IndexByte(data, 0)
					mode := string(data[:sp])
					sha := hex.EncodeToString(data[nul+1 : nul+21])
					data = data[nul+21:]
					if mode != "160000" {
						walk(sha)
					}
				}
			}
		}
	}
	for _, id := range append([]string{commit}, others...) {
		walk(id)
	}
	return out
}

type hside struct {
	Mode string `json:"mode"`
	ID   string `json:"id"`
}

type hchange struct {
	Path    *string `json:"path"`
	PathB64 *string `json:"path_b64"`
	Old     *hside  `json:"old"`
	New     *hside  `json:"new"`
}

func (c hchange) want(t testing.TB) hwant {
	t.Helper()
	var path string
	switch {
	case c.Path != nil && c.PathB64 == nil:
		path = *c.Path
	case c.PathB64 != nil && c.Path == nil:
		raw, err := base64.StdEncoding.DecodeString(*c.PathB64)
		if err != nil {
			t.Fatalf("path_b64 %q: %v", *c.PathB64, err)
		}
		path = string(raw)
	default:
		t.Fatalf("a change has path %v and path_b64 %v, want exactly one", c.Path, c.PathB64)
	}
	s := func(x *hside) string {
		if x == nil {
			return ""
		}
		return x.Mode + " " + x.ID
	}
	return hwant{path, s(c.Old), s(c.New)}
}

func wants(t testing.TB, cs []hchange) []hwant {
	t.Helper()
	out := make([]hwant, len(cs))
	for i, c := range cs {
		out[i] = c.want(t)
	}
	return out
}

type hdiff struct {
	From    *string   `json:"from"`
	To      string    `json:"to"`
	Changes []hchange `json:"changes"`
	Next    *string   `json:"next"`
}

type hlogCommit struct {
	ID      string    `json:"id"`
	Size    *int64    `json:"size"`
	Data    *string   `json:"data"`
	State   string    `json:"state"`
	Changes []hchange `json:"changes"`
}

type hlog struct {
	Commits []hlogCommit `json:"commits"`
	Next    *string      `json:"next"`
	End     *string      `json:"end"`
}

func (e *env) raw(method, path, token string, body any) (int, []byte, http.Header) {
	e.t.Helper()
	var rd io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rd = bytes.NewReader(b)
	}
	req, _ := http.NewRequest(method, e.url+path, rd)
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		e.t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, b, resp.Header
}

func (e *env) rawAt(base, method, path, token string, body any) (int, []byte) {
	e.t.Helper()
	var rd io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rd = bytes.NewReader(b)
	}
	req, _ := http.NewRequest(method, base+path, rd)
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		e.t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, b
}

func errCode(body []byte) string {
	var eb struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	_ = json.Unmarshal(body, &eb)
	return eb.Error.Code
}

func (e *env) wantRefusal(status int, body []byte, wantStatus int, wantCode string, what string) {
	e.t.Helper()
	if status != wantStatus || errCode(body) != wantCode {
		e.t.Fatalf("%s: got %d %s %s, want %d %s", what, status, errCode(body), body, wantStatus, wantCode)
	}
}

func (e *env) diffQuery(token, query string) (int, []byte) {
	e.t.Helper()
	s, b, _ := e.raw(http.MethodGet, "/v1/vcs/diff?"+query, token, nil)
	return s, b
}

func (e *env) diffPage(token, query string) hdiff {
	e.t.Helper()
	s, b := e.diffQuery(token, query)
	if s != 200 {
		e.t.Fatalf("diff %s: %d %s", query, s, b)
	}
	var d hdiff
	if err := json.Unmarshal(b, &d); err != nil {
		e.t.Fatalf("diff %s: %v\n%s", query, err, b)
	}
	return d
}

func (e *env) diffPages(token, query string, limit int) []hdiff {
	e.t.Helper()
	var pages []hdiff
	after := ""
	for range 5000 {
		q := query + "&limit=" + strconv.Itoa(limit)
		if after != "" {
			q += "&after=" + url.QueryEscape(after)
		}
		page := e.diffPage(token, q)
		if len(page.Changes) > limit {
			e.t.Fatalf("diff %s: page of %d changes over limit %d", q, len(page.Changes), limit)
		}
		if page.Next != nil && len(page.Changes) == 0 {
			e.t.Fatalf("diff %s: a page with a cursor and no change", q)
		}
		if page.Next != nil && *page.Next == after {
			e.t.Fatalf("diff %s: the cursor did not move", q)
		}
		pages = append(pages, page)
		if page.Next == nil {
			return pages
		}
		after = *page.Next
	}
	e.t.Fatalf("diff %s: more than 5000 pages", query)
	return nil
}

func joined(t testing.TB, pages []hdiff) []hwant {
	t.Helper()
	var out []hwant
	for _, p := range pages {
		out = append(out, wants(t, p.Changes)...)
	}
	return out
}

func sameWants(t testing.TB, what string, got, want []hwant) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Errorf("%s:\n got  %v\n want %v", what, got, want)
	}
}

func (e *env) logQuery(token, sha, query string) (int, []byte) {
	e.t.Helper()
	s, b, _ := e.raw(http.MethodGet, "/v1/vcs/log/"+sha+"?"+query, token, nil)
	return s, b
}

func (e *env) logPage(token, sha, query string) (hlog, []byte) {
	e.t.Helper()
	s, b := e.logQuery(token, sha, query)
	if s != 200 {
		e.t.Fatalf("log %s %s: %d %s", sha, query, s, b)
	}
	var l hlog
	if err := json.Unmarshal(b, &l); err != nil {
		e.t.Fatalf("log %s %s: %v\n%s", sha, query, err, b)
	}
	return l, b
}

func (e *env) logPages(token, sha, query string) []hlog {
	e.t.Helper()
	var pages []hlog
	for range 2000 {
		page, _ := e.logPage(token, sha, query)
		if len(page.Commits) == 0 {
			e.t.Fatalf("log %s %s: a page with no commit", sha, query)
		}
		pages = append(pages, page)
		if page.Next == nil {
			return pages
		}
		if (page.End != nil) == (page.Next != nil) {
			e.t.Fatalf("log %s %s: next %v and end %v", sha, query, page.Next, page.End)
		}
		sha = *page.Next
	}
	e.t.Fatalf("log %s: more than 2000 pages", sha)
	return nil
}

func (e *env) mergeBase(token string, commits ...string) (int, []byte) {
	e.t.Helper()
	s, b, _ := e.raw(http.MethodPost, "/v1/vcs/merge-base", token, map[string]any{"commits": commits})
	return s, b
}

func (e *env) bases(token string, a, b string) []string {
	e.t.Helper()
	s, body := e.mergeBase(token, a, b)
	if s != 200 {
		e.t.Fatalf("merge-base %s %s: %d %s", a, b, s, body)
	}
	var out struct {
		Bases []string `json:"bases"`
	}
	if err := json.Unmarshal(body, &out); err != nil || out.Bases == nil {
		e.t.Fatalf("merge-base answer %s: %v", body, err)
	}
	return out.Bases
}

func chain(f *hfix, n int, base hmodel) []string {
	var ids []string
	prev := ""
	for i := range n {
		m := base.with(fmt.Sprintf("f%03d", i), hleaf{"100644", fmt.Sprintf("v%d", i)})
		var id string
		if prev == "" {
			id = f.commit(m, fmt.Sprintf("c%d", i))
		} else {
			id = f.commit(m, fmt.Sprintf("c%d", i), prev)
		}
		ids = append(ids, id)
		prev = id
		base = m
	}
	return ids
}
