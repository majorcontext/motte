// Package hometest starts a repository whose home is another server, for the tests of the reads, the pushes and the moves.
package hometest

import (
	"bufio"
	"bytes"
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
	Path = "repo_00000000000000000000000001"
	Repo = "native:" + Path
)

// Patient lets a call take as long as a loaded machine needs: the tests set their time limits at the server.
var Patient = client.WithBudget(0)

// Rig is a repository on two servers. The refs live at Home, and Near reaches Home only through Front.
type Rig struct {
	T          *testing.T
	Home, Near *testserver.Server
	Key        grant.Signer
	Front      string
	mu         sync.Mutex
	gate       func(w http.ResponseWriter, r *http.Request) bool
	calls      []string
	haves      [][]string
	sent       []string
	// skipped is how far the clock of both servers is ahead.
	skipped atomic.Int64
	Keys    *devicekey.Verifier
}

func (r *Rig) Now() time.Time { return time.Now().Add(time.Duration(r.skipped.Load())) }

func New(t *testing.T, opts ...testserver.Option) *Rig {
	t.Helper()
	return NewOn(t, testserver.InMemory(), opts...)
}

// NewOn is New with the metadata of the server that reads from home in near.
func NewOn(t *testing.T, near testserver.Option, opts ...testserver.Option) *Rig {
	t.Helper()
	return NewWith(t, near, api.PutRepoRequest{Name: "n", Owner: "o", Home: "east", Guards: &api.HomeGuards{}}, opts...)
}

func NewWith(t *testing.T, near testserver.Option, repoOfNear api.PutRepoRequest, opts ...testserver.Option) *Rig {
	t.Helper()
	r := &Rig{T: t}
	testcount.Add(t, testcount.Servers)
	front := httptest.NewServer(http.HandlerFunc(r.serve))
	t.Cleanup(front.Close)
	r.Front = front.URL
	priv, err := signing.Generate()
	if err != nil {
		t.Fatal(err)
	}
	r.Key = grant.Signer{Kid: signing.KeyID("sk_", priv.Public()), Key: priv}
	v := &devicekey.Verifier{Now: r.Now}
	r.Home = testserver.Start(t, testserver.InMemory(), testserver.WithNow(r.Now), testserver.WithAudience(front.URL), testserver.WithDeviceKeys(v))
	v.Keys = testhook.Of(r.Home).Meta
	r.Keys = v
	r.Near = testserver.Start(t, append([]testserver.Option{near, testserver.WithNow(r.Now), testserver.WithHistory(), testserver.WithHomeAt("east", front.URL, r.Key)}, opts...)...)
	op := client.New(r.Home.URL, client.StaticGrant(r.Home.OperatorGrant(t)), Patient)
	if err := op.PutRepo(t.Context(), Path, api.PutRepoRequest{Name: "n", Owner: "o"}); err != nil {
		t.Fatal(err)
	}
	if _, err := op.CreateKey(t.Context(), api.CreateKeyRequest{Principal: "west", PublicKey: base64.StdEncoding.EncodeToString(priv.Public().Raw()), Class: "server", Scopes: []string{"read", "write"}, Repos: []string{Repo}}); err != nil {
		t.Fatal(err)
	}
	if err := r.Operator().PutRepo(t.Context(), Path, repoOfNear); err != nil {
		t.Fatal(err)
	}
	return r
}

func (r *Rig) Operator() *client.Client {
	return client.New(r.Near.URL, client.StaticGrant(r.Near.OperatorGrant(r.T)), Patient)
}

// Set replaces the gate, which sees each call to home first and answers it when it returns true, and forgets the calls.
func (r *Rig) Set(gate func(w http.ResponseWriter, q *http.Request) bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.gate, r.calls, r.haves, r.sent = gate, nil, nil, nil
}

func (r *Rig) Seen() ([]string, [][]string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.calls), slices.Clone(r.haves)
}

// Sent returns the names of the objects of the packs that near sent to home since Set.
func (r *Rig) Sent() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.sent)
}

// Advance puts the clock of both servers ahead.
func (r *Rig) Advance(d time.Duration) { r.skipped.Add(int64(d)) }

func (r *Rig) serve(w http.ResponseWriter, q *http.Request) {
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
		r.Forward(w, q, nil)
	}
}

// Forward answers with the answer of home. keep, when set, sees each frame of a copy; an error of it cuts the answer.
func (r *Rig) Forward(w http.ResponseWriter, q *http.Request, keep func(i int, f *api.HistoryFrame) (bool, error)) {
	out, _ := http.NewRequestWithContext(q.Context(), q.Method, r.Home.URL+q.URL.RequestURI(), q.Body)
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

func (r *Rig) Reader() *client.Client {
	return client.New(r.Near.URL, client.StaticGrant(r.Near.ReadGrant(r.T, Repo)), Patient)
}

func (r *Rig) ImportTo(c *client.Client, objs []gitpack.Object) {
	r.T.Helper()
	pack, idx, _ := gitpack.Build(objs)
	sum := sha256.Sum256(pack)
	if err := c.ImportPack(r.T.Context(), hex.EncodeToString(sum[:]), idx, pack); err != nil {
		r.T.Fatal(err)
	}
}

func (r *Rig) Push(objs []gitpack.Object, ref, sha string) {
	r.T.Helper()
	r.ImportTo(client.New(r.Home.URL, client.StaticGrant(r.Home.ImportGrant(r.T, Repo)), Patient), objs)
	c := client.New(r.Home.URL, client.StaticGrant(r.Home.MergeGrant(r.T, Repo)), Patient)
	cur, err := c.Ref(r.T.Context(), ref)
	if err != nil && !errors.Is(err, client.ErrNotFound) {
		r.T.Fatal(err)
	}
	if _, err := c.SwapRef(r.T.Context(), ref, cur.Generation, sha); err != nil {
		r.T.Fatal(err)
	}
}

func (r *Rig) Holds(sha string) bool {
	r.T.Helper()
	has, err := r.Reader().Has(r.T.Context(), []string{sha})
	if err != nil {
		r.T.Fatal(err)
	}
	return has[0]
}

// CommitOn returns the objects of a commit with one file.
func CommitOn(content string, parents ...string) ([]gitpack.Object, string) {
	return CommitWith("100644", content, parents...)
}

func CommitWith(mode, content string, parents ...string) ([]gitpack.Object, string) {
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

func (r *Rig) Line(n int, parent string) string {
	r.T.Helper()
	var objs []gitpack.Object
	for i := range n {
		var parents []string
		if parent != "" {
			parents = []string{parent}
		}
		add, sha := CommitOn(fmt.Sprint(i, parent), parents...)
		objs, parent = append(objs, add...), sha
	}
	r.Push(objs, "topic", parent)
	return parent
}

func FailsWith(t *testing.T, err error, status int, code api.Code, details map[string]string) {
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

// AnswerNothing is a gate that answers each call in place of home.
func AnswerNothing(w http.ResponseWriter, _ *http.Request) bool {
	w.WriteHeader(http.StatusBadGateway)
	return true
}

func NewGuarded(t *testing.T, opts ...testserver.Option) *Rig {
	t.Helper()
	r := New(t, opts...)
	if err := r.Operator().SetHomeGuards(t.Context(), Path, api.HomeGuards{Forward: []string{"main"}, Fixed: []string{"refs/tags/*"}}); err != nil {
		t.Fatal(err)
	}
	return r
}

// At requires that a read of ref gives commit, and that the list names it too.
func (r *Rig) At(ref, commit string) {
	r.T.Helper()
	got, err := r.Reader().Ref(r.T.Context(), ref)
	if err != nil || got.Commit != commit {
		r.T.Fatalf("%s = %+v, %v, want %s", ref, got, err, commit)
	}
	refs, err := r.Reader().Refs(r.T.Context())
	got.Home = ""
	for _, l := range refs {
		if l == got {
			return
		}
	}
	r.T.Fatalf("list = %+v, %v, want %+v in it", refs, err, got)
}

// Refused requires that a read of ref and the list both refuse the move of ref.
func (r *Rig) Refused(ref string, code api.Code, reason, from, to, name string) {
	r.T.Helper()
	command := fmt.Sprintf("motte repo accept --from %s --to %s -- %s %s", from, to, Path, name)
	want := map[string]string{"home": "east", "ref": ref, "from": from, "to": to, "reason": reason, "accept": command}
	_, err := r.Reader().Ref(r.T.Context(), ref)
	FailsWith(r.T, err, 409, code, want)
	if !strings.HasSuffix(err.Error(), command) {
		r.T.Errorf("message = %q, want the command at its end", err)
	}
	_, err = r.Reader().Refs(r.T.Context())
	FailsWith(r.T, err, 409, code, want)
}

func (r *Rig) Grow(content, ref string, parents ...string) string {
	r.T.Helper()
	objs, sha := CommitOn(content, parents...)
	r.Push(objs, ref, sha)
	return sha
}

// Creator is the creator of the claim of Node.
const Creator = "ada@example.com"

func (r *Rig) Node(epoch uint64) *client.Client {
	r.T.Helper()
	if _, err := r.Operator().Claim(r.T.Context(), "ws1", api.ClaimRequest{Epoch: epoch, Owner: "o", Repo: Repo, Creator: Creator}); err != nil {
		r.T.Fatal(err)
	}
	return client.New(r.Near.URL, client.StaticGrant(r.Near.NodeGrant(r.T, "ws1", epoch, Repo)), Patient)
}

func (r *Rig) Put(node *client.Client, objs []gitpack.Object) (names []string) {
	r.T.Helper()
	for part := range slices.Chunk(objs, 1000) {
		put := make([]client.Object, len(part))
		for i, o := range part {
			put[i] = client.Object{Type: o.Type.String(), Data: o.Data}
		}
		got, err := node.PutObjects(r.T.Context(), put)
		if err != nil {
			r.T.Fatal(err)
		}
		names = append(names, got...)
	}
	return names
}

// Store puts a commit with one file into near and returns the names of its objects, the commit last.
func (r *Rig) Store(node *client.Client, content string, parents ...string) []string {
	r.T.Helper()
	objs, _ := CommitOn(content, parents...)
	return r.Put(node, objs)
}

func (r *Rig) AtHome(ref string) api.Ref {
	r.T.Helper()
	got, err := client.New(r.Home.URL, client.StaticGrant(r.Home.ReadGrant(r.T, Repo)), Patient).Ref(r.T.Context(), ref)
	if err != nil {
		r.T.Fatal(err)
	}
	return got
}

func IsSwap(q *http.Request) bool {
	return q.Method == http.MethodPut && strings.HasPrefix(q.URL.Path, "/v1/vcs/refs/")
}

// lost takes an answer that the caller never gets.
type lost struct {
	bytes.Buffer
	header http.Header
}

func (l *lost) Header() http.Header { return l.header }
func (l *lost) WriteHeader(int)     {}

// Drop gives q to home and loses the answer.
func (r *Rig) Drop(q *http.Request) { r.Forward(&lost{header: http.Header{}}, q, nil) }
