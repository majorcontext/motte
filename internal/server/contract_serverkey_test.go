package server_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"io"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/meta"
	"go.majorcontext.com/motte/signing"
	"go.majorcontext.com/motte/testserver"
)

const audience = "https://home.example/motte"

func serverKey(t *testing.T, r *keyRig) grant.Signer {
	t.Helper()
	priv, err := signing.Generate()
	if err != nil {
		t.Fatal(err)
	}
	req := api.CreateKeyRequest{Principal: "server-west", PublicKey: base64.StdEncoding.EncodeToString(priv.Public().Raw()), Class: "server", Scopes: []string{"read", "write"}}
	_, err = r.Client(r.OperatorToken()).CreateKey(t.Context(), req)
	failsWith(t, err, 400, api.CodeInvalidBody)
	req.Repos = []string{r.Text}
	got, err := r.Client(r.OperatorToken()).CreateKey(t.Context(), req)
	if err != nil || got.Kid != signing.KeyID("sk_", priv.Public()) || got.Key.Class != "server" {
		t.Fatalf("registered %+v, %v", got, err)
	}
	return grant.Signer{Kid: got.Kid, Key: priv}
}

func serverClaims(scope grant.Scope, repo string) grant.Claims {
	c := grant.Claims{Scope: scope, Repo: repo, Aud: audience, Exp: time.Now().Add(time.Minute).Unix()}
	if scope == grant.ScopeWrite {
		c.OnBehalf = &grant.OnBehalf{Principal: "dev@example.test", Label: "box 7"}
	}
	return c
}

// acceptsAGrantThatNamesThisServer runs in the test of another server, because each server costs time.
func acceptsAGrantThatNamesThisServer(t *testing.T, r *keyRig, device grant.Signer) {
	t.Helper()
	claims := func(aud string) grant.Claims {
		return grant.Claims{Scope: grant.ScopeWrite, Repo: r.Text, Aud: aud, Exp: time.Now().Add(time.Minute).Unix()}
	}
	for name, s := range map[string]grant.Signer{"a trusted key": r.Operator, "a device key": device} {
		for aud, want := range map[string]int{"": 200, audience: 200, audience + "/": 401} {
			if got := r.advertise(r.Mint(t, s, claims(aud))); got != want {
				t.Errorf("a grant of %s for %q = %d, want %d", name, aud, got, want)
			}
		}
	}
	person := claims(audience)
	person.OnBehalf = &grant.OnBehalf{Principal: "p"}
	if got := r.advertise(r.Mint(t, r.Operator, person)); got != 401 {
		t.Errorf("a write grant of a trusted key for a person = %d, want 401", got)
	}
}

func TestAnotherServerReadsRefsAndMovesUnprotectedOnes(t *testing.T) {
	t.Parallel()
	r := newKeyRig(t, testserver.WithAudience(audience))
	ctx, key := t.Context(), serverKey(t, r)
	read, write := r.Client(r.Mint(t, key, serverClaims(grant.ScopeRead, r.Text))), r.Client(r.Mint(t, key, serverClaims(grant.ScopeWrite, r.Text)))
	if err := r.Client(r.OperatorToken()).SetProtectedRefs(ctx, r.Text, []string{"main", "release/*"}); err != nil {
		t.Fatal(err)
	}
	refs, err := read.Refs(ctx)
	main, refErr := read.Ref(ctx, "main")
	if err != nil || refErr != nil || len(refs) != 1 || main.Commit != r.root {
		t.Fatalf("refs = %+v, %v, main = %+v, %v", refs, err, main, refErr)
	}
	var o objSet
	c1 := o.commit(map[string]string{"f": "1"}, "", "one", r.root)
	swap := func(c *client.Client, name string, expect int64, sha string, status int, code api.Code) {
		t.Helper()
		_, err := c.SwapRef(ctx, name, expect, sha)
		failsWith(t, err, status, code)
	}
	swap(write, "topic", 0, c1, 404, api.CodeNotFound)
	pack, idx, _ := gitpack.Build(o.objs)
	sum := sha256.Sum256(pack)
	failsWith(t, read.ImportPack(ctx, hex.EncodeToString(sum[:]), idx, pack), 403, api.CodeRepoForbidden)
	if err := write.ImportPack(ctx, hex.EncodeToString(sum[:]), idx, pack); err != nil {
		t.Fatal(err)
	}
	swap(write, "topic", 0, gitpack.Hash(gitpack.Blob, []byte("1")).String(), 404, api.CodeNotFound)
	large := bytes.Repeat([]byte("large "), gitpack.MaxObjectBytes/6+1)
	name, n := gitpack.Hash(gitpack.Blob, large).String(), int64(len(large))
	failsWith(t, read.PutBlob(ctx, name, n, bytes.NewReader(large)), 403, api.CodeRepoForbidden)
	failsWith(t, write.PutBlob(ctx, strings.Repeat("a", 40), n, bytes.NewReader(large)), 400, api.CodeObjectInvalid)
	failsWith(t, write.PutBlob(ctx, name, 5, bytes.NewReader(large[:5])), 400, api.CodeObjectInvalid)
	if err := write.PutBlob(ctx, name, n, bytes.NewReader(large)); err != nil {
		t.Fatal(err)
	}
	size, body, err := read.OpenBlob(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	defer body.Close()
	if got, err := io.ReadAll(body); err != nil || size != n || !bytes.Equal(got, large) {
		t.Errorf("the large blob has %d bytes, %v, want the %d that went in", len(got), err, n)
	}
	topic, err := write.SwapRef(ctx, "topic", 0, r.root)
	if err != nil {
		t.Fatal(err)
	}
	if topic, err = write.SwapRef(ctx, "topic", topic.Generation, c1); err != nil {
		t.Fatal(err)
	}
	swap(write, "topic", topic.Generation-1, r.root, 409, api.CodeGenerationConflict)
	if err := write.DeleteRef(ctx, "topic", topic.Generation); err != nil {
		t.Fatal(err)
	}
	if got, err := read.Ref(ctx, "main"); err != nil || !got.Protected || got.Fixed {
		t.Errorf("a protected ref = %+v, %v, want it marked", got, err)
	}
	var absent *client.Error
	if _, err := read.Ref(ctx, "release/1"); !errors.As(err, &absent) || absent.Status != 404 || absent.Details["protected"] != true {
		t.Errorf("a protected name = %v, want 404 with the mark", err)
	}
	if got, err := r.Client(r.ReadGrant(t, r.Text)).Ref(ctx, "main"); err != nil || got.Protected {
		t.Errorf("another reader got %+v, %v, want no mark", got, err)
	}
	swap(write, "main", main.Generation, c1, 403, api.CodeRefProtected)
	swap(write, "release/1", 0, c1, 403, api.CodeRefProtected)
	failsWith(t, write.DeleteRef(ctx, "main", main.Generation), 403, api.CodeRefProtected)
	_, err = write.Ref(ctx, "main")
	failsWith(t, err, 403, api.CodeRepoForbidden)
	swap(read, "topic", 0, c1, 403, api.CodeRepoForbidden)

	rows, _, err := r.store.Audit(ctx, meta.AuditFilter{Repo: r.Text}, "", 10)
	events, eventErr := r.store.Events(ctx, meta.Partition(r.Text, "topic"), 0, 10)
	want := meta.Actor{Principal: "dev@example.test", Device: key.Kid, Label: "box 7", Class: meta.KeyServer}
	if err != nil || len(rows) != 3 || rows[0].Result != "deleted" || rows[1].Result != "updated" || rows[2].Result != "created" || rows[2].Actor != want {
		t.Errorf("audit = %+v, %v, want the three writes of %+v", rows, err, want)
	}
	if n := len(events); eventErr != nil || n < 3 || events[n-1].Kind != meta.WriterWrite || events[n-3].Kind != meta.WriterWrite {
		t.Errorf("events = %+v, %v, want the kind write", events, eventErr)
	}
	op := r.Client(r.OperatorToken())
	_, device := r.device(meta.KeyFile, "dev@example.test", r.Text)
	failsWith(t, op.SetKeyRepos(ctx, key.Kid, nil), 400, api.CodeInvalidBody)
	failsWith(t, op.SetKeyRepos(ctx, key.Kid, []string{"no repo"}), 400, api.CodeInvalidBody)
	failsWith(t, op.SetKeyRepos(ctx, device, []string{r.Text}), 404, api.CodeNotFound)
	failsWith(t, write.SetKeyRepos(ctx, key.Kid, []string{"native:repo_other"}), 401, api.CodeUnauthorized)
	other := r.Client(r.Mint(t, key, serverClaims(grant.ScopeWrite, "native:repo_other")))
	failsWith(t, other.PutBlob(ctx, name, 5, bytes.NewReader(large[:5])), 401, api.CodeUnauthorized)
	for _, step := range []struct {
		repo   string
		status int
	}{{"native:repo_other", 401}, {r.Text, 200}} {
		if err := op.SetKeyRepos(ctx, key.Kid, []string{step.repo}); err != nil {
			t.Fatal(err)
		}
		if got := (&env{t: t, url: r.URL}).call("GET", "/v1/vcs/refs", r.Mint(t, key, serverClaims(grant.ScopeRead, r.Text)), nil).status; got != step.status {
			t.Errorf("a read with the list %s = %d, want %d", step.repo, got, step.status)
		}
	}
	if err := op.RevokeKey(ctx, key.Kid); err != nil {
		t.Fatal(err)
	}
	_, err = read.Refs(ctx)
	failsWith(t, err, 401, api.CodeUnauthorized)
	failsWith(t, op.SetKeyRepos(ctx, key.Kid, []string{r.Text}), 404, api.CodeNotFound)
}

func TestAPackOfAnotherServerNeedsItsParents(t *testing.T) {
	t.Parallel()
	r := newKeyRig(t, testserver.WithAudience(audience))
	ctx, key := t.Context(), serverKey(t, r)
	write := r.Client(r.Mint(t, key, serverClaims(grant.ScopeWrite, r.Text)))
	var before objSet
	parent := before.commit(map[string]string{"f": "1"}, "", "one", r.root)
	send := func(objs []gitpack.Object) (bool, error) {
		pack, idx, _ := gitpack.Build(objs)
		sum := sha256.Sum256(pack)
		return write.ImportWhole(ctx, hex.EncodeToString(sum[:]), idx, pack)
	}
	var child, tag objSet
	head := child.commit(map[string]string{"f": "2"}, "", "two", r.root, parent)
	tag.add(gitpack.Tag, []byte("object "+parent+"\ntype commit\ntag v1\ntagger a <a@example.test> 1 +0000\n\nv1\n"))
	for _, objs := range [][]gitpack.Object{child.objs, tag.objs} {
		_, err := send(objs)
		failsWith(t, err, 409, api.CodeHistoryIncomplete)
	}
	_, err := write.SwapRef(ctx, "topic", 0, head)
	failsWith(t, err, 404, api.CodeNotFound)
	for _, objs := range [][]gitpack.Object{before.objs, child.objs, tag.objs, append(slices.Clone(before.objs), child.objs...)} {
		if whole, err := send(objs); err != nil || !whole {
			t.Errorf("a pack with its parents there = %v, %v, want it whole", whole, err)
		}
	}
	if _, err := write.SwapRef(ctx, "topic", 0, head); err != nil {
		t.Error(err)
	}
}

func TestAGrantOfAnotherServerIsRefusedOutsideItsRights(t *testing.T) {
	t.Parallel()
	r := newKeyRig(t, testserver.WithAudience(audience), testserver.WithSearch(), testserver.WithHistory(), testserver.WithNodeKeys(), testserver.WithHistoryPack(), testserver.WithSmallCommit(), testserver.WithHomes("east"))
	key := serverKey(t, r)
	device, kid := r.device(meta.KeyFile, "dev@example.test", r.Text)
	r.v.Audience = audience
	acceptsAGrantThatNamesThisServer(t, r, grant.Signer{Kid: kid, Key: device})
	personless := serverClaims(grant.ScopeWrite, r.Text)
	personless.OnBehalf = nil
	_, personlessErr := r.Client(r.Mint(t, key, personless)).SwapRef(t.Context(), "without-person", 0, r.root)
	failsWith(t, personlessErr, 401, api.CodeUnauthorized)
	with := func(change func(*grant.Claims)) grant.Claims {
		c := serverClaims(grant.ScopeRead, r.Text)
		change(&c)
		return c
	}
	for name, tok := range map[string]string{
		"another audience":  r.Mint(t, key, with(func(c *grant.Claims) { c.Aud += "/" })),
		"no audience":       r.Mint(t, key, with(func(c *grant.Claims) { c.Aud = "" })),
		"another repo":      r.Mint(t, key, with(func(c *grant.Claims) { c.Repo = "native:repo_other" })),
		"a long life":       r.Mint(t, key, with(func(c *grant.Claims) { c.Exp += 3600 })),
		"another signature": r.Mint(t, grant.Signer{Kid: key.Kid, Key: device}, serverClaims(grant.ScopeRead, r.Text)),
	} {
		if got := (&env{t: t, url: r.URL}).call("GET", "/v1/vcs/refs", tok, nil).status; got != 401 {
			t.Errorf("%s: %d, want 401", name, got)
		}
	}
	for _, route := range specRoutes(t) {
		method, path, _ := strings.Cut(route.pattern, " ")
		path = regexp.MustCompile(`\{[^}]*\}`).ReplaceAllString(path, "x")
		for _, scope := range []grant.Scope{grant.ScopeRead, grant.ScopeWrite}[:2*min(len(route.scopes), 1)] {
			got := (&env{t: t, url: r.URL}).call(method, path, r.Mint(t, key, serverClaims(scope, r.Text)), nil).status
			open := strings.HasPrefix(path, "/v1/vcs/refs") || strings.HasPrefix(path, "/v1/vcs/packs/") || strings.HasSuffix(route.pattern, " /v1/vcs/blobs/{sha}")
			if (got != 401) != open {
				t.Errorf("%s with a %s grant of another server = %d, want 401: %v", route.pattern, scope, got, !open)
			}
		}
	}
	op, path := r.Client(r.OperatorToken()), "repo_"+strings.Repeat("e", 26)
	if err := op.PutRepo(t.Context(), path, api.PutRepoRequest{Name: "n", Owner: "o1", Home: "east", Guards: &api.HomeGuards{}}); err != nil {
		t.Fatal(err)
	}
	if err := op.SetKeyRepos(t.Context(), key.Kid, []string{"native:" + path}); err != nil {
		t.Fatal(err)
	}
	pack, idx, _ := gitpack.Build([]gitpack.Object{{Type: gitpack.Blob, Data: []byte("x")}})
	sum := sha256.Sum256(pack)
	err := r.Client(r.Mint(t, key, serverClaims(grant.ScopeWrite, "native:"+path))).ImportPack(t.Context(), hex.EncodeToString(sum[:]), idx, pack)
	failsWith(t, err, 409, api.CodeHomeElsewhere)
}
