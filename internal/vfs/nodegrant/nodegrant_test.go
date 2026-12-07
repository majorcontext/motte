package nodegrant

import (
	"context"
	"crypto/ed25519"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/majorcontext/motte/grant"
	"github.com/majorcontext/motte/internal/vfs/grantsource"
	"github.com/majorcontext/motte/internal/vfs/grantsource/grantsourcetest"
	"github.com/majorcontext/motte/signing"
	"github.com/majorcontext/motte/volume"
)

func TestLoadAndMint(t *testing.T) {
	t.Parallel()
	ml, err := signing.Generate()
	if err != nil {
		t.Fatal(err)
	}
	mlPEM, err := ml.PEM()
	if err != nil {
		t.Fatal(err)
	}
	mlDoc, _ := json.Marshal(map[string]string{"kid": "k1", "key": string(mlPEM)})
	b64 := base64.StdEncoding.EncodeToString
	write := func(doc string) string {
		p := filepath.Join(t.TempDir(), "key")
		if err := os.WriteFile(p, []byte(doc), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	m, err := Load(write(string(mlDoc)))
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1_700_000_000, 0)
	m.now = func() time.Time { return now }
	tok, err := m.Mint(volume.Publication{Workspace: "w", Epoch: 2, Repo: "gh:o/r"})
	if err != nil {
		t.Fatal(err)
	}
	c, err := grant.NewVerifier(grant.Key{Kid: "k1", Public: ml.Public(), Scopes: []grant.Scope{grant.ScopeNode}}).Verify(tok, now)
	if err != nil || c.WS != "w" || c.Epoch != 2 || c.Repo != "gh:o/r" || c.Exp != now.Add(time.Hour).Unix() {
		t.Errorf("claims %+v %v, want the workspace, epoch and repo and one hour", c, err)
	}
	if _, err := m.Mint(volume.Publication{Workspace: "w", Repo: "gh:o/r"}); err == nil {
		t.Error("a grant of epoch 0 minted; the caller would send an empty bearer")
	}
	_, ed, _ := ed25519.GenerateKey(nil)
	der, _ := x509.MarshalPKCS8PrivateKey(ed)
	edDoc, _ := json.Marshal(map[string]string{"kid": "k1", "key": string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}))})
	want := `grant key file: kid "k1": signing: not an ML-DSA-65 private key; make one with ` + "`motte keygen`"
	for name, doc := range map[string]string{"no kid": `{"key":"AA=="}`, "ed25519 pem": string(edDoc), "ed25519 seed": fmt.Sprintf(`{"kid":"k1","key":%q}`, b64(ed.Seed()))} {
		_, err := Load(write(doc))
		if err == nil || (name != "no kid" && err.Error() != want) {
			t.Errorf("%s: error = %v", name, err)
		}
	}
}

func TestAttachVerifierAcceptsOnlyTheAttachScopeOfItsKey(t *testing.T) {
	t.Parallel()
	cp, err := signing.Generate()
	if err != nil {
		t.Fatal(err)
	}
	doc, _ := json.Marshal(map[string]string{"kid": "cp", "key": cp.Public().String()})
	path := filepath.Join(t.TempDir(), "attach.key")
	if err := os.WriteFile(path, doc, 0o600); err != nil {
		t.Fatal(err)
	}
	v, err := LoadAttachVerifier(path)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1000, 0)
	signer := grant.Signer{Kid: "cp", Key: cp}
	att, _ := signer.Mint(grant.Claims{Scope: grant.ScopeAttach, WS: "w", Epoch: 1, Repo: "n:a", Commit: "c", PodUID: "p", VolumeID: "v", Name: "o/n", Exp: 1060})
	node, _ := signer.Mint(grant.Claims{Scope: grant.ScopeNode, WS: "w", Epoch: 1, Repo: "n:a", Exp: 1060})
	if _, err := v.Verify(att, now); err != nil {
		t.Errorf("an attach grant of the key: %v", err)
	}
	if _, err := v.Verify(node, now); err == nil {
		t.Error("a node grant of the attach key was accepted")
	}
	for name, body := range map[string]string{"no kid": `{"key":"x"}`, "bad key": `{"kid":"cp","key":"x"}`, "not json": `x`} {
		bad := filepath.Join(t.TempDir(), "bad")
		if err := os.WriteFile(bad, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := LoadAttachVerifier(bad); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestSourceSignsAFreshGrantForEachCall(t *testing.T) {
	t.Parallel()
	ml, err := signing.Generate()
	if err != nil {
		t.Fatal(err)
	}
	pem, err := ml.PEM()
	if err != nil {
		t.Fatal(err)
	}
	doc, _ := json.Marshal(map[string]string{"kid": "k1", "key": string(pem)})
	keyFile := filepath.Join(t.TempDir(), "key")
	if err := os.WriteFile(keyFile, doc, 0o600); err != nil {
		t.Fatal(err)
	}
	m, err := Load(keyFile)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1_700_000_000, 0)
	m.now = func() time.Time { return now }
	v := grant.NewVerifier(grant.Key{Kid: "k1", Public: ml.Public(), Scopes: []grant.Scope{grant.ScopeRead}})
	src := m.Source(grant.ScopeRead, "native:r").Grant
	first, err := src(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	now = now.Add(2 * time.Minute)
	if _, err := v.Verify(first, now); err == nil {
		t.Error("the first grant still verifies after 2 minutes")
	}
	second, err := src(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	c, err := v.Verify(second, now)
	if err != nil || c.Scope != grant.ScopeRead || c.Repo != "native:r" || c.Exp != now.Add(time.Minute).Unix() {
		t.Errorf("claims %+v %v, want a read grant of native:r for 60 s from the call", c, err)
	}
}

func TestResolveChoosesTheKeyFileOverTheStaticGrant(t *testing.T) {
	t.Parallel()
	ml, err := signing.Generate()
	if err != nil {
		t.Fatal(err)
	}
	pem, err := ml.PEM()
	if err != nil {
		t.Fatal(err)
	}
	doc, _ := json.Marshal(map[string]string{"kid": "k1", "key": string(pem)})
	keyFile := filepath.Join(t.TempDir(), "key")
	if err := os.WriteFile(keyFile, doc, 0o600); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	f, err := Resolve("", grant.ScopeRead, "", func(k string) string { return map[string]string{"MOTTE_VFS_GRANT": "static"}[k] })
	if err != nil {
		t.Fatal(err)
	}
	if tok, _ := f(ctx); tok != "static" {
		t.Errorf("static grant: %q", tok)
	}
	none := func(string) string { return "" }
	for name, args := range map[string][2]string{"none": {"", ""}, "key without repo": {keyFile, ""}, "missing file": {keyFile + "x", "native:r"}} {
		if _, err := Resolve(args[0], grant.ScopeImport, args[1], none); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	f, err = Resolve(keyFile, grant.ScopeImport, "native:r", func(k string) string {
		return map[string]string{"MOTTE_VFS_GRANT": "static", "MOTTE_VFS_GRANT_URL": "http://x", "MOTTE_VFS_GRANT_BEARER": "b"}[k]
	})
	if err != nil {
		t.Fatal(err)
	}
	tok, err := f(ctx)
	v := grant.NewVerifier(grant.Key{Kid: "k1", Public: ml.Public(), Scopes: []grant.Scope{grant.ScopeImport}})
	if c, verr := v.Verify(tok, time.Now()); err != nil || verr != nil || c.Scope != grant.ScopeImport || c.Repo != "native:r" {
		t.Errorf("key file grant %+v %v %v", c, err, verr)
	}
}

func TestResolveReadsTheGrantUrlBeforeTheStaticGrant(t *testing.T) {
	t.Parallel()
	env := map[string]string{"MOTTE_VFS_GRANT": "static", "MOTTE_VFS_GRANT_URL": "http://grants.invalid/g", "MOTTE_VFS_GRANT_BEARER": "b"}
	if f, err := Resolve("", grant.ScopeImport, "", func(k string) string { return env[k] }); f == nil || err != nil {
		t.Fatal(err)
	}
	env["MOTTE_VFS_GRANT_BEARER"] = ""
	if _, err := Resolve("", grant.ScopeImport, "", func(k string) string { return env[k] }); err == nil {
		t.Error("a grant url without a bearer was accepted")
	}
}

func TestKeySourceConformance(t *testing.T) {
	t.Parallel()
	grantsourcetest.Run(t, func(t *testing.T, env grantsourcetest.Env) grantsource.Source {
		return (&Minter{signer: env.Signer, now: time.Now}).Source(env.Scope, env.Repo)
	})
}
