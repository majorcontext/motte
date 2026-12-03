package nodegrant

import (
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
