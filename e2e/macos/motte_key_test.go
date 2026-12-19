//go:build darwin

package macos_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/internal/vfs/transport/transporttest"
	"go.majorcontext.com/motte/signing"
	"go.majorcontext.com/motte/signing/external"
)

// motteKeyBinary is MOTTE_TEST_MOTTE_KEY, or the release build of macos/motte-key.
// MOTTE_TEST_REQUIRE_ENCLAVE=1 makes a missing binary fail the test.
func motteKeyBinary(t *testing.T) string {
	t.Helper()
	path := os.Getenv("MOTTE_TEST_MOTTE_KEY")
	if path == "" {
		path = "../../macos/motte-key/.build/release/motte-key"
	}
	abs, err := filepath.Abs(path)
	if err == nil {
		_, err = os.Stat(abs)
	}
	if err != nil {
		transporttest.SkipOrFail(t, "MOTTE_TEST_REQUIRE_ENCLAVE", "motte-key is not built: "+path)
	}
	return abs
}

func startMotteKey(t *testing.T, bin, dir, stdin string, args ...string) (stdout, stderr string, err error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, bin, args...)
	cmd.Env = append(os.Environ(), "MOTTE_KEY_DIR="+dir)
	cmd.Stdin = strings.NewReader(stdin)
	var out, errOut bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errOut
	err = cmd.Run()
	return out.String(), errOut.String(), err
}

func runMotteKey(t *testing.T, bin, dir, stdin string, args ...string) string {
	t.Helper()
	out, errOut, err := startMotteKey(t, bin, dir, stdin, args...)
	if err != nil {
		t.Fatalf("motte-key %v: %v\n%s", args, err, errOut)
	}
	return out
}

// TestMotteKeySignaturesVerifyInGo makes a Secure Enclave key in a temporary key directory and requires that the
// signatures of motte-key verify under crypto/mldsa: through the external signer, as a grant of the device kid, as a
// delegation, and as the answer of the git credential helper.
func TestMotteKeySignaturesVerifyInGo(t *testing.T) {
	t.Parallel()
	bin := motteKeyBinary(t)
	dir := filepath.Join(t.TempDir(), "keys")
	runMotteKey(t, bin, dir, "", "init")
	if st, err := os.Stat(filepath.Join(dir, "key")); err != nil || st.Mode().Perm() != 0o600 {
		t.Fatalf("the key file is %v, %v, want mode 0600", st, err)
	}

	signer := &external.Signer{Command: []string{"env", "MOTTE_KEY_DIR=" + dir, bin}}
	pub, err := signer.PublicKey()
	if err != nil {
		t.Fatalf("pub: %v", err)
	}
	device := signing.KeyID("dk_", pub)
	now := time.Now()

	g := grant.Signer{Kid: device, Key: signer}
	tok, err := g.Mint(grant.Claims{Scope: grant.ScopeWrite, Repo: "native:acme/widgets", Exp: now.Add(grant.ShortLife).Unix()})
	if err != nil {
		t.Fatalf("mint a grant with the Enclave key: %v", err)
	}
	claims, err := grant.VerifyWith(tok, now, func(kid string) (signing.Public, []grant.Scope, bool) {
		return pub, []grant.Scope{grant.ScopeRead, grant.ScopeWrite}, kid == device
	})
	if err != nil || claims.Repo != "native:acme/widgets" {
		t.Fatalf("the grant of the Enclave key verifies as %+v, %v", claims, err)
	}

	agent, err := signing.Generate()
	if err != nil {
		t.Fatal(err)
	}
	label := "box \"1\" <é>\\"
	text := runMotteKey(t, bin, dir, agent.Public().String(), "delegate", "--agent-key", "-", "--repo", "native:acme/widgets",
		"--scope", "read", "--scope", "write", "--ttl", "1h", "--label", label, "--principal", "a@example.com")
	d, payload, sig, err := grant.ParseDelegation(strings.TrimSpace(text))
	if err != nil {
		t.Fatalf("parse the delegation: %v", err)
	}
	if err := d.Verify(pub, payload, sig, time.Now()); err != nil {
		t.Fatalf("verify the delegation: %v", err)
	}
	if d.Kid != device || d.AgentKid != signing.KeyID("ak_", agent.Public()) || d.Label != label || d.Principal != "a@example.com" {
		t.Fatalf("the delegation is %+v", d)
	}
	_, refusal, err := startMotteKey(t, bin, dir, agent.Public().String(), "delegate", "--agent-key", "-", "--repo", "native:acme/widgets",
		"--scope", "read", "--ttl", "13h", "--label", "l", "--principal", "a@example.com")
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 2 || !strings.Contains(refusal, "--ttl is at most 12h") {
		t.Fatalf("a delegation of 13h gave %v and %q, want exit 2 and the ttl refusal", err, refusal)
	}

	cfg := `{"hosts":[{"host":"git.example.com","repo_prefix":"git/","principal":"a@example.com","scope":"read"}]}`
	if err := os.WriteFile(filepath.Join(dir, "config.json"), []byte(cfg), 0o600); err != nil {
		t.Fatal(err)
	}
	reply := runMotteKey(t, bin, dir, "protocol=https\nhost=git.example.com\npath=git/native/acme/widgets.git\n\n", "git-credential", "get")
	var pass, expiry string
	for _, line := range strings.Split(reply, "\n") {
		if v, ok := strings.CutPrefix(line, "password="); ok {
			pass = v
		}
		if v, ok := strings.CutPrefix(line, "password_expiry_utc="); ok {
			expiry = v
		}
	}
	if want := fmt.Sprint(time.Now().Unix()); len(expiry) != len(want) {
		t.Fatalf("password_expiry_utc is %q", expiry)
	}
	claims, err = grant.VerifyWith(pass, time.Now(), func(kid string) (signing.Public, []grant.Scope, bool) {
		return pub, []grant.Scope{grant.ScopeRead, grant.ScopeWrite}, kid == device
	})
	if err != nil || claims.Scope != grant.ScopeRead || claims.Repo != "native:acme/widgets" {
		t.Fatalf("the credential answer verifies as %+v, %v", claims, err)
	}
	if got := runMotteKey(t, bin, dir, "protocol=https\nhost=other.example.com\npath=git/native/a/b.git\n\n", "git-credential", "get"); got != "" {
		t.Fatalf("an unlisted host got %q", got)
	}
}
