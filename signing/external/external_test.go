package external_test

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"go.majorcontext.com/motte/signing"
	"go.majorcontext.com/motte/signing/external"
	"go.majorcontext.com/motte/signing/signingtest"
)

const (
	keyEnv  = "SIGNING_TEST_HELPER_KEY"
	badEnv  = "SIGNING_TEST_HELPER_BAD"
	failEnv = "SIGNING_TEST_HELPER_FAIL_PUB_FILE"
)

func TestHelperProcess(t *testing.T) {
	t.Parallel()
	path := os.Getenv(keyEnv)
	if path == "" {
		t.Skip("runs only as the helper process of the signer tests")
	}
	text, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	key, err := signing.ParsePrivate(string(text))
	if err != nil {
		t.Fatal(err)
	}
	args := os.Args[slices.Index(os.Args, "--")+1:]
	switch args[0] {
	case "pub":
		if _, err := os.Stat(os.Getenv(failEnv)); err == nil {
			os.Exit(1)
		}
		os.Stdout.WriteString(key.Public().String())
	case "sign":
		msg, _ := io.ReadAll(os.Stdin)
		if os.Getenv(badEnv) != "" {
			msg = append(msg, 'x')
		}
		sig, err := key.Sign(args[2], msg)
		if err != nil {
			os.Exit(1)
		}
		os.Stdout.Write(sig)
	default:
		os.Exit(2)
	}
	os.Exit(0)
}

func helper(t *testing.T, env ...string) *external.Signer {
	k, err := signing.Generate()
	if err != nil {
		t.Fatal(err)
	}
	pem, _ := k.PEM()
	path := filepath.Join(t.TempDir(), "key.pem")
	if err := os.WriteFile(path, pem, 0o600); err != nil {
		t.Fatal(err)
	}
	cmd := append([]string{"env", keyEnv + "=" + path}, env...)
	return &external.Signer{Command: append(cmd, os.Args[0], "-test.run=^TestHelperProcess$", "--")}
}

func TestExternalSigner(t *testing.T) {
	t.Parallel()
	signingtest.Run(t, func(t *testing.T) signing.Signer { return helper(t) })
}

func TestSignerNamesTheCommandAndNeverTheMessage(t *testing.T) {
	t.Parallel()
	for name, command := range map[string][]string{"nonzero exit": {"sh", "-c", "echo secret >&2; exit 1"}, "no output": {"true", "secret"}, "output held open": {"sh", "-c", "sleep 20 & : secret"}} {
		var said bytes.Buffer
		_, err := (&external.Signer{Command: command, Stderr: &said}).Sign("c", []byte("secret message"))
		if name == "nonzero exit" && said.String() != "secret\n" {
			t.Errorf("Stderr got %q, want what the command said", &said)
		}
		if err == nil || !strings.Contains(err.Error(), command[0]) || strings.Contains(err.Error(), "secret") {
			t.Errorf("%s: error = %v", name, err)
		}
	}
}

func TestSignerRefusesASignatureThatDoesNotVerify(t *testing.T) {
	t.Parallel()
	s := helper(t, badEnv+"=1")
	sig, err := s.Sign("c", []byte("secret message"))
	if err == nil || sig != nil || !strings.Contains(err.Error(), "env") || strings.Contains(err.Error(), "secret") {
		t.Errorf("Sign = %v, %v", sig, err)
	}
}

func TestAFailedPubIsTriedAgain(t *testing.T) {
	t.Parallel()
	flag := filepath.Join(t.TempDir(), "fail")
	if err := os.WriteFile(flag, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	s := helper(t, failEnv+"="+flag)
	if _, err := s.PublicKey(); err == nil || s.Public().String() != "" {
		t.Fatalf("a failing pub gave a key: %v", err)
	}
	if err := os.Remove(flag); err != nil {
		t.Fatal(err)
	}
	if p, err := s.PublicKey(); err != nil || p.String() == "" {
		t.Errorf("PublicKey after recovery = %q, %v", p.String(), err)
	}
}
