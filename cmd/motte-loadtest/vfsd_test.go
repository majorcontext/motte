package main

import (
	"bytes"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/pem"
	"os"
	"path/filepath"
	"testing"

	"github.com/majorcontext/motte/api"
	"github.com/majorcontext/motte/testserver"
)

func TestRawTreeRebuildsTheBytesThatNameAnEditedTree(t *testing.T) {
	t.Parallel()
	blob := bytes.Repeat([]byte{0xab}, 20)
	dir := bytes.Repeat([]byte{0xcd}, 20)
	ents := []api.TreeEntry{
		{Name: base64.StdEncoding.EncodeToString([]byte("a.go")), Mode: "100644", SHA: hex.EncodeToString(blob)},
		{Name: base64.StdEncoding.EncodeToString([]byte("sub")), Mode: "040000", SHA: hex.EncodeToString(dir)},
	}
	want := append(append([]byte("100644 a.go\x00"), blob...), append([]byte("40000 sub\x00"), dir...)...)
	if got := rawTree(ents); !bytes.Equal(got, want) {
		t.Errorf("rawTree = %q, want %q", got, want)
	}
}

// loadFlags starts a service, generates a small repository in it and returns the flags that name them.
func loadFlags(t *testing.T) []string {
	t.Helper()
	srv := testserver.Start(t)
	der, err := x509.MarshalPKCS8PrivateKey(srv.Operator.Key)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	key := filepath.Join(dir, "key.pem")
	if err := os.WriteFile(key, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	common := []string{"-url", srv.URL, "-key", key, "-kid", srv.Operator.Kid, "-out", dir}
	if err := runGen(t.Context(), append(common, "-objects", "1500", "-files", "100")); err != nil {
		t.Fatal(err)
	}
	return common
}

func TestTheVfsdAndWritersScenariosRunAgainstTheService(t *testing.T) {
	t.Parallel()
	common := loadFlags(t)
	run := func(t *testing.T, extra ...string) map[string]opReport {
		var f runFlags
		rep, err := loadReport(t.Context(), &f, append(append([]string{}, common...), append(extra, "-json")...))
		if err != nil {
			t.Fatal(err)
		}
		ops := map[string]opReport{}
		for _, o := range rep.Ops {
			ops[o.Op] = o
		}
		return ops
	}
	t.Run("vfsd mounts, reads, snapshots and lands", func(t *testing.T) {
		t.Parallel()
		run(t, "-scenario", "vfsd", "-c", "2", "-d", "2s", "-cold-rate", "0")
	})
	for _, via := range []string{"git", "node"} {
		t.Run("writers push by "+via, func(t *testing.T) {
			t.Parallel()
			ops := run(t, "-scenario", "writers", "-via", via, "-c", "2", "-landers", "1", "-d", "3s", "-think", "0")
			for _, name := range []string{"push", "visible", "fetch", "land"} {
				if o := ops[name]; o.Count == 0 || o.Errors > 0 {
					t.Errorf("%s: %+v, want steps and no errors", name, o)
				}
			}
		})
	}
}
