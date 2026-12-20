package d1_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"go.majorcontext.com/tools/testcount"

	"go.majorcontext.com/motte/meta"
	"go.majorcontext.com/motte/meta/d1"
)

// TestRealProxy runs the Worker of deploy/cloudflare/d1proxy on local D1. It needs `npm install` in that directory and
// MOTTE_D1_WRANGLER=1.
func TestRealProxy(t *testing.T) {
	t.Parallel()
	// Two wrangler processes that start together in one directory can fail to start, so the cases run in turn.
	t.Run("with a token", realProxyWithToken)
	t.Run("without a token", realProxyWithoutToken)
}

func realProxyWithToken(t *testing.T) {
	ctx := context.Background()
	addr := startWorker(t, "--var", "TOKEN:local")
	s, err := d1.Open(ctx, "http://"+addr, "local")
	if err != nil {
		t.Fatal(err)
	}
	r := meta.Repo{Path: "acme/widgets", Name: "widgets", Owner: "o1"}
	const commit = "1111111111111111111111111111111111111111"
	if err := s.CreateRepo(ctx, r, "gh:acme/widgets", commit); err != nil {
		t.Fatal(err)
	}
	if err := s.CreateRepo(ctx, r, "gh:acme/widgets", commit); !errors.Is(err, meta.ErrExists) {
		t.Fatalf("second create = %v, want ErrExists", err)
	}
	if ref, err := s.Ref(ctx, "gh:acme/widgets", "main"); err != nil || ref.Commit != commit {
		t.Fatalf("ref = %+v, %v", ref, err)
	}
	if heads, err := s.EventHeads(ctx); err != nil || len(heads) != 64 {
		t.Fatalf("heads = %d, %v", len(heads), err)
	}
	checkRefusalHidesDetail(t, addr)
	checkLargeValues(t, s, "http://"+addr, "local")
	body := bytes.Repeat([]byte{0xAB, 0x00, 0xFF, 0x01}, d1.MaxManifest/4)
	if _, err := s.SwapManifest(ctx, "gh:acme/largest", 0, body); err != nil {
		t.Fatalf("swap of %d bytes: %v", len(body), err)
	}
	if m, err := s.Manifest(ctx, "gh:acme/largest"); err != nil || !bytes.Equal(m.Body, body) {
		t.Fatalf("manifest of %d bytes read back as %d bytes, %v", len(body), len(m.Body), err)
	}
}

func checkRefusalHidesDetail(t *testing.T, addr string) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, "http://"+addr+"/query", strings.NewReader(`{"sql":"SELECT * FROM secret_table_name","params":[]}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer local")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusBadRequest || string(body) != `{"error":"D1 refused the request"}` {
		t.Fatalf("refused statement answered %d %s, want 400 with the fixed message", resp.StatusCode, body)
	}
}

// realProxyWithoutToken runs the Worker with no TOKEN secret. It must refuse every request, whatever the header.
func realProxyWithoutToken(t *testing.T) {
	addr := startWorker(t)
	for _, auth := range []string{"Bearer undefined", "Bearer ", "Bearer", ""} {
		req, err := http.NewRequest(http.MethodPost, "http://"+addr+"/query", strings.NewReader(`{"sql":"SELECT 1","params":[]}`))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", auth)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusInternalServerError {
			t.Errorf("Authorization %q answered %d, want 500", auth, resp.StatusCode)
		}
	}
}

// startWorker runs the Worker on local D1 with the extra arguments of wrangler and returns its address. It skips the
// test unless MOTTE_D1_WRANGLER=1.
func startWorker(t *testing.T, args ...string) string {
	t.Helper()
	if os.Getenv("MOTTE_D1_WRANGLER") != "1" {
		t.Skip("set MOTTE_D1_WRANGLER=1 to run the Worker on local D1")
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	_ = l.Close()
	cmd := testcount.Command(t, "npx", append([]string{"wrangler", "dev", "--local", "--port", strconv.Itoa(port), "--persist-to", t.TempDir()}, args...)...)
	cmd.Dir = filepath.Join("..", "..", "deploy", "cloudflare", "d1proxy")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
	for i := 0; ; i++ {
		c, err := net.Dial("tcp", addr)
		if err == nil {
			_ = c.Close()
			return addr
		}
		if i == 120 {
			t.Fatal("the Worker did not start")
		}
		time.Sleep(500 * time.Millisecond) //lint:allow wallclock waits for a child process, which no bubble can hold
	}
}
