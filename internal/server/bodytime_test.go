package server_test

import (
	"bufio"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/store"
	"go.majorcontext.com/motte/internal/testhook"
	"go.majorcontext.com/motte/testserver"
)

func TestARequestEndsWhenItsBodyDoesNotArrive(t *testing.T) {
	t.Parallel()
	ts := testserver.Start(t, testserver.WithLimits(testserver.Limits{BodyTimeout: 20 * time.Millisecond}))
	e := &env{Server: ts, Stack: testhook.Of(ts), t: t, url: ts.URL, cp: ts.Operator, node: ts.Node}
	// The repository is written below the server, whose limit would hold for a request of the setup too.
	repo, err := store.ParseRepo(repoText)
	if err != nil {
		t.Fatal(err)
	}
	names, err := store.New(e.Bucket, e.Meta).PutObjects(t.Context(), repo, []gitpack.Object{{Type: gitpack.Blob}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.Meta.MergeRef(t.Context(), repoText, "main", 0, names[0].String()); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		line, token, headers string
		want                 int
	}{
		{"POST /v1/repos", e.operator(), "Content-Length: 100", 400},
		{"POST /v1/repos", e.operator(), "Transfer-Encoding: chunked", 400},
		{"PUT /v1/vcs/refs/x", e.readGrant(repoText), "Content-Length: 100", 403},
		{"GET /v1/repos", e.operator(), "Content-Length: 100", 200},
		{"POST /v1/none", "", "Content-Length: 100", 404},
		{"POST /git/gh/acme/widgets.git/git-upload-pack", e.readGrant(repoText), "Git-Protocol: version=2\r\nContent-Length: 100", 400},
		{"POST /git/gh/acme/widgets.git/git-upload-pack", e.readGrant(repoText), "Git-Protocol: version=2\r\nContent-Encoding: gzip\r\nTransfer-Encoding: chunked", 400},
	} {
		conn, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", strings.TrimPrefix(ts.URL, "http://"))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := fmt.Fprintf(conn, "%s HTTP/1.1\r\nHost: motte\r\nAuthorization: Bearer %s\r\n%s\r\n\r\n", c.line, c.token, c.headers); err != nil {
			t.Fatal(err)
		}
		resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
		if err != nil || resp.StatusCode != c.want {
			t.Errorf("%s with %q and no body: %v, %v, want %d", c.line, c.headers, resp, err, c.want)
		}
		_ = conn.Close()
	}
}

func TestABodyThatHasNotBegunHoldsNoPlace(t *testing.T) {
	t.Parallel()
	ts := testserver.Start(t, testserver.WithLimits(testserver.Limits{BodyStart: time.Hour}))
	e := newEnvOn(t, func(testing.TB) *testserver.Server { return ts })
	for _, ws := range []string{"ws1", "ws2", "ws3"} {
		e.want(e.claim(e.nameOf(ws), 1, e.repoName()), 200, "")
	}
	var idle []net.Conn
	for _, ws := range []string{"ws1", "ws1", "ws2", "ws2"} {
		conn, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", strings.TrimPrefix(e.url, "http://"))
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = conn.Close() }()
		idle = append(idle, conn)
		if _, err := fmt.Fprintf(conn, "POST /v1/vcs/objects HTTP/1.1\r\nHost: motte\r\nAuthorization: Bearer %s\r\nContent-Length: %d\r\nExpect: 100-continue\r\n\r\n", e.nodeGrant(e.nameOf(ws), 1), 2<<20); err != nil {
			t.Fatal(err)
		}
		if line, err := bufio.NewReader(conn).ReadString('\n'); err != nil || !strings.Contains(line, "100 Continue") {
			t.Fatalf("an upload of %s that sends no body: %q, %v, want 100 Continue", ws, line, err)
		}
	}
	if _, err := e.Client(e.nodeGrant(e.nameOf("ws3"), 1)).PutObjects(t.Context(), []client.Object{{Type: "blob", Data: make([]byte, 1<<20)}}); err != nil {
		t.Fatalf("an upload beside four uploads whose bodies have not begun: %v", err)
	}
	for _, conn := range idle {
		_ = conn.SetReadDeadline(time.Now())
		if n, err := conn.Read(make([]byte, 1)); n != 0 || !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Errorf("an upload that sends no body got an answer before the other upload ended: %d bytes, %v", n, err)
		}
	}
}

func TestABodyEndsWhenItStartsLateOrPauses(t *testing.T) {
	t.Parallel()
	ts := testserver.Start(t, testserver.WithLimits(testserver.Limits{BodyTimeout: time.Hour, BodyStart: 20 * time.Millisecond, BodyPause: 20 * time.Millisecond}))
	for _, sent := range []string{"", "{"} {
		conn, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", strings.TrimPrefix(ts.URL, "http://"))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := fmt.Fprintf(conn, "POST /v1/repos HTTP/1.1\r\nHost: motte\r\nAuthorization: Bearer %s\r\nContent-Length: 100\r\n\r\n%s", ts.OperatorGrant(t), sent); err != nil {
			t.Fatal(err)
		}
		if resp, err := http.ReadResponse(bufio.NewReader(conn), nil); err != nil || resp.StatusCode != 400 || !resp.Close {
			t.Errorf("a body of 100 bytes that stops after %q: %v, %v, want 400 and a closed connection", sent, resp, err)
		}
		_ = conn.Close()
	}
}
