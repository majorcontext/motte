package server_test

import (
	"bufio"
	"fmt"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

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
