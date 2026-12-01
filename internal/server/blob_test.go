package server_test

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"

	"github.com/majorcontext/motte/client"
	"github.com/majorcontext/motte/internal/gitpack"
)

// A blob over 16 MiB must go in by PUT /v1/vcs/blobs and come back whole by GET, while the object route refuses it,
// and a put of other bytes under its name, of a small blob, or with a read grant is refused.
func TestALargeBlobRoundTripsThroughTheBlobRoutes(t *testing.T) {
	t.Parallel()
	e := newEnvOn(t, sqliteBackend)
	e.want(e.claim("ws1", 1, repoText), 200, "")
	ctx := context.Background()
	node := e.Client(e.nodeGrant("ws1", 1))
	big := bytes.Repeat([]byte("large "), gitpack.MaxObjectBytes/6+1)
	sha := gitpack.Hash(gitpack.Blob, big).String()
	refuses(t, node.PutBlob(ctx, sha, int64(len(big)), bytes.NewReader(append([]byte("x"), big[1:]...))), client.ErrObjectInvalid, 400)
	small := []byte("small")
	refuses(t, node.PutBlob(ctx, gitpack.Hash(gitpack.Blob, small).String(), 5, bytes.NewReader(small)), client.ErrObjectInvalid, 400)
	refuses(t, e.Client(e.readGrant(repoText)).PutBlob(ctx, sha, int64(len(big)), bytes.NewReader(big)), client.ErrRepoForbidden, 403)
	if err := e.Client(e.importGrant(repoText)).PutBlob(ctx, sha, int64(len(big)), bytes.NewReader(big)); err != nil {
		t.Fatal(err)
	}
	size, rc, err := e.Client(e.readGrant(repoText)).OpenBlob(ctx, sha)
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	if got, err := io.ReadAll(rc); err != nil || size != int64(len(big)) || !bytes.Equal(got, big) {
		t.Errorf("get: %v, size %d, equal %v", err, size, bytes.Equal(got, big))
	}
	_, err = node.Object(ctx, sha)
	refuses(t, err, client.ErrObjectTooLarge, 413)
	conn, err := net.Dial("tcp", strings.TrimPrefix(e.url, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	other := gitpack.Hash(gitpack.Blob, append(big, '!')).String()
	_, _ = fmt.Fprintf(conn, "PUT /v1/vcs/blobs/%s HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer %s\r\nContent-Length: %d\r\n\r\n", other, e.nodeGrant("ws1", 1), len(big)+1)
	_, _ = conn.Write(big[:1<<20])
	_ = conn.(*net.TCPConn).CloseWrite()
	if resp, err := http.ReadResponse(bufio.NewReader(conn), nil); err != nil || resp.StatusCode/100 != 4 {
		t.Errorf("a short body: %v %v, want a fault of the sender, not of the service", resp, err)
	}
}
