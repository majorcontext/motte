package server_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"github.com/majorcontext/motte/internal/server/servertest"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/majorcontext/motte/client"
	"github.com/majorcontext/motte/internal/gitpack"
)

// A blob over 16 MiB must go in by PUT /v1/vcs/blobs and come back whole by GET and by a git clone, whose checkout
// wants the blob by name after a clone without blobs and whose ref list peels a tag of the blob, while the object
// route refuses it, and a put of other bytes under its name, of a small blob, of a short body, or with a read grant
// is refused.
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
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("the git binary is not installed")
	}
	raw, _ := hex.DecodeString(sha)
	names, err := node.PutObjects(ctx, []client.Object{{Type: "tree", Data: append([]byte("100644 big.bin\x00"), raw...)}})
	if err != nil {
		t.Fatal(err)
	}
	commit := fmt.Sprintf("tree %s\nauthor a <a@example.com> 0 +0000\ncommitter a <a@example.com> 0 +0000\n\nlarge\n", names[0])
	if names, err = node.PutObjects(ctx, []client.Object{{Type: "commit", Data: []byte(commit)}}); err != nil {
		t.Fatal(err)
	}
	for ref, target := range map[string]string{"main": names[0], "refs/tags/big": sha} {
		if _, err := node.SwapRef(ctx, ref, 0, target); err != nil {
			t.Fatal(err)
		}
	}
	dir := t.TempDir()
	(&servertest.GitEnv{Env: servertest.EnvOf(t, e.Server)}).Git(dir, true, "clone", "-q", "--filter=blob:none", strings.Replace(e.url, "http://", "http://git:"+e.readGrant(repoText)+"@", 1)+"/git/gh/acme/widgets.git", "c")
	if got, err := os.ReadFile(dir + "/c/big.bin"); err != nil || !bytes.Equal(got, big) {
		t.Errorf("clone: %v, equal %v", err, bytes.Equal(got, big))
	}
}
