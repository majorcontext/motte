package server_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"

	"github.com/majorcontext/motte/api"
	"github.com/majorcontext/motte/client"
	"github.com/majorcontext/motte/internal/gitpack"
)

const largeBlob = 17 << 20

func largeBlobData() ([]byte, string) {
	data := bytes.Repeat([]byte("0123456789abcdef"), largeBlob/16)
	return data, gitpack.Hash(gitpack.Blob, data).String()
}

func (e *env) rawPut(path, token string, length int64, body []byte) (int, string) {
	e.t.Helper()
	host := strings.TrimPrefix(e.url, "http://")
	conn, err := net.Dial("tcp", host)
	if err != nil {
		e.t.Fatal(err)
	}
	defer conn.Close()
	fmt.Fprintf(conn, "PUT %s HTTP/1.1\r\nHost: %s\r\nAuthorization: Bearer %s\r\nContent-Type: application/octet-stream\r\nContent-Length: %d\r\n\r\n", path, host, token, length)
	_, _ = conn.Write(body)
	if int64(len(body)) < length {
		if tc, ok := conn.(*net.TCPConn); ok {
			_ = tc.CloseWrite()
		}
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		return 0, err.Error()
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	var env api.ErrorBody
	_ = json.Unmarshal(raw, &env)
	return resp.StatusCode, string(env.Error.Code)
}

func TestLargeBlobUploadEndedEarlyStoresNothing(t *testing.T) {
	t.Parallel()
	e := newEnvOn(t, sqliteBackend)
	e.want(e.claim("ws1", 1, repoText), 200, "")
	data, sha := largeBlobData()
	node := e.nodeGrant("ws1", 1)
	status, code := e.rawPut("/v1/vcs/blobs/"+sha, node, int64(len(data)), data[:3<<20])
	if !(status == http.StatusBadRequest && code == string(api.CodeInvalidBody)) && status != 499 {
		t.Errorf("a body that ended before its length answered %d %q, want 400 invalid_body or 499", status, code)
	}
	c := e.Client(node)
	_, _, err := openAndClose(c, sha)
	refuses(t, err, client.ErrNotFound, 404)
	if err := c.PutBlob(context.Background(), sha, int64(len(data)), bytes.NewReader(data)); err != nil {
		t.Fatalf("the retry of the whole upload failed: %v", err)
	}
	got, err := readBlob(c, sha)
	if err != nil || !bytes.Equal(got, data) {
		t.Errorf("blob after the retry = %d bytes, %v; want the %d bytes that were sent", len(got), err, len(data))
	}
}

func openAndClose(c *client.Client, sha string) (int64, []byte, error) {
	n, rc, err := c.OpenBlob(context.Background(), sha)
	if err != nil {
		return 0, nil, err
	}
	defer rc.Close()
	head := make([]byte, 1)
	_, err = io.ReadFull(rc, head)
	return n, head, err
}

func readBlob(c *client.Client, sha string) ([]byte, error) {
	_, rc, err := c.OpenBlob(context.Background(), sha)
	if err != nil {
		return nil, err
	}
	defer rc.Close()
	return io.ReadAll(rc)
}

func TestLargeBlobDownloadCutByTheReaderLeavesTheBlobWhole(t *testing.T) {
	t.Parallel()
	e := newEnvOn(t, sqliteBackend)
	e.want(e.claim("ws1", 1, repoText), 200, "")
	data, sha := largeBlobData()
	c := e.Client(e.nodeGrant("ws1", 1))
	if err := c.PutBlob(context.Background(), sha, int64(len(data)), bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}
	if n, _, err := openAndClose(c, sha); err != nil || n != int64(len(data)) {
		t.Fatalf("first read = %d, %v; want the length %d", n, err, len(data))
	}
	got, err := readBlob(c, sha)
	if err != nil || !bytes.Equal(got, data) {
		t.Errorf("read after a cut read = %d bytes, %v; want the whole blob", len(got), err)
	}
}

func TestBlobUploadLengthRules(t *testing.T) {
	t.Parallel()
	e := newEnvOn(t, sqliteBackend)
	e.want(e.claim("ws1", 1, repoText), 200, "")
	node := e.nodeGrant("ws1", 1)
	sha := strings.Repeat("a", 40)
	for _, c := range []struct {
		name   string
		length int64
		status int
		code   api.Code
	}{
		{"length of 16 MiB, which the other routes carry", 16 << 20, 400, api.CodeObjectInvalid},
		{"length over 256 MiB", 257 << 20, 413, api.CodeObjectTooLarge},
	} {
		t.Run(c.name, func(t *testing.T) {
			status, code := e.rawPut("/v1/vcs/blobs/"+sha, node, c.length, nil)
			if status != c.status || code != string(c.code) {
				t.Errorf("answered %d %q, want %d %q", status, code, c.status, c.code)
			}
		})
	}
}
