package server_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/majorcontext/motte/client"
	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/server"
	"github.com/majorcontext/motte/internal/store"
	"github.com/majorcontext/motte/internal/testhook"
	"github.com/majorcontext/motte/testserver"
	"github.com/majorcontext/tools/testcount"
)

// Clients that send a read of a large blob and never read the answer must not hold the memory budget for as long as
// they keep their sockets open: a request of another client still gets its reservation.
const (
	stallBlobBytes = 6 << 20
	stallFreeBytes = 60 << 20
)

func TestClientsThatStopReadingDoNotHoldTheMemoryBudget(t *testing.T) {
	t.Parallel()
	ts := testserver.Start(t)
	stack := testhook.Of(ts)
	srv := server.New(server.Config{Meta: stack.Meta, Bucket: stack.Bucket, Verifier: stack.Verifier, Limits: server.Limits{WriteStall: 300 * time.Millisecond}})
	testcount.Add(t, testcount.Servers)
	web := httptest.NewServer(srv.Handler())
	t.Cleanup(srv.Close)
	t.Cleanup(web.Close)
	ts.URL = web.URL
	e := &env{Server: ts, Stack: stack, t: t, url: web.URL, cp: ts.Operator, node: ts.Node}
	e.want(e.claim("ws1", 1, repoText), 200, "")
	big := bytes.Repeat([]byte("s"), stallBlobBytes)
	pack, idx, _ := gitpack.Build([]gitpack.Object{{Type: gitpack.Blob, Data: big}})
	sum := sha256.Sum256(pack)
	if err := e.Client(e.importGrant(repoText), client.WithBudget(time.Minute)).ImportPack(t.Context(), hex.EncodeToString(sum[:]), idx, pack); err != nil {
		t.Fatal(err)
	}
	sha := gitpack.Hash(gitpack.Blob, big).String()
	server.HoldBudget(t, srv, store.MemoryBudget-stallFreeBytes)
	body := fmt.Sprintf(`{"shas":[%q]}`, sha)
	for range 8 {
		conn, err := net.Dial("tcp", strings.TrimPrefix(e.url, "http://"))
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		_ = conn.(*net.TCPConn).SetReadBuffer(4096)
		_, _ = fmt.Fprintf(conn, "POST /v1/vcs/blobs/batch HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer %s\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n%s", e.readGrant(repoText), len(body), body)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	if _, err := e.Client(e.readGrant(repoText), client.WithBudget(0)).Has(ctx, []string{sha}); err != nil {
		t.Errorf("Has after 8 reads that nobody consumes = %v; want an answer, because a response that its client does not read must release its reservation", err)
	}
}
