package server_test

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/bucket"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/server"
	"go.majorcontext.com/motte/internal/testhook"
	"go.majorcontext.com/motte/testserver"
	"go.majorcontext.com/tools/testcount"
)

// slowPacks holds the reads of bulk requests, and all reads of the packs made while record is set, until open closes.
type slowPacks struct {
	bucket.Store
	open   chan struct{}
	record atomic.Bool
	held   sync.Map
}

func (b *slowPacks) Create(ctx context.Context, key string, data []byte) (bool, error) {
	if b.record.Load() && strings.HasSuffix(key, ".pack") {
		b.held.Store(key, true)
	}
	return b.Store.Create(ctx, key, data)
}

func (b *slowPacks) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	if _, held := b.held.Load(key); held || bucket.Ahead(ctx) || bucket.Bulk(ctx) {
		select {
		case <-b.open:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return b.Store.GetRange(ctx, key, off, n)
}

func TestASmallReadAndAWriteDoNotWaitForBulkReadsOrForLargeUploads(t *testing.T) {
	t.Parallel()
	ts := testserver.Start(t)
	stack := testhook.Of(ts)
	slow := &slowPacks{Store: stack.Bucket, open: make(chan struct{})}
	srv := server.New(server.Config{Meta: stack.Meta, Bucket: bucket.Limit(slow, bucket.NewSlots(bucket.DefaultReads, bucket.ReservedReads)), Verifier: stack.Verifier, Limits: server.Limits{BodyPause: time.Hour}})
	testcount.Add(t, testcount.Servers)
	web := httptest.NewServer(srv.Handler())
	t.Cleanup(srv.Close)
	t.Cleanup(web.Close)
	ts.URL = web.URL
	e := &env{Server: ts, Stack: stack, t: t, url: web.URL, cp: ts.Operator, node: ts.Node}
	objs := make([]client.Object, 40)
	shas := make([]string, len(objs))
	for i := range objs {
		objs[i] = client.Object{Type: "blob", Data: fmt.Appendf(nil, "file %d", i)}
		shas[i] = gitpack.Hash(gitpack.Blob, objs[i].Data).String()
	}
	node := func(i int) *client.Client {
		return e.Client(e.nodeGrant(fmt.Sprint("w", i), 1), client.WithBudget(0))
	}
	for i := range 4 {
		e.want(e.claim(fmt.Sprint("w", i), 1, repoText), 200, "")
	}
	// The first blob is in a pack of its own, so its read does not bring the others.
	for _, part := range [][]client.Object{objs[:1], objs[1:]} {
		if _, err := node(0).PutObjects(t.Context(), part); err != nil {
			t.Fatal(err)
		}
	}
	slow.record.Store(true)
	if _, err := node(0).PutObjects(t.Context(), []client.Object{{Type: "blob", Data: []byte("held")}}); err != nil {
		t.Fatal(err)
	}
	slow.record.Store(false)
	held := append([]string{gitpack.Hash(gitpack.Blob, []byte("held")).String()}, shas...)
	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()
	stream := func(names []string) {
		for i := range 3 * 30 {
			wg.Go(func() {
				n := 0
				if err := node(i%3).BlobStream(t.Context(), names, func(string, []byte) error { n++; return nil }); err != nil || n != len(names) {
					t.Errorf("a stream of %d blobs gave %d: %v", len(names), n, err)
				}
			})
		}
	}
	// The streams that wait for their first blob start last, because they keep the others from sending theirs.
	stream(shas)
	server.WaitBulk(srv)
	stream(held)
	server.WaitHeads(srv)
	for i := range 4 {
		wg.Go(func() {
			body, never := io.Pipe()
			context.AfterFunc(ctx, func() { _ = never.CloseWithError(context.Canceled) })
			go func() { _, _ = never.Write([]byte("{")) }()
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.url+"/v1/vcs/objects", body)
			if err != nil {
				t.Error(err)
				return
			}
			req.ContentLength = 2 << 20
			req.Header.Set("Authorization", "Bearer "+e.nodeGrant(fmt.Sprintf("w%d", 2+i%2), 1))
			if resp, err := http.DefaultClient.Do(req); err == nil {
				_ = resp.Body.Close()
			}
		})
	}
	server.WaitReaders(srv)
	if got, err := node(0).Blobs(t.Context(), shas[:1]); err != nil || string(got[0]) != "file 0" {
		t.Errorf("a small read beside bulk reads: %q, %v", got, err)
	}
	if err := node(0).BlobStream(t.Context(), shas[:1], func(string, []byte) error { return nil }); err != nil {
		t.Errorf("a stream of one blob beside bulk reads: %v", err)
	}
	if _, err := node(3).PutObjects(t.Context(), []client.Object{{Type: "blob", Data: []byte(strings.Repeat("new", 9))}}); err != nil {
		t.Errorf("a small write beside bulk reads: %v", err)
	}
	close(slow.open)
}
