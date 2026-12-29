package server_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/server"
	"go.majorcontext.com/motte/internal/store"
	"go.majorcontext.com/motte/internal/testhook"
	"go.majorcontext.com/motte/meta"
	"go.majorcontext.com/tools/testcount"
)

func TestARegisteredKeyHasOneShareUnderAnyName(t *testing.T) {
	t.Parallel()
	r := newKeyRig(t)
	st := testhook.Of(r.Server)
	slow := &slowPacks{Store: st.Bucket, open: make(chan struct{})}
	srv := server.New(server.Config{Meta: st.Meta, Bucket: slow, Verifier: st.Verifier, DeviceKeys: r.v})
	testcount.Add(t, testcount.Servers)
	web := httptest.NewServer(srv.Handler())
	t.Cleanup(srv.Close)
	t.Cleanup(web.Close)
	as := func(token string) *client.Client {
		return client.New(web.URL, client.StaticGrant(token), client.WithBudget(0))
	}
	slow.record.Store(true)
	pack, index, names := gitpack.Build([]gitpack.Object{{Type: gitpack.Commit, Data: fmt.Appendf(nil, "tree %s\nauthor a <a> 0 +0000\ncommitter a <a> 0 +0000\n\nheld\n", gitpack.Hash(gitpack.Tree, nil))}})
	sum := sha256.Sum256(pack)
	if err := as(r.ImportGrant(t, r.Text)).ImportPack(t.Context(), hex.EncodeToString(sum[:]), index, pack); err != nil {
		t.Fatal(err)
	}
	slow.record.Store(false)
	priv, kid := r.device(meta.KeyFile, "p", r.Text)
	agent, now := newPrivate(t), time.Now()
	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()
	// Each read holds 4 MiB, so without a share for the key they take the whole budget.
	const reads = store.MemoryBudget/(4<<20) + 8
	for i := range reads {
		token, err := grant.Signer{Kid: kid, Key: priv}.Mint(grant.Claims{Scope: grant.ScopeRead, Repo: r.Text, Subject: fmt.Sprint("s", i), WS: fmt.Sprint("w", i), Exp: time.Now().Add(time.Minute).Unix()})
		if err != nil {
			t.Fatal(err)
		}
		if i%2 == 0 {
			token = withDelegation(keyGrant(t, agent, "ak_", "read", r.Text), delegate(t, priv, priv, agent, "p", []string{"read"}, []string{r.Text}, now, now.Add(time.Hour)))
		}
		wg.Go(func() {
			req, _ := http.NewRequestWithContext(ctx, http.MethodGet, web.URL+"/v1/vcs/commits/"+names[0].String()+"?repo="+r.Text, nil)
			req.Header.Set("Authorization", "Bearer "+token)
			if resp, err := http.DefaultClient.Do(req); err == nil {
				_ = resp.Body.Close()
				t.Errorf("a read ended with status %d before its pack was open", resp.StatusCode)
			}
		})
	}
	if n := server.WaitCallers(srv, reads); n != 1 {
		t.Errorf("the reads of one key and of its agent count as %d callers, want 1", n)
	}
	if _, err := as(r.ReadToken(r.Text)).Has(t.Context(), []string{r.root}); err != nil {
		t.Errorf("a request of another caller beside the reads of one key: %v", err)
	}
}

func TestARequestThatWaitsTooLongForMemoryIsBusy(t *testing.T) {
	t.Parallel()
	r := newKeyRig(t)
	st := testhook.Of(r.Server)
	srv := server.New(server.Config{Meta: st.Meta, Bucket: st.Bucket, Verifier: st.Verifier, Limits: server.Limits{MemoryWait: time.Nanosecond}})
	testcount.Add(t, testcount.Servers)
	t.Cleanup(srv.Close)
	server.HoldBudget(t, srv, store.MemoryBudget-1<<20)
	ask := func(ctx context.Context, method, path, token string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		req := httptest.NewRequestWithContext(ctx, method, path, nil)
		req.Header.Set("Authorization", "Bearer "+token)
		srv.Handler().ServeHTTP(w, req)
		return w
	}
	if w := ask(t.Context(), "GET", "/v1/vcs/commits/"+r.root, r.ReadToken(r.Text)); w.Code != 503 || w.Header().Get("Retry-After") == "" {
		t.Errorf("a read that found no memory: %d %v %s", w.Code, w.Header(), w.Body)
	}
	if _, err := st.Meta.Claim(t.Context(), "ws-busy", 1, "o1", r.Text); err != nil {
		t.Fatal(err)
	}
	server.HoldChunkPlace(t, srv, r.Text)
	if w := ask(t.Context(), "PUT", "/v1/vcs/layer-chunks/"+strings.Repeat("a", 64), r.NodeGrant(t, "ws-busy", 1, r.Text)); w.Code != 503 || w.Header().Get("Retry-After") == "" {
		t.Errorf("a layer chunk that found no place: %d %v %s", w.Code, w.Header(), w.Body)
	}
	// The clients of these routes have no time limit and do not repeat the request, so the request waits on.
	for method, token := range map[string]string{"PUT": r.ImportGrant(t, r.Text), "GET": r.ReadToken(r.Text)} {
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan int)
		go func() {
			done <- ask(ctx, method, "/v1/vcs/blobs/"+r.root, token).Code
		}()
		for !server.BudgetWaited(srv) {
			select {
			case code := <-done:
				t.Fatalf("%s of a large blob did not wait: %d", method, code)
			default:
				runtime.Gosched()
			}
		}
		cancel()
		if code := <-done; code == 503 {
			t.Errorf("%s of a large blob was refused as busy", method)
		}
	}
}
