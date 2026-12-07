package client_test

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"go.opentelemetry.io/otel/trace"

	"github.com/majorcontext/motte/api"
	"github.com/majorcontext/motte/client"
)

func TestWireCodesMapToSentinels(t *testing.T) {
	t.Parallel()
	cases := map[api.Code]error{
		api.CodeNotFound:           client.ErrNotFound,
		api.CodeGenerationConflict: client.ErrGenerationConflict,
		api.CodeClaimLost:          client.ErrClaimLost,
		api.CodeObjectInvalid:      client.ErrObjectInvalid,
		api.CodeObjectTooLarge:     client.ErrObjectTooLarge,
		api.CodeRepoForbidden:      client.ErrRepoForbidden,
		api.CodeWorkspaceConflict:  client.ErrWorkspaceConflict,
		api.CodeWorkspaceDeleted:   client.ErrWorkspaceDeleted,
		api.CodeUnauthorized:       client.ErrUnauthorized,
		api.CodeInvalidBody:        client.ErrInvalidBody,
		api.CodeInternal:           client.ErrInternal,
	}
	for code, want := range cases {
		t.Run(string(code), func(t *testing.T) {
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(code.Status())
				_ = json.NewEncoder(w).Encode(api.ErrorBody{Error: api.Error{Code: code, Message: "m"}})
			}))
			defer ts.Close()
			_, err := client.New(ts.URL, client.StaticGrant("g"), client.WithHTTPClient(isolated(t))).Repos(context.Background())
			var ce *client.Error
			if !errors.Is(err, want) || !errors.As(err, &ce) || ce.Status != code.Status() || ce.Code != code {
				t.Fatalf("error = %v, want %v with status %d", err, want, code.Status())
			}
			for other, s := range cases {
				if other != code && errors.Is(err, s) {
					t.Errorf("error also matches the sentinel of %s", other)
				}
			}
		})
	}
}

func TestRedirectIsAnErrorAndLeaksNoGrant(t *testing.T) {
	t.Parallel()
	var leaked bool
	target := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { leaked = true }))
	defer target.Close()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusTemporaryRedirect)
	}))
	defer ts.Close()
	err := client.New(ts.URL, client.StaticGrant("g"), client.WithHTTPClient(isolated(t))).DeleteWorkspace(context.Background(), "ws1")
	if !errors.Is(err, client.ErrRedirect) || leaked {
		t.Fatalf("error = %v, redirect target called = %v; want ErrRedirect and no call", err, leaked)
	}
}

func TestBudgetBoundsACall(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { <-release }))
	defer ts.Close()
	defer close(release)
	start := time.Now()
	_, err := client.New(ts.URL, client.StaticGrant("g"), client.WithBudget(50*time.Millisecond), client.WithHTTPClient(isolated(t))).Repos(context.Background())
	if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) > time.Second {
		t.Fatalf("error = %v after %v, want a deadline error near the budget", err, time.Since(start))
	}
}

func TestCallCarriesGrantAndTraceContext(t *testing.T) {
	t.Parallel()
	var auth, parent string
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth, parent = r.Header.Get("Authorization"), r.Header.Get("Traceparent")
		_, _ = w.Write([]byte(`{"repos":[]}`))
	}))
	defer ts.Close()
	sc := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2}, TraceFlags: trace.FlagsSampled,
	})
	ctx := trace.ContextWithSpanContext(context.Background(), sc)
	if _, err := client.New(ts.URL, client.StaticGrant("tok"), client.WithHTTPClient(isolated(t))).Repos(ctx); err != nil {
		t.Fatal(err)
	}
	if auth != "Bearer tok" || parent != "00-01000000000000000000000000000000-0200000000000000-01" {
		t.Errorf("authorization = %q, traceparent = %q", auth, parent)
	}
}

func TestConflictKeepsALargeGeneration(t *testing.T) {
	t.Parallel()
	const gen = 9007199254740993
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusConflict)
		_, _ = w.Write([]byte(`{"error":{"code":"vcs_generation_conflict","message":"m","details":{"ref":{"name":"x","commit":"c","generation":9007199254740993}}}}`))
	}))
	defer ts.Close()
	_, err := client.New(ts.URL, client.StaticGrant("g"), client.WithHTTPClient(isolated(t))).SwapRef(context.Background(), "x", 1, "c")
	if ref, ok := client.CurrentRef(err); !ok || ref.Generation != gen {
		t.Fatalf("CurrentRef = %v, %v; want generation %d", ref, ok, gen)
	}
}

// isolated gives a test a transport of its own. The client default is the shared transport of the process, and the
// Close of any httptest server calls CloseIdleConnections on it, which breaks a request of a parallel test that reuses an
// idle connection at that moment.
func isolated(t *testing.T) *http.Client {
	tr := &http.Transport{}
	t.Cleanup(tr.CloseIdleConnections)
	return &http.Client{Transport: tr}
}

type closeSpy struct {
	io.Reader
	closed bool
}

func (c *closeSpy) Close() error { c.closed = true; return nil }

// PutBlob streams the reader of its caller, which owns it: the HTTP client closes a body that has a Close method, and
// a caller that keeps a lock on a file until it has used the reader would lose the lock to the close.
func TestPutBlobLeavesTheReaderOpen(t *testing.T) {
	t.Parallel()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer ts.Close()
	body := &closeSpy{Reader: strings.NewReader("blob")}
	if err := client.New(ts.URL, client.StaticGrant("g"), client.WithHTTPClient(isolated(t))).PutBlob(t.Context(), strings.Repeat("a", 40), 4, body); err != nil || body.closed {
		t.Errorf("PutBlob = %v, reader closed %v, want the reader open", err, body.closed)
	}
}

func TestBlobStreamRefusesAStreamThatDoesNotMatchItsRequest(t *testing.T) {
	t.Parallel()
	a, b := [20]byte{1}, [20]byte{2}
	names := []string{hex.EncodeToString(a[:]), hex.EncodeToString(b[:])}
	for name, send := range map[string]func(io.Writer){
		"an end before the last name": func(w io.Writer) { _ = api.WriteBlobFrame(w, a, []byte("x")); _ = api.WriteEndFrame(w) },
		"a name out of order":         func(w io.Writer) { _ = api.WriteBlobFrame(w, b, []byte("x")) },
		"a blob after the last name": func(w io.Writer) {
			_ = api.WriteBlobFrame(w, a, nil)
			_ = api.WriteBlobFrame(w, b, nil)
			_ = api.WriteBlobFrame(w, a, nil)
		},
		"no end frame": func(w io.Writer) { _ = api.WriteBlobFrame(w, a, nil); _ = api.WriteBlobFrame(w, b, nil) },
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", api.BlobStreamType)
			send(w)
		}))
		defer srv.Close()
		if err := client.New(srv.URL, client.StaticGrant("g"), client.WithHTTPClient(isolated(t))).BlobStream(t.Context(), names, func(string, []byte) error { return nil }); err == nil {
			t.Errorf("%s: the stream was accepted", name)
		}
	}
}

func TestImportPackBodyIsTheJSONOfTheRequest(t *testing.T) {
	t.Parallel()
	index, pack := []byte("idx\x00\xff"), []byte(strings.Repeat("pack\x01", 1000))
	want, err := json.Marshal(api.ImportPackRequest{Index: base64.StdEncoding.EncodeToString(index), Pack: base64.StdEncoding.EncodeToString(pack)})
	if err != nil {
		t.Fatal(err)
	}
	var got []byte
	var length int64
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got, _ = io.ReadAll(r.Body)
		length = r.ContentLength
	}))
	defer ts.Close()
	if err := client.New(ts.URL, client.StaticGrant("g"), client.WithHTTPClient(isolated(t))).ImportPack(context.Background(), "p", index, pack); err != nil {
		t.Fatal(err)
	}
	if string(got) != string(want) || length != int64(len(want)) {
		t.Fatalf("body %d bytes, length %d; want the %d bytes of the JSON request", len(got), length, len(want))
	}
}

type slowBody struct{ got, again []byte }

func (b *slowBody) RoundTrip(r *http.Request) (*http.Response, error) {
	b.got, _ = io.ReadAll(iotest.OneByteReader(r.Body))
	if r.GetBody == nil {
		return nil, errors.New("request has no GetBody")
	}
	again, _ := r.GetBody()
	b.again, _ = io.ReadAll(again)
	return &http.Response{StatusCode: http.StatusNoContent, Body: http.NoBody, Request: r}, nil
}

func TestImportPackBodyReadsInAnySizeAndReplays(t *testing.T) {
	t.Parallel()
	tr := &slowBody{}
	err := client.New("http://x.test", client.StaticGrant("g"), client.WithHTTPClient(&http.Client{Transport: tr})).ImportPack(context.Background(), "p", []byte("ab"), []byte("pack"))
	want := `{"index":"YWI=","pack":"cGFjaw=="}`
	if err != nil || string(tr.got) != want || string(tr.again) != want {
		t.Fatalf("err %v, body %q, replay %q; want %q twice", err, tr.got, tr.again, want)
	}
}
