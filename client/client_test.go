package client_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"

	"go.opentelemetry.io/otel/trace"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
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
			_, err := client.New(ts.URL, client.StaticGrant("g"), client.WithHTTPClient(isolated(t)), client.WithBudget(0)).Repos(context.Background())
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
	err := client.New(ts.URL, client.StaticGrant("g"), client.WithHTTPClient(isolated(t)), client.WithBudget(0)).DeleteWorkspace(context.Background(), "ws1")
	if !errors.Is(err, client.ErrRedirect) || leaked {
		t.Fatalf("error = %v, redirect target called = %v; want ErrRedirect and no call", err, leaked)
	}
}

func TestBudgetBoundsACall(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		_, err := client.New("http://motte.invalid", client.StaticGrant("g"), client.WithBudget(50*time.Millisecond), client.WithHTTPClient(&http.Client{Transport: stuckTrip{}})).Repos(t.Context())
		if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != 50*time.Millisecond {
			t.Fatalf("error = %v after %v, want a deadline error at the budget", err, time.Since(start))
		}
	})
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
	if _, err := client.New(ts.URL, client.StaticGrant("tok"), client.WithHTTPClient(isolated(t)), client.WithBudget(0)).Repos(ctx); err != nil {
		t.Fatal(err)
	}
	if auth != "Bearer tok" || parent != "00-01000000000000000000000000000000-0200000000000000-01" {
		t.Errorf("authorization = %q, traceparent = %q", auth, parent)
	}
}

func TestConflictKeepsALargeGeneration(t *testing.T) {
	t.Parallel()
	const gen int64 = 9007199254740993
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusConflict)
		_, _ = w.Write([]byte(`{"error":{"code":"vcs_generation_conflict","message":"m","details":{"ref":{"name":"x","commit":"c","generation":9007199254740993}}}}`))
	}))
	defer ts.Close()
	_, err := client.New(ts.URL, client.StaticGrant("g"), client.WithHTTPClient(isolated(t)), client.WithBudget(0)).SwapRef(context.Background(), "x", 1, "c")
	if ref, ok := client.CurrentRef(err); !ok || ref.Generation != gen {
		t.Fatalf("CurrentRef = %v, %v; want generation %d", ref, ok, gen)
	}
}

// isolated gives a test a transport of its own. The client default is the shared transport of the process, and the
// Close of any httptest server calls CloseIdleConnections on it, which breaks a request of a parallel test that reuses an
// idle connection at that moment.
type stuckTrip struct{}

func (stuckTrip) RoundTrip(r *http.Request) (*http.Response, error) {
	<-r.Context().Done()
	return nil, r.Context().Err()
}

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
	if err := client.New(ts.URL, client.StaticGrant("g"), client.WithHTTPClient(isolated(t)), client.WithBudget(0)).PutBlob(t.Context(), strings.Repeat("a", 40), 4, body); err != nil || body.closed {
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
		if err := client.New(srv.URL, client.StaticGrant("g"), client.WithHTTPClient(isolated(t)), client.WithBudget(0)).BlobStream(t.Context(), names, func(string, []byte) error { return nil }); err == nil {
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
	if err := client.New(ts.URL, client.StaticGrant("g"), client.WithHTTPClient(isolated(t)), client.WithBudget(0)).ImportPack(context.Background(), "p", index, pack); err != nil {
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

// A node reads a history pack in the framing of the route and refuses frames out of order or over their bounds, and an
// older or busy service answers an error that tells the node to read objects one at a time.
func TestHistoryPackReadsTheFramesAndRefusesAnAnswerOutOfShape(t *testing.T) {
	t.Parallel()
	window := func(w io.Writer) {
		_ = api.WriteHistoryFrame(w, api.FrameHistoryWindow, []byte(`{"v":1,"commits":["c"],"complete":true}`))
	}
	pack := func(w io.Writer) { _ = api.WriteHistoryFrame(w, api.FrameHistoryPack, []byte("PACK")) }
	large := func(w io.Writer) {
		_ = api.WriteHistoryFrame(w, api.FrameHistoryLarge, []byte(`{"large":[{"sha":"b","size":3}]}`))
	}
	end := func(w io.Writer) { _ = api.WriteEndFrame(w) }
	serve := func(status int, frames ...func(io.Writer)) (client.HistoryPack, int, error) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/v1/vcs/history-pack/c" || r.URL.RawQuery != "n=2&since=s" {
				t.Errorf("request %s", r.URL)
			}
			w.Header().Set("Content-Type", api.HistoryPackType)
			w.WriteHeader(status)
			for _, f := range frames {
				f(w)
			}
		}))
		defer srv.Close()
		packs := 0
		got, err := client.New(srv.URL, client.StaticGrant("g"), client.WithHTTPClient(isolated(t)), client.WithBudget(0)).HistoryPack(t.Context(), "c", 2, "s", func(w api.HistoryWindow, data []byte) error {
			if w.Commits[0] != "c" || len(data) == 4 && string(data) != "PACK" {
				t.Errorf("pack %.8q with window %+v", data, w)
			}
			packs++
			return nil
		})
		return got, packs, err
	}
	got, packs, err := serve(200, window, pack, pack, large, end)
	if err != nil || !got.Window.Complete || packs != 2 || got.Large[0].Size != 3 {
		t.Fatalf("answer %+v with %d packs, %v; want the window, 2 packs and the large blob", got, packs, err)
	}
	huge := func(w io.Writer) {
		_ = api.WriteHistoryFrame(w, api.FrameHistoryLarge, []byte(`{"large":[`+strings.Repeat(" ", api.MaxHistoryLargeFrame)+`]}`))
	}
	full := func(w io.Writer) {
		head := []byte{api.FrameHistoryPack, 0, 0, 0, 0}
		binary.BigEndian.PutUint32(head[1:], api.MaxHistoryPackFrame)
		for range api.MaxHistoryPacks/api.MaxHistoryPackFrame + 1 {
			_, _ = w.Write(head)
			_, _ = io.CopyN(w, zeros{}, api.MaxHistoryPackFrame)
		}
	}
	for name, frames := range map[string][]func(io.Writer){
		"a pack before the window":       {pack, window, end},
		"a pack after the large":         {window, large, pack, end},
		"no end frame":                   {window, pack},
		"a large frame over 8 MiB":       {window, huge, end},
		"packs over the bound of answer": {window, full, end},
	} {
		if _, _, err := serve(200, frames...); err == nil {
			t.Errorf("%s: the answer was accepted", name)
		}
	}
	busy := func(w io.Writer) { _ = json.NewEncoder(w).Encode(api.ErrorBody{Error: api.Error{Code: api.CodeBusy}}) }
	older := func(w io.Writer) { _, _ = io.WriteString(w, "404 page not found\n") }
	for status, want := range map[int]error{503: client.ErrBusy, 405: nil, 404: nil} {
		_, _, err := serve(status, map[int]func(io.Writer){503: busy, 405: older, 404: older}[status])
		var ce *client.Error
		if !errors.As(err, &ce) || ce.Status != status || want != nil && !errors.Is(err, want) {
			t.Errorf("status %d: error %v, want a client error with that status", status, err)
		}
	}
}

type zeros struct{}

func (zeros) Read(b []byte) (int, error) { clear(b); return len(b), nil }

type stalledTransport struct{ frames []byte }

func (s stalledTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if s.frames == nil {
		<-r.Context().Done()
		return nil, r.Context().Err()
	}
	body, w := io.Pipe()
	go func() {
		_, _ = w.Write(s.frames)
		<-r.Context().Done()
		_ = w.CloseWithError(r.Context().Err())
	}()
	return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {api.HistoryPackType}}, Body: body}, nil
}

// A service that stops before its headers or between two frames ends the call within the budget of the client, so a
// node falls back instead of waiting.
func TestHistoryPackEndsWithinItsBudgetWhenTheServiceStalls(t *testing.T) {
	t.Parallel()
	var window bytes.Buffer
	_ = api.WriteHistoryFrame(&window, api.FrameHistoryWindow, []byte(`{"v":1}`))
	for name, tr := range map[string]stalledTransport{"before the headers": {}, "after the window": {window.Bytes()}} {
		for _, budget := range []time.Duration{time.Second, 0} {
			synctest.Test(t, func(t *testing.T) {
				opts := []client.Option{client.WithHTTPClient(&http.Client{Transport: tr})}
				want := client.HistoryBudget
				if budget > 0 {
					opts, want = append(opts, client.WithBudget(budget)), budget
				}
				start := time.Now()
				_, err := client.New("http://motte", client.StaticGrant("g"), opts...).HistoryPack(context.Background(), "c", 0, "", func(api.HistoryWindow, []byte) error { return nil })
				if err == nil || time.Since(start) != want {
					t.Errorf("%s: %v after %v, want an error after %v", name, err, time.Since(start), want)
				}
			})
		}
	}
}

func TestErrorObserverSeesEachStoreErrorOnceAndNoLocalError(t *testing.T) {
	t.Parallel()
	frames := func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", api.HistoryPackType)
		_ = api.WriteHistoryFrame(w, api.FrameHistoryWindow, []byte(`{"v":1,"commits":["c"],"complete":true}`))
		_ = api.WriteHistoryFrame(w, api.FrameHistoryPack, []byte("PACK"))
		raw, _ := json.Marshal(api.ErrorBody{Error: api.Error{Code: api.CodeRepoDeleted, Message: "gone"}})
		_ = api.WriteHistoryFrame(w, api.FrameError, raw)
	}
	srv := httptest.NewServer(http.HandlerFunc(frames))
	defer srv.Close()
	var seen []api.Code
	cl := client.New(srv.URL, client.StaticGrant("g"), client.WithHTTPClient(isolated(t)), client.WithBudget(0), client.WithErrorObserver(func(e *client.Error) { seen = append(seen, e.Code) }))
	_, err := cl.HistoryPack(t.Context(), "c", 0, "", func(api.HistoryWindow, []byte) error { return nil })
	var ce *client.Error
	if !errors.As(err, &ce) || ce.Code != api.CodeRepoDeleted || len(seen) != 1 || seen[0] != api.CodeRepoDeleted {
		t.Fatalf("error %v, observed %v; want %s once", err, seen, api.CodeRepoDeleted)
	}
	seen = nil
	local := &client.Error{Code: api.CodeClaimLost}
	_, err = cl.HistoryPack(t.Context(), "c", 0, "", func(api.HistoryWindow, []byte) error { return local })
	if !errors.Is(err, local) || len(seen) != 0 {
		t.Fatalf("error %v, observed %v; want the error of the callback and no observation", err, seen)
	}
}
