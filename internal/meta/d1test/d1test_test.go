package d1test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
)

type tracked struct {
	io.Reader
	closed chan struct{}
}

func (b *tracked) Close() error { close(b.closed); return nil }

// TestARequestEndsAsOnAConnection covers what the client of the fake must see without a socket: the end of the context, also
// in the body of the answer, and a stop that waits for the handlers and lets no request in after it.
func TestARequestEndsAsOnAConnection(t *testing.T) {
	t.Parallel()
	in, out := make(chan struct{}), make(chan struct{})
	url, stop := serve(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/wait" {
			close(in)
			<-out
		}
		_, _ = io.WriteString(w, "answer")
	}))
	send := func(ctx context.Context, path string) (*http.Response, *tracked, error) {
		body := &tracked{strings.NewReader("x"), make(chan struct{})}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, url+path, body)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := http.DefaultClient.Do(req)
		return resp, body, err
	}
	ctx, cancel := context.WithCancel(t.Context())
	resp, body, err := send(ctx, "/now")
	if err != nil {
		t.Fatal(err)
	}
	<-body.closed
	if resp, err := http.Get(url); err != nil || resp.StatusCode != http.StatusOK {
		t.Errorf("a request without a body = %v, %v", resp, err)
	}
	cancel()
	if _, err := io.ReadAll(resp.Body); !errors.Is(err, context.Canceled) {
		t.Errorf("a body after the end of its context = %v", err)
	}
	_ = resp.Body.Close()

	ctx, cancel = context.WithCancel(t.Context())
	go func() { <-in; cancel() }()
	if _, body, err = send(ctx, "/wait"); !errors.Is(err, context.Canceled) {
		t.Errorf("a request after the end of its context = %v", err)
	}
	close(out)
	stop()
	select {
	case <-body.closed:
	default:
		t.Error("the stop did not wait for the handler")
	}
	if _, body, err = send(t.Context(), "/now"); err == nil {
		t.Error("a request after the stop got an answer")
	}
	<-body.closed
	if _, err := http.Get(url); err == nil {
		t.Error("a request without a body after the stop got an answer")
	}
}
