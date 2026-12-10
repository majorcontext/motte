package store_test

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"

	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/store"
)

type step struct {
	wait time.Duration
	data string
}

type reply struct {
	headers time.Duration
	status  int
	length  int
	steps   []step
	stall   bool
}

func (r reply) serve(c net.Conn) {
	defer c.Close()
	if _, err := http.ReadRequest(bufio.NewReader(c)); err != nil {
		return
	}
	if r.headers < 0 {
		_, _ = io.Copy(io.Discard, c)
		return
	}
	time.Sleep(r.headers) //lint:allow wallclock this runs in the synctest bubble of the test that uses it
	if r.status == 0 {
		r.status = 200
	}
	if _, err := fmt.Fprintf(c, "HTTP/1.1 %d X\r\nContent-Length: %d\r\n\r\n", r.status, r.length); err != nil {
		return
	}
	for _, s := range r.steps {
		time.Sleep(s.wait) //lint:allow wallclock this runs in the synctest bubble of the test that uses it
		if _, err := io.WriteString(c, s.data); err != nil {
			return
		}
	}
	if r.stall {
		_, _ = io.Copy(io.Discard, c)
	}
}

func (r reply) store(grant client.GrantFunc) (*store.HTTPStore, func()) {
	tr := &http.Transport{DialContext: func(context.Context, string, string) (net.Conn, error) {
		cc, sc := net.Pipe()
		go r.serve(sc)
		return cc, nil
	}}
	return &store.HTTPStore{BaseURL: "http://store", Grant: grant, Client: &http.Client{Transport: tr}}, tr.CloseIdleConnections
}

func copyBlob(ctx context.Context, r reply, w io.Writer) error {
	s, done := r.store(client.StaticGrant("g"))
	defer done()
	_, rc, err := s.OpenBlob(ctx, gitpack.SHA{})
	if err != nil {
		return err
	}
	defer rc.Close()
	_, err = io.Copy(w, rc)
	return err
}

type pausingWriter struct{ buf bytes.Buffer }

func (w *pausingWriter) Write(p []byte) (int, error) {
	time.Sleep(time.Minute) //lint:allow wallclock this runs in the synctest bubble of the test that uses it
	return w.buf.Write(p)
}

func TestABodyThatSendsNothingFailsAtTheStreamIdleTimeAndKeepsItsBytes(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		start, w := time.Now(), &bytes.Buffer{}
		s, done := reply{length: 10, steps: []step{{0, "hello"}}, stall: true}.store(client.StaticGrant("g"))
		defer done()
		err := store.CopyBlob(t.Context(), s, gitpack.Hash(gitpack.Blob, []byte("hello")), 10, w)
		if !errors.Is(err, store.ErrBlobStalled) || w.String() != "hello" || time.Since(start) != 30*time.Second {
			t.Fatalf("a stalled CopyBlob gave %v, %q after %v; want ErrBlobStalled, the first bytes and 30s", err, w.String(), time.Since(start))
		}
	})
}

func TestStalledHeadersFailWithTheNativeTimeoutAtTheStreamIdleTime(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		err := copyBlob(t.Context(), reply{headers: -1}, io.Discard)
		var ne net.Error
		if !errors.As(err, &ne) || !ne.Timeout() || errors.Is(err, store.ErrBlobStalled) || time.Since(start) != 30*time.Second {
			t.Fatalf("stalled headers gave %v after %v; want the native header timeout at 30s", err, time.Since(start))
		}
	})
}

func TestABlobThatMovesOrWaitsOnItsConsumerIsNeverCut(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		r := reply{headers: 29 * time.Second, length: 3, steps: []step{{29 * time.Second, "a"}, {29 * time.Second, "b"}, {29 * time.Second, "c"}}}
		w := &pausingWriter{}
		if err := copyBlob(t.Context(), r, w); err != nil || w.buf.String() != "abc" {
			t.Fatalf("a moving blob with a slow consumer gave %v, %q", err, w.buf.String())
		}
	})
}

func TestACallerThatCancelsOrExpiresGetsItsOwnError(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		r := reply{length: 10, steps: []step{{0, "x"}}, stall: true}
		ctx, cancel := context.WithCancel(t.Context())
		time.AfterFunc(10*time.Second, cancel)
		if err := copyBlob(ctx, r, io.Discard); !errors.Is(err, context.Canceled) || errors.Is(err, store.ErrBlobStalled) {
			t.Fatalf("a caller cancellation gave %v", err)
		}
		for _, d := range []time.Duration{10 * time.Second, 30 * time.Second} {
			dctx, dcancel := context.WithTimeout(t.Context(), d)
			err := copyBlob(dctx, r, io.Discard)
			dcancel()
			if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, store.ErrBlobStalled) {
				t.Fatalf("a caller deadline of %v gave %v", d, err)
			}
		}
	})
}

func TestARefusalKeepsItsErrorUnlessItsBodyStalls(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		body := `{"error":{"code":"vcs_repo_forbidden","message":"no"}}`
		r := reply{status: 403, length: len(body), steps: []step{{20 * time.Second, body[:10]}, {20 * time.Second, body[10:]}}}
		if err := copyBlob(t.Context(), r, io.Discard); !errors.Is(err, store.ErrGrantRefused) {
			t.Fatalf("a refusal with a slow error body gave %v; want ErrGrantRefused", err)
		}
		r = reply{status: 403, length: len(body), steps: r.steps[:1], stall: true}
		if err := copyBlob(t.Context(), r, io.Discard); !errors.Is(err, store.ErrBlobStalled) {
			t.Fatalf("a refusal whose error body stalls gave %v; want ErrBlobStalled", err)
		}
	})
}

func TestAGrantTimeoutIsNotAStall(t *testing.T) {
	t.Parallel()
	s := &store.HTTPStore{BaseURL: "http://store", Grant: func(context.Context) (string, error) { return "", context.DeadlineExceeded }, Client: &http.Client{Transport: &http.Transport{}}}
	if _, _, err := s.OpenBlob(t.Context(), gitpack.SHA{}); !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, store.ErrBlobStalled) {
		t.Fatalf("a grant that timed out gave %v", err)
	}
}

func TestTheDownloadTransportNeverNegotiatesHTTP2(t *testing.T) {
	t.Parallel()
	protos := make(chan string, 1)
	ts := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		protos <- r.Proto
		_, _ = io.WriteString(w, "x")
	}))
	ts.EnableHTTP2 = true
	ts.StartTLS()
	defer ts.Close()
	tr := ts.Client().Transport.(*http.Transport)
	tr.ForceAttemptHTTP2 = true
	tr.Protocols = new(http.Protocols)
	tr.Protocols.SetHTTP1(true)
	tr.Protocols.SetHTTP2(true)
	s := &store.HTTPStore{BaseURL: ts.URL, Grant: client.StaticGrant("g"), Client: &http.Client{Transport: tr}}
	_, rc, err := s.OpenBlob(t.Context(), gitpack.SHA{})
	if err != nil {
		t.Fatal(err)
	}
	rc.Close()
	if p := <-protos; p != "HTTP/1.1" {
		t.Fatalf("the download used %s, want HTTP/1.1", p)
	}
}
