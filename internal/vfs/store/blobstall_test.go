package store_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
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

type script struct {
	headers time.Duration
	steps   []step
	stall   bool
	length  int64
}

type scriptBody struct {
	ctx   context.Context
	steps []step
	stall bool
}

func (b *scriptBody) Read(p []byte) (int, error) {
	if len(b.steps) == 0 {
		if !b.stall {
			return 0, io.EOF
		}
		<-b.ctx.Done()
		return 0, b.ctx.Err()
	}
	s := b.steps[0]
	select {
	case <-time.After(s.wait): //lint:allow wallclock this runs in the synctest bubble of the test that uses it
	case <-b.ctx.Done():
		return 0, b.ctx.Err()
	}
	b.steps = b.steps[1:]
	return copy(p, s.data), nil
}

func (b *scriptBody) Close() error { return nil }

func (sc script) RoundTrip(r *http.Request) (*http.Response, error) {
	select {
	case <-time.After(sc.headers): //lint:allow wallclock this runs in the synctest bubble of the test that uses it
	case <-r.Context().Done():
		return nil, r.Context().Err()
	}
	return &http.Response{StatusCode: 200, Header: http.Header{}, ContentLength: sc.length, Request: r, Body: &scriptBody{r.Context(), sc.steps, sc.stall}}, nil
}

func httpStore(sc script) *store.HTTPStore {
	return &store.HTTPStore{BaseURL: "http://store", Grant: client.StaticGrant("g"), Client: &http.Client{Transport: sc}}
}

func copyBlob(ctx context.Context, sc script, w io.Writer) error {
	_, rc, err := httpStore(sc).OpenBlob(ctx, gitpack.SHA{})
	if err != nil {
		return err
	}
	defer rc.Close()
	_, err = io.Copy(w, rc)
	return err
}

type pausingWriter struct{ bytes.Buffer }

func (w *pausingWriter) Write(p []byte) (int, error) {
	time.Sleep(time.Minute) //lint:allow wallclock this runs in the synctest bubble of the test that uses it
	return w.Buffer.Write(p)
}

func TestABlobBodyThatSendsNothingFailsAfterTheStreamIdleTime(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		start, w := time.Now(), &bytes.Buffer{}
		sha := gitpack.Hash(gitpack.Blob, []byte("hello"))
		err := store.CopyBlob(t.Context(), httpStore(script{steps: []step{{0, "hello"}}, stall: true, length: 5}), sha, 5, w)
		if !errors.Is(err, store.ErrBlobStalled) || w.String() != "hello" || time.Since(start) != 30*time.Second {
			t.Fatalf("a stalled CopyBlob gave %v, %q after %v; want ErrBlobStalled, the first bytes and 30s", err, w.String(), time.Since(start))
		}
		start = time.Now()
		err = copyBlob(t.Context(), script{headers: time.Hour, stall: true}, w)
		if !errors.Is(err, store.ErrBlobStalled) || time.Since(start) != 30*time.Second {
			t.Fatalf("stalled headers gave %v after %v; want ErrBlobStalled at 30s", err, time.Since(start))
		}
	})
}

func TestABlobThatMovesOrWaitsOnItsConsumerIsNeverCut(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		steps := []step{{29 * time.Second, "a"}, {29 * time.Second, "b"}, {29 * time.Second, "c"}}
		w := &pausingWriter{}
		if err := copyBlob(t.Context(), script{headers: 29 * time.Second, steps: steps}, w); err != nil || w.String() != "abc" {
			t.Fatalf("a moving blob with a slow consumer gave %v, %q", err, w.String())
		}
	})
}

func TestACallerThatCancelsGetsItsOwnError(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		time.AfterFunc(10*time.Second, cancel)
		err := copyBlob(ctx, script{stall: true}, io.Discard)
		if !errors.Is(err, context.Canceled) || errors.Is(err, store.ErrBlobStalled) {
			t.Fatalf("a caller cancellation gave %v", err)
		}
	})
}
