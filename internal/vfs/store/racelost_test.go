package store

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/tel"
)

func TestACanceledReadThatALostRaceStartedIsNotLoggedAsAnError(t *testing.T) {
	t.Parallel()
	for _, lost := range []bool{true, false} {
		arrived := make(chan struct{})
		var once sync.Once
		release := make(chan struct{})
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			once.Do(func() { close(arrived) })
			<-release
		}))
		t.Cleanup(srv.Close)
		t.Cleanup(func() { close(release) })
		var logs bytes.Buffer
		st := &HTTPStore{BaseURL: srv.URL, Grant: client.StaticGrant("g"), Tel: tel.Telemetry{Logger: slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))}}
		ctx, cancel := context.WithCancelCause(t.Context())
		done := make(chan error, 1)
		go func() {
			done <- st.StreamBlobs(ctx, []gitpack.SHA{gitpack.Hash(gitpack.Blob, []byte("x"))}, func(gitpack.SHA, []byte) error { return nil })
		}()
		<-arrived
		if lost {
			cancel(errRaceLost)
		} else {
			cancel(nil)
		}
		if err := <-done; err == nil {
			t.Fatal("a canceled stream succeeded")
		}
		isErr := strings.Contains(logs.String(), `"level":"ERROR"`)
		if debug := strings.Contains(logs.String(), `"level":"DEBUG","msg":"vcs.client.race_lost"`); debug != lost {
			t.Errorf("race lost %v: race_lost event logged %v\n%s", lost, debug, logs.String())
		}
		if isErr == lost {
			t.Errorf("race lost %v: error logged %v\n%s", lost, isErr, logs.String())
		}
	}
}

type blockingStream struct {
	Store
	started chan struct{}
	cause   chan error
}

func (b *blockingStream) StreamBlobs(ctx context.Context, _ []gitpack.SHA, _ func(gitpack.SHA, []byte) error) error {
	close(b.started)
	<-ctx.Done()
	b.cause <- context.Cause(ctx)
	return ctx.Err()
}

func TestTheSingleReadOfAwaitBlobHasTheRaceLostCauseOnlyWhenTheBatchWins(t *testing.T) {
	t.Parallel()
	callerCause := errors.New("the caller gave up")
	for _, tc := range []struct {
		name string
		act  func(c *Cache, cancel context.CancelCauseFunc, ch chan struct{})
		want error
	}{
		{"batch wins", func(_ *Cache, _ context.CancelCauseFunc, ch chan struct{}) { close(ch) }, errRaceLost},
		{"caller cancels", func(_ *Cache, cancel context.CancelCauseFunc, _ chan struct{}) { cancel(callerCause) }, callerCause},
		{"cache closes", func(c *Cache, _ context.CancelCauseFunc, ch chan struct{}) {
			go c.Close()
			<-c.stop
			close(ch)
		}, context.Canceled},
	} {
		st := &blockingStream{started: make(chan struct{}), cause: make(chan error, 1)}
		c := NewCache(st, t.TempDir())
		if err := c.UseSegments(); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancelCause(t.Context())
		ch := make(chan struct{})
		c.initBackground()
		c.bgWG.Add(1)
		c.singles.Add(1)
		done := make(chan struct{})
		go func() {
			defer close(done)
			c.awaitBlob(ctx, ch, gitpack.Hash(gitpack.Blob, []byte("x")), true)
		}()
		<-st.started
		tc.act(c, cancel, ch)
		<-done
		if got := <-st.cause; !errors.Is(got, tc.want) || (tc.want != errRaceLost && errors.Is(got, errRaceLost)) {
			t.Errorf("%s: the single read was canceled with %v, want %v", tc.name, got, tc.want)
		}
		cancel(nil)
		c.Close()
	}
}
