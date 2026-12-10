package spanexport

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
)

type fakeSender struct {
	mu     sync.Mutex
	bodies [][]byte
	gate   chan struct{}
	in     chan struct{}
	once   sync.Once
	err    error
}

func (f *fakeSender) Send(ctx context.Context, body []byte) error {
	if f.in != nil {
		f.once.Do(func() {
			f.in <- struct{}{}
			select {
			case <-f.gate:
			case <-ctx.Done():
			}
		})
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.bodies = append(f.bodies, body)
	return f.err
}

func TestRequestsReachTheEndpointInOneBatchWithTheConfiguredHeaders(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	var got [][]byte
	var auth, ctype string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		got, auth, ctype = append(got, b), r.Header.Get("Authorization"), r.Header.Get("Content-Type")
		mu.Unlock()
	}))
	defer srv.Close()
	env := map[string]string{"MOTTE_SPAN_RELAY_ENDPOINT": srv.URL + "/v1/traces", "MOTTE_SPAN_RELAY_HEADERS": "Authorization=Bearer%20k, bad"}
	e := &Exporter{Sender: FromEnv(func(k string) string { return env[k] })}
	e.Enqueue([]byte("one"), 1)
	e.Enqueue([]byte("two"), 2)
	e.Enqueue([]byte("three"), 1)
	e.Flush(t.Context())
	mu.Lock()
	defer mu.Unlock()
	if len(got) != 1 || string(got[0]) != "onetwothree" || auth != "Bearer k" || ctype != "application/x-protobuf" {
		t.Fatalf("posts %q, authorization %q, content type %q; want one post of the three bodies", got, auth, ctype)
	}
	if x, d, f := e.Counts(); x != 4 || d != 0 || f != 0 {
		t.Fatalf("exported %d, dropped %d, failed %d; want 4, 0, 0", x, d, f)
	}
}

func TestWithoutAnEndpointThereIsNoRelayAndAFailedSendIsCounted(t *testing.T) {
	t.Parallel()
	if FromEnv(func(string) string { return "" }) != nil {
		t.Fatal("a relay without MOTTE_SPAN_RELAY_ENDPOINT")
	}
	e := &Exporter{Sender: &fakeSender{err: errors.New("down")}}
	e.Enqueue([]byte("x"), 3)
	e.Flush(t.Context())
	if x, d, f := e.Counts(); x != 0 || d != 0 || f != 3 {
		t.Fatalf("exported %d, dropped %d, failed %d; want 0, 0, 3", x, d, f)
	}
}

func TestAFullQueueDropsTheOldestSpansAndNeverBlocksTheCaller(t *testing.T) {
	t.Parallel()
	f := &fakeSender{gate: make(chan struct{}), in: make(chan struct{})}
	e := &Exporter{Sender: f, MaxBytes: 10, FlushBytes: 1}
	ctx, stop := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { e.Run(ctx); close(done) }()
	e.Enqueue([]byte("first"), 1)
	<-f.in
	for range 5 {
		e.Enqueue([]byte("12345"), 1)
	}
	if _, d, _ := e.Counts(); d != 3 {
		t.Fatalf("dropped %d spans while the send was stuck, want 3 (two requests of 5 bytes stay)", d)
	}
	stop()
	close(f.gate)
	<-done
	e.Close(context.Background())
	if x, d, _ := e.Counts(); x != 3 || d != 3 {
		t.Fatalf("exported %d, dropped %d; want the first request and the two newest, 3 dropped", x, d)
	}
}

func TestCloseSendsWhatIsQueuedAndACancelledRunLosesNoBatchInFlight(t *testing.T) {
	t.Parallel()
	f := &fakeSender{gate: make(chan struct{}), in: make(chan struct{})}
	e := &Exporter{Sender: f, FlushBytes: 1}
	ctx, stop := context.WithCancel(t.Context())
	go e.Run(ctx)
	e.Enqueue([]byte("a"), 1)
	<-f.in
	stop()
	close(f.gate)
	e.Enqueue([]byte("b"), 2)
	e.Close(context.Background())
	if x, d, fl := e.Counts(); x != 3 || d != 0 || fl != 0 {
		t.Fatalf("exported %d, dropped %d, failed %d; want 3, 0, 0", x, d, fl)
	}
}

func TestARequestOverTheBoundIsDroppedAloneAndAnErrorStatusCountsAsFailed(t *testing.T) {
	t.Parallel()
	e := &Exporter{Sender: &fakeSender{}, MaxBytes: 4}
	e.Enqueue([]byte("ab"), 1)
	e.Enqueue([]byte("too big"), 5)
	e.Flush(t.Context())
	if x, d, _ := e.Counts(); x != 1 || d != 5 {
		t.Fatalf("exported %d, dropped %d; want the small request exported and only the big one dropped", x, d)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusUnauthorized) }))
	defer srv.Close()
	env := map[string]string{"MOTTE_SPAN_RELAY_ENDPOINT": srv.URL, "MOTTE_SPAN_RELAY_HEADERS": "X-A=100%, X-B=%zz"}
	r := &Exporter{Sender: FromEnv(func(k string) string { return env[k] })}
	r.Enqueue([]byte("x"), 2)
	r.Close(t.Context())
	if x, _, f := r.Counts(); x != 0 || f != 2 {
		t.Fatalf("exported %d, failed %d; want 0 and 2 for a 401", x, f)
	}
}

func TestCloseCancelsASendThatIsStuckAtItsDeadlineAndCountsItFailed(t *testing.T) {
	t.Parallel()
	f := &fakeSender{gate: make(chan struct{}), in: make(chan struct{})}
	e := &Exporter{Sender: f, FlushBytes: 1}
	go e.Run(t.Context())
	e.Enqueue([]byte("a"), 4)
	<-f.in
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	e.Close(ctx)
	if x, _, fl := e.Counts(); x != 0 || fl != 4 {
		t.Fatalf("exported %d, failed %d; want 0 and 4 for a send that the deadline cancelled", x, fl)
	}
}
