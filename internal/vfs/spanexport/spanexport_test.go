package spanexport

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type fakeSender struct {
	mu       sync.Mutex
	bodies   [][]byte
	gate     chan struct{}
	in       chan struct{}
	once     sync.Once
	err      error
	rejected int64
	deaf     bool
}

func (f *fakeSender) Send(ctx context.Context, body []byte) (int64, error) {
	if f.in != nil {
		f.once.Do(func() {
			f.in <- struct{}{}
			if f.deaf {
				<-f.gate
				return
			}
			select {
			case <-f.gate:
			case <-ctx.Done():
			}
		})
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.bodies = append(f.bodies, body)
	return f.rejected, f.err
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
	e := &Exporter{Sender: f, MaxBytes: 140, FlushBytes: 1}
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
	e := &Exporter{Sender: &fakeSender{}, MaxBytes: 140}
	e.Enqueue([]byte("ab"), 1)
	e.Enqueue(make([]byte, 200), 5)
	e.Enqueue(nil, 7)
	e.Flush(t.Context())
	if x, d, _ := e.Counts(); x != 1 || d != 12 {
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
	e.Close(context.Background())
	if x, _, fl := e.Counts(); x != 0 || fl != 4 {
		t.Fatalf("exported %d, failed %d; want 0 and 4 for a send that the deadline cancelled", x, fl)
	}
}

func TestTinyRequestsAreChargedTheirOverheadSoTheQueueStaysBounded(t *testing.T) {
	t.Parallel()
	f := &fakeSender{gate: make(chan struct{}), in: make(chan struct{})}
	e := &Exporter{Sender: f, MaxBytes: 200, FlushBytes: 1}
	go e.Run(t.Context())
	e.Enqueue([]byte("x"), 1)
	<-f.in
	for range 10 {
		e.Enqueue([]byte("x"), 1)
	}
	if _, d, _ := e.Counts(); d != 7 {
		t.Fatalf("dropped %d one-byte requests while a send was stuck, want 7 (three stay)", d)
	}
	close(f.gate)
	e.Close(context.Background())
}

func TestARedirectIsNotFollowedAndAPartialSuccessCountsTheRejectedSpans(t *testing.T) {
	t.Parallel()
	var hit atomic.Bool
	other := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { hit.Store(true) }))
	defer other.Close()
	redirect := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, other.URL+"/?token=s3cret", http.StatusTemporaryRedirect)
	}))
	defer redirect.Close()
	partial := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte{0x0a, 0x02, 0x08, 0x01}) }))
	defer partial.Close()
	send := func(endpoint string) (int64, error) {
		env := map[string]string{"MOTTE_SPAN_RELAY_ENDPOINT": endpoint + "/?token=s3cret", "MOTTE_SPAN_RELAY_HEADERS": "X-Key=k3y"}
		return FromEnv(func(k string) string { return env[k] }).Send(t.Context(), []byte("x"))
	}
	if _, err := send(redirect.URL); err == nil || hit.Load() || strings.Contains(err.Error(), "s3cret") || strings.Contains(err.Error(), "k3y") {
		t.Errorf("redirect: error %v, redirect target hit %v; want a failure that names no secret and no request to the target", err, hit.Load())
	}
	if n, err := send(partial.URL); err != nil || n != 1 {
		t.Errorf("partial success: rejected %d, %v; want 1", n, err)
	}
	f := &fakeSender{rejected: 1}
	e := &Exporter{Sender: f}
	e.Enqueue([]byte("ab"), 2)
	e.Flush(t.Context())
	if x, _, fl := e.Counts(); x != 1 || fl != 1 {
		t.Errorf("exported %d, failed %d; want 1 and 1", x, fl)
	}
}

func TestCloseWaitsForAFlushThatHoldsAcceptedWork(t *testing.T) {
	t.Parallel()
	f := &fakeSender{gate: make(chan struct{}), in: make(chan struct{})}
	e := &Exporter{Sender: f}
	e.Enqueue([]byte("a"), 3)
	go e.Flush(t.Context())
	<-f.in
	closed := make(chan struct{})
	go func() { e.Close(context.Background()); close(closed) }()
	close(f.gate)
	<-closed
	if x, _, _ := e.Counts(); x != 3 {
		t.Fatalf("exported %d after Close returned, want 3", x)
	}
}

func TestCloseReturnsWhenItsContextEndsEvenIfAnotherFlushHoldsTheQueue(t *testing.T) {
	t.Parallel()
	f := &fakeSender{gate: make(chan struct{}), in: make(chan struct{})}
	e := &Exporter{Sender: f}
	e.Enqueue([]byte("a"), 3)
	go e.Flush(t.Context())
	<-f.in
	e.Enqueue([]byte("b"), 2)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	closed := make(chan struct{})
	go func() { e.Close(ctx); close(closed) }()
	<-closed
	close(f.gate)
	if _, d, _ := e.Counts(); d != 2 {
		t.Fatalf("dropped %d, want the 2 spans that stayed queued", d)
	}
}

func TestASecondRunReturnsAtOnce(t *testing.T) {
	t.Parallel()
	e := &Exporter{Sender: &fakeSender{}}
	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() { e.Run(context.Background()) })
	}
	e.Close(context.Background())
	wg.Wait()
}

func TestAnAnswerThatIsTruncatedInvalidOrTooLongFailsTheBatch(t *testing.T) {
	t.Parallel()
	long := append([]byte{0x7a, 0x81, 0x80, 0x04}, make([]byte, maxAnswer+1)...)
	for name, body := range map[string][]byte{"truncated": {0x0a, 0x05, 0x08}, "bad utf-8": {0x0a, 0x03, 0x12, 0x01, 0xff}, "too long": long} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write(body) }))
		env := map[string]string{"MOTTE_SPAN_RELAY_ENDPOINT": srv.URL}
		e := &Exporter{Sender: FromEnv(func(k string) string { return env[k] })}
		e.Enqueue([]byte("x"), 4)
		e.Flush(t.Context())
		if x, _, f := e.Counts(); x != 0 || f != 4 {
			t.Errorf("%s answer: exported %d, failed %d; want 0 and 4", name, x, f)
		}
		srv.Close()
	}
}

func TestCloseReturnsAtItsDeadlineEvenIfTheSenderIgnoresItsContext(t *testing.T) {
	t.Parallel()
	f := &fakeSender{gate: make(chan struct{}), in: make(chan struct{}), deaf: true}
	e := &Exporter{Sender: f, FlushBytes: 1}
	go e.Run(context.Background())
	e.Enqueue([]byte("a"), 4)
	<-f.in
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	e.Close(ctx)
	close(f.gate)
	e.Close(context.Background())
	if x, _, fl := e.Counts(); x != 0 || fl != 4 {
		t.Fatalf("exported %d, failed %d; want 0 and 4", x, fl)
	}
}

func TestCloseReturnsAtItsDeadlineWhenTheFinalFlushIsStuckInASenderThatIgnoresIt(t *testing.T) {
	t.Parallel()
	f := &fakeSender{gate: make(chan struct{}), in: make(chan struct{}), deaf: true}
	e := &Exporter{Sender: f}
	e.Enqueue([]byte("a"), 4)
	ctx, cancel := context.WithCancel(context.Background())
	closed := make(chan struct{})
	go func() { e.Close(ctx); close(closed) }()
	<-f.in
	cancel()
	<-closed
	close(f.gate)
}

func TestTheRelayTimeoutIsOneHourAtMostAndOtherValuesKeepTheDefault(t *testing.T) {
	t.Parallel()
	for ms, want := range map[string]time.Duration{"3600000": time.Hour, "3600001": defaultTimeout, "18446744073709551": defaultTimeout, "9223372036854775807": defaultTimeout, "0": defaultTimeout, "x": defaultTimeout} {
		env := map[string]string{"MOTTE_SPAN_RELAY_ENDPOINT": "http://x", "MOTTE_SPAN_RELAY_TIMEOUT": ms}
		if got := FromEnv(func(k string) string { return env[k] }).client.Timeout; got != want {
			t.Errorf("timeout %q gave %v, want %v", ms, got, want)
		}
	}
}
