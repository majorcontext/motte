package ctl

import (
	"io"
	"net/http"
	"net/http/httptest"

	"encoding/base64"
	"go.majorcontext.com/motte/internal/vfs/spanexport"
	"strings"
	"testing"
)

type fakeSpans struct {
	bodies []string
	counts []int
}

func (f *fakeSpans) Enqueue(b []byte, n int) {
	f.bodies, f.counts = append(f.bodies, string(b)), append(f.counts, n)
}

func TestSpansQueuesTheBodyAtOnceAndRefusesWhatItCannotRelay(t *testing.T) {
	t.Parallel()
	sink := &fakeSpans{}
	s := &Server{Spans: sink}
	enc := func(b string) string { return base64.StdEncoding.EncodeToString([]byte(b)) }
	ask := func(srv *Server, data string, count int) any {
		return srv.dispatch(t.Context(), nil, request{Op: "spans", Data: data, Count: count})
	}
	if a, ok := ask(s, enc("otlp"), 2).(spansAnswer); !ok || !a.Queued || len(sink.bodies) != 1 || sink.bodies[0] != "otlp" || sink.counts[0] != 2 {
		t.Errorf("a valid request: queued %+v, bodies %q, counts %v", a, sink.bodies, sink.counts)
	}
	for name, rq := range map[string]struct {
		data  string
		count int
	}{"empty": {"", 1}, "not base64": {"%%", 1}, "no spans": {enc("x"), 0}, "too big": {enc(strings.Repeat("x", maxSpansBody+1)), 1}} {
		if f, ok := ask(s, rq.data, rq.count).(failure); !ok || f.Code != CodeInvalidRequest {
			t.Errorf("%s answered %+v, want invalid_request", name, f)
		}
	}
	if f, ok := ask(&Server{}, enc("otlp"), 1).(failure); !ok || f.Code != CodeUnknownOp {
		t.Errorf("a server with no relay answered %+v, want unknown_op", f)
	}
	if len(sink.bodies) != 1 {
		t.Errorf("a refused request queued %d bodies in total, want the first only", len(sink.bodies))
	}
}

func TestTwoSpansRequestsReachTheEndpointInOneBatch(t *testing.T) {
	t.Parallel()
	got := make(chan string, 4)
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		got <- string(b)
	}))
	defer srv.Close()
	env := map[string]string{"MOTTE_SPAN_RELAY_ENDPOINT": srv.URL}
	exp := &spanexport.Exporter{Sender: spanexport.FromEnv(func(k string) string { return env[k] })}
	s := &Server{Spans: exp}
	for _, b := range []string{"one", "two"} {
		s.dispatch(t.Context(), nil, request{Op: "spans", Data: base64.StdEncoding.EncodeToString([]byte(b)), Count: 1})
	}
	exp.Flush(t.Context())
	if b := <-got; b != "onetwo" || len(got) != 0 {
		t.Fatalf("the endpoint got %q and %d more posts, want one post of both requests", b, len(got))
	}
}
