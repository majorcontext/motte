package ctl

import (
	"io"
	"net/http"
	"net/http/httptest"

	"encoding/base64"

	"go.majorcontext.com/motte/internal/vfs/otlpwire"
	"go.majorcontext.com/motte/internal/vfs/spanexport"
	"strings"
	"testing"
)

func msg(num int, b []byte) []byte {
	return append([]byte{byte(num<<3 | 2), byte(len(b))}, b...)
}

func otlp(spans ...string) string {
	var ss []byte
	for _, sp := range spans {
		ss = append(ss, msg(2, []byte(sp))...)
	}
	return string(msg(1, msg(2, ss)))
}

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
	if a, ok := ask(s, enc(otlp("\x2a\x01n")), 1).(spansAnswer); !ok || !a.Queued || len(sink.bodies) != 1 || sink.bodies[0] != otlp("\x2a\x01n") || sink.counts[0] != 1 {
		t.Errorf("a valid request: queued %+v, bodies %q, counts %v", a, sink.bodies, sink.counts)
	}
	for name, rq := range map[string]struct {
		data  string
		count int
	}{"empty": {"", 1}, "not base64": {"%%", 1}, "no spans": {enc("x"), 0}, "too big": {enc(strings.Repeat("\x0a", maxSpansBody+1)), 1}, "not protobuf": {enc("\x0a\x09ab"), 1}, "bad nested span": {enc(string(msg(1, msg(2, []byte("\x12\x09ab"))))), 1}, "more spans than the body holds": {enc(otlp("\x2a\x01n")), 2}} {
		if f, ok := ask(s, rq.data, rq.count).(failure); !ok || f.Code != CodeInvalidRequest {
			t.Errorf("%s answered %+v, want invalid_request", name, f)
		}
	}
	if f, ok := ask(&Server{}, enc(otlp("\x2a\x01n")), 1).(failure); !ok || f.Code != CodeUnknownOp {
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
	var replies []bool
	for _, b := range []string{otlp("\x2a\x01m"), string(msg(1, msg(2, msg(2, []byte("\x4a\x03\x0a\x01\xff"))))), otlp("\x2a\x01o")} {
		_, queued := s.dispatch(t.Context(), nil, request{Op: "spans", Data: base64.StdEncoding.EncodeToString([]byte(b)), Count: 1}).(spansAnswer)
		replies = append(replies, queued)
	}
	if !replies[0] || replies[1] || !replies[2] {
		t.Fatalf("queued replies %v, want true, false, true", replies)
	}
	exp.Flush(t.Context())
	if len(got) != 1 {
		t.Fatalf("%d posts after the flush, want 1", len(got))
	}
	b := <-got
	if n, ok := otlpwire.SpanCount([]byte(b)); !ok || n != 2 || b != otlp("\x2a\x01m")+otlp("\x2a\x01o") || len(got) != 0 {
		t.Fatalf("the endpoint got %q and %d more posts, want one post of both requests", b, len(got))
	}
}

type mergedWorkspace struct{ Workspace }

func (mergedWorkspace) MergedView() {}

func TestAMergedViewDaemonAnswersSpansWithUnknownOpEvenWithARelay(t *testing.T) {
	t.Parallel()
	sink := &fakeSpans{}
	s := &Server{Spans: sink, Workspace: mergedWorkspace{}}
	data := base64.StdEncoding.EncodeToString([]byte(otlp("\x2a\x01n")))
	if f, ok := s.dispatch(t.Context(), nil, request{Op: "spans", Data: data, Count: 1}).(failure); !ok || f.Code != CodeUnknownOp || len(sink.bodies) != 0 {
		t.Errorf("a merged-view daemon with a relay answered %+v and queued %d bodies, want unknown_op and none, so the client exports its spans itself", f, len(sink.bodies))
	}
}
