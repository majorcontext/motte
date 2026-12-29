package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"testing/iotest"
)

type answers func(*http.Request) (*http.Response, error)

func (f answers) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestACallWhoseBodyBreaksIsAFailedCall(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		body   io.Reader
		failed bool
	}{
		"whole":  {strings.NewReader("ok"), false},
		"broken": {io.MultiReader(strings.NewReader("ok"), iotest.ErrReader(io.ErrUnexpectedEOF)), true},
	} {
		var out bytes.Buffer
		calls := timedCalls{answers(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(tc.body)}, nil
		}), &nodeLog{out: json.NewEncoder(&out)}}
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://service/v1/vcs/layers/k", nil)
		if err != nil {
			t.Fatal(err)
		}
		res, err := calls.RoundTrip(req)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.ReadAll(res.Body)
		_ = res.Body.Close()
		var e burstEvent
		if err := json.Unmarshal(out.Bytes(), &e); err != nil || e.Failed != tc.failed {
			t.Errorf("%s: event %+v, error %v, want failed %v and one event", name, e, err, tc.failed)
		}
	}
}
