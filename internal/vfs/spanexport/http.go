package spanexport

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"go.majorcontext.com/motte/internal/vfs/otlpwire"
)

const (
	defaultTimeout = 10 * time.Second
	maxTimeout     = time.Hour
	maxAnswer      = 64 << 10
)

type HTTPSender struct {
	url     string
	headers http.Header
	client  *http.Client
}

// FromEnv builds the sender of the MOTTE_SPAN_RELAY_* variables, not of the OTEL_* variables of the process, which
// name another destination. MOTTE_SPAN_RELAY_HEADERS is secret and is never logged. It returns nil without an endpoint.
func FromEnv(getenv func(string) string) *HTTPSender {
	url := getenv("MOTTE_SPAN_RELAY_ENDPOINT")
	if url == "" {
		return nil
	}
	timeout := defaultTimeout
	if ms, err := strconv.ParseUint(getenv("MOTTE_SPAN_RELAY_TIMEOUT"), 10, 64); err == nil && ms > 0 && ms <= uint64(maxTimeout/time.Millisecond) {
		timeout = time.Duration(ms) * time.Millisecond
	}
	tr := http.DefaultTransport.(*http.Transport).Clone()
	return &HTTPSender{url: url, headers: headers(getenv("MOTTE_SPAN_RELAY_HEADERS")), client: &http.Client{Transport: tr, Timeout: timeout, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
}

func headers(list string) http.Header {
	h := http.Header{}
	for _, pair := range strings.Split(list, ",") {
		k, v, ok := strings.Cut(pair, "=")
		if !ok {
			continue
		}
		h.Set(strings.TrimSpace(k), percentDecode(strings.TrimSpace(v)))
	}
	return h
}

func percentDecode(s string) string {
	if d, err := url.PathUnescape(s); err == nil {
		return d
	}
	return s
}

func (s *HTTPSender) Send(ctx context.Context, body []byte) (int64, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.url, bytes.NewReader(body))
	if err != nil {
		return 0, errors.New("spanexport: bad request")
	}
	for k, v := range s.headers {
		req.Header[k] = v
	}
	req.Header.Set("Content-Type", "application/x-protobuf")
	resp, err := s.client.Do(req)
	if err != nil {
		return 0, errors.New("spanexport: the relay did not answer")
	}
	defer func() { _ = resp.Body.Close() }()
	b, err := io.ReadAll(io.LimitReader(resp.Body, maxAnswer+1))
	if err != nil || len(b) > maxAnswer {
		return 0, errors.New("spanexport: the answer of the relay broke off or is too long")
	}
	if resp.StatusCode >= 300 {
		return 0, fmt.Errorf("spanexport: the relay answered %d", resp.StatusCode)
	}
	rejected, ok := otlpwire.RejectedSpans(b)
	if !ok {
		return 0, errors.New("spanexport: the answer of the relay is not well formed")
	}
	return rejected, nil
}
