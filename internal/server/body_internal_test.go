package server

import (
	"compress/gzip"
	"context"
	"errors"
	"io"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"go.majorcontext.com/motte/internal/clock"
)

func TestASmallBodyOfKnownLengthCountsOnlyWhenItEnded(t *testing.T) {
	t.Parallel()
	reset := iotest.ErrReader(errors.New("stream reset"))
	for name, tc := range map[string]struct {
		body io.Reader
		ok   bool
	}{
		"whole":                     {strings.NewReader("four"), true},
		"short":                     {strings.NewReader("fou"), false},
		"longer than declared":      {strings.NewReader("fours"), false},
		"reset after its last byte": {io.MultiReader(strings.NewReader("four"), reset), false},
	} {
		r := httptest.NewRequest("POST", "/", tc.body)
		r.ContentLength = 4
		got, err := readBody(httptest.NewRecorder(), r, 100)
		if tc.ok != (err == nil) || tc.ok && string(got) != "four" {
			t.Errorf("%s: %q, %v", name, got, err)
		}
	}
}

type budget struct {
	objects
	reserve func(n int64)
}

func (b budget) Reserve(_ context.Context, n int64) (func(), error) {
	b.reserve(n)
	return func() {}, nil
}

type deadlineWriter struct{ *httptest.ResponseRecorder }

func (deadlineWriter) SetReadDeadline(time.Time) error { return nil }

// firstRead keeps the size of the buffer that the first read after the first byte fills.
type firstRead struct {
	io.Reader
	size int
}

func (f *firstRead) Read(p []byte) (int, error) {
	if f.size == 0 && len(p) > 1 {
		f.size = len(p) + 1
	}
	return f.Reader.Read(p)
}

// The memory bound counts smallUpload bytes for each small place, so in one no header may choose a buffer that grows.
func TestNoEncodingHeaderTakesASmallBodyOutOfTheMemoryBound(t *testing.T) {
	t.Parallel()
	plain := strings.Repeat("a", smallUpload)
	var zipped strings.Builder
	zw := gzip.NewWriter(&zipped)
	_, _ = io.WriteString(zw, plain+plain)
	_ = zw.Close()
	for _, tc := range []struct {
		encoding, body string
		inflate, small bool
		want           int
	}{
		{"", plain, false, true, len(plain)},
		{"br", plain, false, true, len(plain)},
		{"gzip", plain, false, true, len(plain)},
		{"", plain, true, true, len(plain)},
		{"br", plain, true, false, len(plain)},
		{"gzip", zipped.String(), true, false, 2 * len(plain)},
	} {
		s := &Server{now: time.Now, memory: newMemoryGate(), limits: Limits{}.withDefaults(), clock: clock.Real(), readers: newPlaces(1), smallReaders: newPlaces(1)}
		var reserved int64
		var small bool
		s.objects = budget{reserve: func(n int64) { reserved, small = n, len(s.smallReaders.all) == 1 }}
		body := &firstRead{Reader: strings.NewReader(tc.body)}
		r := httptest.NewRequest("POST", "/", body)
		r.ContentLength = int64(len(tc.body))
		r.Header.Set("Content-Encoding", tc.encoding)
		got, _, err := s.receiveEncoded(deadlineWriter{httptest.NewRecorder()}, r, 4*smallUpload, func(n int64) int64 { return n }, tc.inflate)
		if err != nil || len(got) != tc.want || reserved != int64(tc.want) || small != tc.small || small && body.size != tc.want {
			t.Errorf("encoding %q, inflate %v: %d bytes, %d reserved, small place %v, first buffer %d, %v", tc.encoding, tc.inflate, len(got), reserved, small, body.size, err)
		}
	}
}
