package server

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"testing/synctest"
	"time"
)

// slowClient takes each write after pause, or fails it at the write deadline.
type slowClient struct {
	*httptest.ResponseRecorder
	pause time.Duration
	by    time.Time
}

func (c *slowClient) SetWriteDeadline(t time.Time) error { c.by = t; return nil }

func (c *slowClient) Write(b []byte) (int, error) {
	if left := time.Until(c.by); left < c.pause {
		time.Sleep(left) //lint:allow wallclock every caller runs in a synctest bubble
		return 0, os.ErrDeadlineExceeded
	}
	time.Sleep(c.pause) //lint:allow wallclock every caller runs in a synctest bubble
	return c.ResponseRecorder.Write(b)
}

func TestASlowClientCannotStretchAnAnswerOfSmallWrites(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		size  int
		pause time.Duration
		cut   bool
	}{{16, 4 * time.Second, true}, {writeChunk, 4 * time.Second, false}} {
		synctest.Test(t, func(t *testing.T) {
			c := &slowClient{ResponseRecorder: httptest.NewRecorder(), pause: tc.pause}
			s := &Server{now: time.Now}
			start := time.Now()
			s.serveStalled(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				var err error
				for range 100 {
					if _, err = w.Write(make([]byte, tc.size)); err != nil {
						break
					}
				}
				if tc.cut != errors.Is(err, os.ErrDeadlineExceeded) {
					t.Errorf("100 writes of %d bytes, each read after %v, ended after %v with %v", tc.size, tc.pause, time.Since(start), err)
				}
			}), c, httptest.NewRequest("GET", "/", nil))
			if took := time.Since(start); tc.cut && took > answerSlack+time.Second {
				t.Errorf("the answer held its memory for %v", took)
			}
		})
	}
}
