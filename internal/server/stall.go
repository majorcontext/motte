package server

import (
	"cmp"
	"net/http"
	"time"
)

const (
	// writeStall is the longest that the write of one chunk of a response waits for its client to read.
	writeStall = 5 * time.Second
	// writeChunk is the most bytes that one write deadline covers, so a client must read about 50 KiB each second.
	writeChunk = 256 << 10
	// A response waits for its client for at most answerSlack, and one second for each answerRate bytes, in all its
	// writes together. So a client cannot stretch an answer by a slow read of many small writes.
	answerSlack = 10 * time.Second
	answerRate  = 50 << 10
)

// stallWriter gives each chunk of a response its own write deadline, and clears it when the chunk is written. A client
// that stops reading ends the write, so the handler returns and releases the memory that it reserved, and a long
// response to a client that reads goes on.
type stallWriter struct {
	http.ResponseWriter
	rc    *http.ResponseController
	now   func() time.Time
	stall time.Duration
	// left is the time that the response may still wait for its client.
	left time.Duration
}

// timed runs one write of n bytes under its deadline and takes the time from what the response has left.
func (w *stallWriter) timed(n int, write func() error) error {
	w.left += time.Duration(n) * time.Second / answerRate
	start := w.now()
	_ = w.rc.SetWriteDeadline(start.Add(min(w.stall, w.left)))
	err := write()
	_ = w.rc.SetWriteDeadline(time.Time{})
	w.left -= w.now().Sub(start)
	return err
}

func (w *stallWriter) Write(b []byte) (int, error) {
	var n int
	for len(b) > 0 {
		chunk := b[:min(len(b), writeChunk)]
		err := w.timed(len(chunk), func() error {
			m, err := w.ResponseWriter.Write(chunk)
			n += m
			return err
		})
		if err != nil {
			return n, err
		}
		b = b[len(chunk):]
	}
	return n, nil
}

func (w *stallWriter) Flush() {
	_ = w.timed(0, w.rc.Flush)
}

func (w *stallWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// serveStalled serves a request with a write deadline for each chunk of its response. A deadline lives only while a
// chunk is being written: on HTTP/2 an expired deadline resets the stream even when no write waits, and the connection
// serves the next request of its client.
func (s *Server) serveStalled(h http.Handler, w http.ResponseWriter, r *http.Request) {
	rc := http.NewResponseController(w)
	stall := cmp.Or(s.limits.WriteStall, writeStall)
	defer func() { _ = rc.SetWriteDeadline(time.Time{}) }()
	h.ServeHTTP(&stallWriter{ResponseWriter: w, rc: rc, now: s.now, stall: stall, left: answerSlack}, r)
}
