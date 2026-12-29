package server

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"time"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/store"
)

const (
	// largePutSlots bounds the large blob bodies that are being read. A large PUT reserves before it reads its body,
	// because it streams the body to the bucket, so these slots bound what slow senders hold.
	largePutSlots = 2
	// reservePutBlob is one chunk of the bucket writer (16 MiB on Cloud Storage, 8 MiB on S3), the deflate state and
	// the copy buffers.
	reservePutBlob = 20 << 20
	// reserveGetBlob is one range of the stream, the ranges that it reads ahead, the inflate window and its read
	// buffer, and the write buffer.
	reserveGetBlob = 4<<20 + store.LargeAheadBytes
	// largePutRate is the slowest body that a large PUT waits for, in bytes each second, beyond uploadTimeout.
	largePutRate = 1 << 20
)

// putBlob stores one blob over gitpack.MaxObjectBytes from the raw body, whose length is the size of the blob.
func (s *Server) putBlob(w http.ResponseWriter, r *http.Request, c call) error {
	if err := s.takesObjects(r.Context(), c); err != nil {
		return err
	}
	sha, err := parseSHA(r.PathValue("sha"))
	if err != nil {
		return err
	}
	size := r.ContentLength
	switch {
	case size < 0:
		return errBody
	case size > gitpack.MaxLargeObjectBytes:
		return store.ErrTooLarge
	}
	if err := bodyDeadline(w, r, 0); err != nil {
		return err
	}
	leave, err := s.largePuts.enter(r.Context(), callerIn(r.Context()))
	if err != nil {
		return err
	}
	defer leave()
	release, err := s.reserve(r, reservePutBlob)
	if err != nil {
		return err
	}
	defer release()
	wait := uploadTimeout + time.Duration(size/largePutRate)*time.Second
	if err := bodyDeadline(w, r, wait); err != nil {
		return err
	}
	if err := s.objects.PutBlob(r.Context(), c.repo, sha, size, bodyReader{http.MaxBytesReader(w, r.Body, size)}); err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

// getBlob streams one blob of any size as the raw body. A failure after the status aborts the connection, so the
// client sees a body shorter than its length.
func (s *Server) getBlob(w http.ResponseWriter, r *http.Request, c call) error {
	release, err := s.reserve(r, reserveGetBlob)
	if err != nil {
		return err
	}
	hold := s.holding(r, reserveGetBlob, release)
	defer hold.drop()
	sha, err := parseSHA(r.PathValue("sha"))
	if err != nil {
		return err
	}
	size, rc, err := s.objects.OpenBlob(r.Context(), c.repo, sha, func(n int64) error { return hold.grow(readCost(n, 3)) })
	if err != nil {
		return err
	}
	defer func() { _ = rc.Close() }()
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.FormatInt(size, 10))
	w.WriteHeader(http.StatusOK)
	if _, err := io.Copy(w, rc); err != nil {
		panic(http.ErrAbortHandler)
	}
	return nil
}

// bodyReader names every failure to read a request body as the fault of the sender, as readBody does for the other
// uploads: a body over its length is store.ErrTooLarge, a late one is errBodyLate, and a short or dropped one is errBody. The store sees
// the body only through this reader, so no failure of the body can reach the client as a failure of the store.
type bodyReader struct{ r io.Reader }

func (b bodyReader) Read(p []byte) (int, error) {
	n, err := b.r.Read(p)
	var tooLarge *http.MaxBytesError
	switch {
	case err == nil, err == io.EOF:
		return n, err
	case errors.As(err, &tooLarge):
		return n, store.ErrTooLarge
	case errors.Is(err, os.ErrDeadlineExceeded):
		return n, errBodyLate
	}
	return n, fmt.Errorf("%w: %w", errBody, err)
}
