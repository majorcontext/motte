package server

import (
	"compress/gzip"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/store"
)

const uploadTimeout = 2 * time.Minute

// readBody reads the whole body, refusing more than limit bytes with store.ErrTooLarge. A handler reads its body
// before it reserves memory, so a slow sender holds no reservation.
func readBody(w http.ResponseWriter, r *http.Request, limit int64) ([]byte, error) {
	body := http.MaxBytesReader(w, r.Body, limit)
	var raw []byte
	var err error
	if n := r.ContentLength; n > 0 && n <= smallUpload {
		raw = make([]byte, n)
		if _, err = io.ReadFull(body, raw); err == nil {
			err = readEnd(body)
		}
	} else {
		raw, err = io.ReadAll(body)
	}
	var tooLarge *http.MaxBytesError
	switch {
	case errors.As(err, &tooLarge):
		return nil, store.ErrTooLarge
	case err != nil:
		return nil, errBody
	}
	return raw, nil
}

// readEnd fails unless r ends here. A client of HTTP/2 can send all the bytes that it declared and then reset the stream.
func readEnd(r io.Reader) error {
	var more [1]byte
	switch _, err := io.ReadFull(r, more[:]); err {
	case io.EOF:
		return nil
	case nil:
		return errBody
	default:
		return err
	}
}

// uploadReaders bounds the upload bodies that are being read or wait for a reservation, so the memory of bodies is
// at most uploadReaders times the largest body limit.
const uploadReaders = 4

// The uploads with a small body have places of their own, so a small write does not wait behind large ones.
const (
	smallUpload        = 1 << 20
	smallUploadReaders = 32
)

// The reservation of a request is the peak of its live buffers, derived from the code path. B is the body length.
//
//	read of one commit      3 times its size, at least 4 MiB: the delta, its base and its result
//	read of trees           the tree bytes read so far, 8 bytes of views and JSON for each, and 8 MiB of slack, which holds the read-ahead; grown as trees are met
//	read of one op          8 MiB data, its base64 text and the encoder buffer
//	read of one object or blob batch
//	                        16 MiB data, its base64 text, and an encoder buffer that has doubled once
//	has                     the SHA lists only
//	put objects             B, then the decoder slack, at most 80 MiB, the decoded objects (3B/4), the pack body and the pack (each 3B/4 plus 2 percent), and the index
//	put op                  the body, the Data string and the decoded op: 3B
//	import pack             the body, the strings of both fields, the decoded pack and index (3B/4), and the verification work
const (
	reserveHas  = 1 << 20
	reserveOp   = 5 * store.MaxOpBytes
	reserveRead = 4 << 20
	// reserveBlobs adds the read-ahead of the request to reserveRead: a blob batch prefetches before it reads.
	reserveBlobs = reserveRead + store.ReadAheadBytes
	// decodeSlack is the most of the decoder buffer (twice the window and one read), the text of one object and the pack index.
	decodeSlack = 80 << 20
)

// treeCost is the reservation of a tree read that holds treeBytes of tree data.
func (s *Server) treeCost(treeBytes int64) int64 { return 8*treeBytes + s.limits.TreeSlack }

// readCost is the reservation of a read of size bytes of objects, grown as the sizes are met. A commit read holds the
// delta, its base and its result: 3 times. An object or blob read holds the data, its base64 text and an encoder
// buffer that doubled once: 5 times.
func readCost(size, times int64) int64 { return max(reserveRead, times*size) }

// objectsCost charges a small body by its length: the decoder buffer and its copy hold at most 3 times the text, and the
// objects, their names and their index records at most 13 times, because the text of an object has at least 26 bytes.
// The writers of the pack, its index and its sizes hold at most 3 times the text more, and a part of the 4 MiB each.
func objectsCost(n int64) int64 { return n + 5*n/2 + min(decodeSlack, 19*n+4<<20) }

func opCost(n int64) int64 { return 3 * n }

func packCost(n int64) int64 { return 3*n + gitpack.VerifyWorkBytes + store.ImportGraphBytes }

// receive reads an upload body under the upload deadline and reserves cost(len(body)) bytes. The reader slot is held from before
// the first byte until the reservation is made. The caller releases the reservation.
func (s *Server) receive(w http.ResponseWriter, r *http.Request, limit int64, cost func(bodyLen int64) int64) ([]byte, func(), error) {
	return s.receiveEncoded(w, r, limit, cost, false)
}

// receiveEncoded is receive that inflates a gzip body when inflate is set. The gzip header is read under the reader
// slot and the upload deadline, like the rest of the body, and the limit applies to the inflated bytes.
func (s *Server) receiveEncoded(w http.ResponseWriter, r *http.Request, limit int64, cost func(bodyLen int64) int64, inflate bool) ([]byte, func(), error) {
	places := s.readers
	if n := r.ContentLength; n >= 0 && n <= smallUpload && (!inflate || r.Header.Get("Content-Encoding") == "") {
		places = s.smallReaders
	}
	start := time.Now()
	select {
	case places <- struct{}{}:
	case <-r.Context().Done():
		return nil, nil, r.Context().Err()
	}
	defer func() { <-places }()
	store.StatsFrom(r.Context()).AddUploadWait(time.Since(start))
	if err := http.NewResponseController(w).SetReadDeadline(s.now().Add(uploadTimeout)); err != nil {
		return nil, nil, err
	}
	if inflate && r.Header.Get("Content-Encoding") == "gzip" {
		zr, err := gzip.NewReader(r.Body)
		if err != nil {
			return nil, nil, errBody
		}
		defer func() { _ = zr.Close() }()
		// The declared length is that of the compressed body.
		r.Body, r.ContentLength = zr, -1
	}
	body, err := readBody(w, r, limit)
	if err != nil {
		return nil, nil, err
	}
	release, err := s.reserve(r, cost(int64(len(body))))
	return body, release, err
}

func decodeJSON(raw []byte, out any) error {
	if len(raw) == 0 || json.Unmarshal(raw, out) != nil {
		return errBody
	}
	return nil
}

func decodeBody(w http.ResponseWriter, r *http.Request, limit int64, out any) error {
	raw, err := readBody(w, r, limit)
	if err != nil {
		return err
	}
	return decodeJSON(raw, out)
}
