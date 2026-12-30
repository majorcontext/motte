package server

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"time"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/store"
)

// uploadTimeout is the longest that the body of a large upload takes to arrive. Every other body has Limits.BodyTimeout.
const uploadTimeout = 2 * time.Minute

// storedBody is a request body that the server has read before.
type storedBody struct{ *bytes.Reader }

func (storedBody) Close() error { return nil }

// bodyDeadline ends the read of the body of r after d, and with zero takes the end away. A body that has ended keeps
// what it has: net/http then watches the connection, and a deadline there would cancel the request.
func bodyDeadline(w http.ResponseWriter, r *http.Request, d time.Duration) error {
	if _, stored := r.Body.(storedBody); stored || r.Body == nil || r.Body == http.NoBody {
		return nil
	}
	var end time.Time
	if d > 0 {
		end = time.Now().Add(d)
	}
	if p, ok := r.Body.(*pacedBody); ok {
		p.end = end
	}
	// A writer without a connection, as an adapter around Handler can give, has nothing to end.
	if err := http.NewResponseController(w).SetReadDeadline(end); err != nil && !errors.Is(err, http.ErrNotSupported) {
		return err
	}
	return r.Context().Err()
}

// pacedBody is a body that has begun to arrive. Each of its reads ends after pause, and at the end of the whole body
// when that comes first, so a sender that stops does not keep what the request holds until that end.
type pacedBody struct {
	io.Reader
	io.Closer
	rc    *http.ResponseController
	pause time.Duration
	end   time.Time
}

func (p *pacedBody) Read(b []byte) (int, error) {
	next := time.Now().Add(p.pause)
	if !p.end.IsZero() && p.end.Before(next) {
		next = p.end
	}
	_ = p.rc.SetReadDeadline(next)
	n, err := p.Reader.Read(b)
	// net/http takes the deadline away at the end of a body and then watches the connection: a deadline set again there
	// would cancel the request while it works.
	if err == nil {
		_ = p.rc.SetReadDeadline(p.end)
	}
	return n, err
}

// bodyBegun waits for the first byte of the body of r, for at most Limits.BodyStart, and then takes the deadline away.
// A request calls it before it takes a place for its body, so a connection that sends no body holds none.
func (s *Server) bodyBegun(w http.ResponseWriter, r *http.Request) error {
	if err := bodyDeadline(w, r, s.limits.BodyStart); err != nil {
		return err
	}
	if _, stored := r.Body.(storedBody); stored || r.Body == nil || r.Body == http.NoBody {
		return nil
	}
	var first [1]byte
	n, err := r.Body.Read(first[:])
	for n == 0 && err == nil {
		n, err = r.Body.Read(first[:])
	}
	switch {
	case errors.Is(err, os.ErrDeadlineExceeded):
		return errBodyLate
	case err == io.EOF:
		// The body is complete, and net/http watches the connection from here on: it gets no deadline again.
		r.Body = storedBody{bytes.NewReader(first[:n])}
		return nil
	case err != nil:
		return errBody
	}
	r.Body = &pacedBody{Reader: io.MultiReader(bytes.NewReader(first[:]), r.Body), Closer: r.Body, rc: http.NewResponseController(w), pause: s.limits.BodyPause}
	return bodyDeadline(w, r, 0)
}

// place waits for the first byte of the body of r and then for a place in line to read it, and gives the body d to
// arrive from then on.
func (s *Server) place(w http.ResponseWriter, r *http.Request, line *places, d time.Duration) (leave func(), err error) {
	if err := s.bodyBegun(w, r); err != nil {
		return nil, err
	}
	if leave, err = line.enter(r.Context(), callerIn(r.Context())); err != nil {
		return nil, err
	}
	if err := bodyDeadline(w, r, d); err != nil {
		leave()
		return nil, err
	}
	return leave, nil
}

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
	case errors.Is(err, os.ErrDeadlineExceeded):
		return nil, errBodyLate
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

// The other bodies have places of their own, so none of them waits behind an upload or holds up one. A JSON body takes
// one of requestReaders. A fetch takes one of fetchReaders when its body is compressed, chunked or above smallFetch, and
// one of smallFetchReaders otherwise. It keeps its place while it waits for memory, for which it can wait long, so it
// takes none that a JSON body needs.
const (
	requestReaders    = 32
	fetchReaders      = 8
	smallFetch        = 256 << 10
	smallFetchReaders = 32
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

// smallBody reports whether the body of r is known to have at most most bytes.
func smallBody(r *http.Request, most int64, inflate bool) bool {
	return r.ContentLength >= 0 && r.ContentLength <= most && (!inflate || r.Header.Get("Content-Encoding") == "")
}

// receiveEncoded is receive that inflates a gzip body when inflate is set. The gzip header is read under the reader
// slot and the upload deadline, like the rest of the body, and the limit applies to the inflated bytes.
func (s *Server) receiveEncoded(w http.ResponseWriter, r *http.Request, limit int64, cost func(bodyLen int64) int64, inflate bool) ([]byte, func(), error) {
	if smallBody(r, smallUpload, inflate) {
		return s.receiveIn(w, r, s.smallReaders, s.limits.BodyTimeout, limit, cost, inflate)
	}
	return s.receiveIn(w, r, s.readers, uploadTimeout, limit, cost, inflate)
}

// receiveFetch reads the body of a fetch.
func (s *Server) receiveFetch(w http.ResponseWriter, r *http.Request, cost func(bodyLen int64) int64) ([]byte, func(), error) {
	line := s.fetchReaders
	if smallBody(r, smallFetch, true) {
		line = s.smallFetchReaders
	}
	return s.receiveIn(w, r, line, s.limits.BodyTimeout, fetchBodyMax, cost, true)
}

func (s *Server) receiveIn(w http.ResponseWriter, r *http.Request, line *places, d time.Duration, limit int64, cost func(bodyLen int64) int64, inflate bool) ([]byte, func(), error) {
	start := time.Now()
	leave, err := s.place(w, r, line, d)
	if err != nil {
		return nil, nil, err
	}
	defer leave()
	store.StatsFrom(r.Context()).AddUploadWait(time.Since(start))
	if inflate && r.Header.Get("Content-Encoding") == "gzip" {
		zr, err := gzip.NewReader(r.Body)
		if errors.Is(err, os.ErrDeadlineExceeded) {
			return nil, nil, errBodyLate
		}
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

// decodeBody reads the JSON body of a request in a place of its line. A body that may be large counts as a large upload.
func (s *Server) decodeBody(w http.ResponseWriter, r *http.Request, limit int64, out any) error {
	raw, err := s.requestBody(w, r, limit)
	if err != nil {
		return err
	}
	return decodeJSON(raw, out)
}

func (s *Server) requestBody(w http.ResponseWriter, r *http.Request, limit int64) ([]byte, error) {
	line, d := s.requestReaders, s.limits.BodyTimeout
	if limit > smallUpload && !smallBody(r, smallUpload, false) {
		line, d = s.readers, uploadTimeout
	}
	leave, err := s.place(w, r, line, d)
	if err != nil {
		return nil, err
	}
	defer leave()
	return readBody(w, r, limit)
}
