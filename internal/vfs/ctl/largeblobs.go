package ctl

import (
	"context"
	"crypto/sha1"
	"encoding/base64"
	"errors"
	"fmt"
	"hash"
	"io"
	"io/fs"
	"os"
	"strconv"
	"sync"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/store"
)

// maxBlobChunk is the most bytes of one readblob answer or blobappend request, before base64.
const maxBlobChunk = 8 << 20

// maxOpenSpools is the most uploads that one connection has open at a time.
const maxOpenSpools = 8

// spool is one upload in progress: a locked temporary file of the node cache, and the hash of what it holds.
type spool struct {
	f    *os.File
	size int64
	n    int64
	name hash.Hash
}

// conn holds the state of one connection: its uploads, whose handles are b1, b2 and so on in the order that they open.
// They end with the connection, and no other connection sees them.
type conn struct {
	mu     sync.Mutex
	spools map[string]*spool
	opened int
}

func (c *conn) close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for h, sp := range c.spools {
		sp.discard()
		delete(c.spools, h)
	}
}

func (sp *spool) discard() {
	_ = sp.f.Close()
	_ = os.Remove(sp.f.Name())
}

type sizeData struct {
	Size int64  `json:"size"`
	Data string `json:"data"`
}

type handleAnswer struct {
	Handle string `json:"handle"`
}

// readBlob answers readblob: up to Length bytes of blob SHA from Offset, and the size of the blob. A blob that the
// node cache lacks is fetched into it first, by a stream when the store has one, so no read of a blob holds more than
// one chunk.
func (s *Server) readBlob(ctx context.Context, rq request) any {
	sha, err := gitpack.ParseSHA(rq.SHA)
	if err != nil {
		return invalid("ctl: %v", err)
	}
	if rq.Offset == nil || *rq.Offset < 0 || rq.Length < 1 || rq.Length > maxBlobChunk {
		return invalid("ctl: readblob needs an offset of at least 0 and a length from 1 to %d", maxBlobChunk)
	}
	// The proof comes before the cache for a blob that the node lacks too, because another mount can bring it in between.
	has, err := s.present(ctx, []gitpack.SHA{sha})
	if err != nil {
		return storeFail(err)
	}
	if !has[0] {
		return newFailure(Code(api.CodeNotFound), "ctl: the repository has no blob "+sha.String())
	}
	f, err := s.Cache.File(ctx, sha)
	var local *fs.PathError
	if errors.As(err, &local) {
		return internal(err)
	}
	if err != nil {
		return storeFail(err)
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return internal(err)
	}
	buf, err := readSpan(f, *rq.Offset, min(rq.Length, fi.Size()-*rq.Offset))
	if err != nil {
		return internal(err)
	}
	return sizeData{fi.Size(), base64.StdEncoding.EncodeToString(buf)}
}

// readSpan reads n bytes at off, or none when n is not positive. A file that ends inside the span fails the read, so
// the reply never holds bytes that the file did not give.
func readSpan(r io.ReaderAt, off, n int64) ([]byte, error) {
	buf := make([]byte, max(0, n))
	if m, err := r.ReadAt(buf, off); m < len(buf) {
		if err == nil || errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return nil, err
	}
	return buf, nil
}

// blobOpen answers blobopen: the handle of an upload of a blob of rq.Size bytes.
func (s *Server) blobOpen(c *conn, rq request) any {
	if rq.Size == nil || *rq.Size < 0 || *rq.Size > gitpack.MaxLargeObjectBytes {
		return invalid("ctl: blobopen needs a size from 0 to %d", gitpack.MaxLargeObjectBytes)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.spools) >= maxOpenSpools {
		return invalid("ctl: a connection has at most %d uploads open", maxOpenSpools)
	}
	f, err := s.Cache.Spool()
	if err != nil {
		return internal(err)
	}
	c.opened++
	h := "b" + strconv.Itoa(c.opened)
	sp := &spool{f: f, size: *rq.Size, name: sha1.New()}
	_, _ = fmt.Fprintf(sp.name, "blob %d\x00", *rq.Size)
	if c.spools == nil {
		c.spools = map[string]*spool{}
	}
	c.spools[h] = sp
	return handleAnswer{h}
}

func (c *conn) take(handle string) (*spool, *failure) {
	c.mu.Lock()
	defer c.mu.Unlock()
	sp, ok := c.spools[handle]
	if !ok {
		f := invalid("ctl: no upload is open under the handle")
		return nil, &f
	}
	return sp, nil
}

// blobAppend answers blobappend: it adds the bytes to the upload, and ends the upload when they pass its size.
func (s *Server) blobAppend(c *conn, rq request) any {
	sp, bad := c.take(rq.Handle)
	if bad != nil {
		return *bad
	}
	data, err := base64.StdEncoding.DecodeString(rq.Data)
	if err != nil || len(data) > maxBlobChunk || sp.n+int64(len(data)) > sp.size {
		c.drop(rq.Handle, sp)
		return invalid("ctl: blobappend needs at most %d bytes of base64 that stay within the size of the upload", maxBlobChunk)
	}
	if _, err := sp.f.Write(data); err != nil {
		c.drop(rq.Handle, sp)
		return internal(err)
	}
	_, _ = sp.name.Write(data)
	sp.n += int64(len(data))
	return empty{}
}

func (c *conn) drop(handle string, sp *spool) {
	c.mu.Lock()
	delete(c.spools, handle)
	c.mu.Unlock()
	sp.discard()
}

// blobClose answers blobclose: it checks that the upload holds its whole size, stores the blob in the store
// unless the store is known to hold it, by a stream when it is over 16 MiB, moves it into the node cache and returns its
// name. The upload ends on any answer.
func (s *Server) blobClose(ctx context.Context, c *conn, rq request) any {
	sp, bad := c.take(rq.Handle)
	if bad != nil {
		return *bad
	}
	c.mu.Lock()
	delete(c.spools, rq.Handle)
	c.mu.Unlock()
	if sp.n != sp.size {
		sp.discard()
		return invalid("ctl: the upload holds %d of %d bytes", sp.n, sp.size)
	}
	var sha gitpack.SHA
	copy(sha[:], sp.name.Sum(nil))
	present := &s.knownPresent
	if sp.size > gitpack.MaxObjectBytes {
		present = &s.large
	}
	if gen := present.generation(); !present.has(sha) {
		if err := s.storeSpool(ctx, sp, sha); err != nil {
			sp.discard()
			return storeFail(err)
		}
		present.add(gen, sha)
	}
	if err := s.Cache.Adopt(sp.f, sha, sp.size); err != nil {
		sp.discard()
		return internal(err)
	}
	_ = sp.f.Close()
	return shaAnswer{sha.String()}
}

func (s *Server) storeSpool(ctx context.Context, sp *spool, sha gitpack.SHA) error {
	if _, err := sp.f.Seek(0, io.SeekStart); err != nil {
		return err
	}
	if sp.size > gitpack.MaxObjectBytes {
		bp, ok := s.Store.(store.BlobPutter)
		if !ok {
			return errors.New("ctl: the store cannot take a blob over 16 MiB")
		}
		return bp.PutBlob(ctx, sha, sp.size, sp.f)
	}
	data, err := io.ReadAll(sp.f)
	if err != nil {
		return err
	}
	return s.Store.PutObjects(ctx, []gitpack.Object{{Type: gitpack.Blob, Data: data}})
}
