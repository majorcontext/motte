package ctl

import (
	"context"
	"encoding/base64"
	"fmt"
	"io"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/store"
)

// maxBlobBatch matches the byte limit of one blob batch of the store.
const maxBlobBatch = 16 << 20

var tooLarge = newFailure(CodeObjectTooLarge, "ctl: getbatch passes the batch byte limit")

// getBlobs answers getbatch: the data of each blob, in request order. A blob larger than maxSize, when set, is
// listed in Large with no data. A batch over maxBlobBatch fails as too large, so the caller splits it.
func (s *Server) getBlobs(ctx context.Context, names []string, maxSize int64) any {
	shas, bad := parseSHAs(names)
	if bad != nil {
		return *bad
	}
	gen := s.knownPresent.generation()
	blobs := make([][]byte, len(shas))
	var missing []gitpack.SHA
	var at []int
	r := blobReply{large: []int{}}
	may := s.fromCache(ctx, shas)
	for i, sha := range shas {
		if err := ctx.Err(); err != nil {
			return storeFail(err)
		}
		f, ok := s.openHeld(sha, may[i])
		if !ok {
			if h := s.history(); h != nil {
				if t, data, ok := h.Object(sha); ok && t == gitpack.Blob && gitpack.Hash(t, data) == sha {
					if !r.skip(i, int64(len(data)), maxSize) {
						if r.total > maxBlobBatch {
							return tooLarge
						}
						blobs[i] = data
					}
					continue
				}
			}
			missing, at = append(missing, sha), append(at, i)
			continue
		}
		if r.skip(i, f.N, maxSize) {
			f.Close()
			continue
		}
		if r.total > maxBlobBatch {
			f.Close()
			return tooLarge
		}
		blobs[i] = make([]byte, f.N)
		_, err := io.ReadFull(io.NewSectionReader(f.F, f.Off, f.N), blobs[i])
		f.Close()
		if err != nil {
			return internal(err)
		}
	}
	if err := ctx.Err(); err != nil {
		return storeFail(err)
	}
	if len(missing) > 0 {
		got, err := s.Store.Blobs(store.WithSizeRefusal(ctx), missing)
		if err != nil {
			return storeFail(err)
		}
		if len(got) != len(missing) {
			return newFailure(CodeStoreUnavailable, fmt.Sprintf("ctl: store answered %d of %d blobs", len(got), len(missing)))
		}
		for j, b := range got {
			if h := gitpack.Hash(gitpack.Blob, b); h != missing[j] {
				return newFailure(CodeStoreUnavailable, fmt.Sprintf("ctl: store answered %s for the blob %s", h, missing[j]))
			}
		}
		s.knownPresent.add(gen, missing...)
		_ = s.Cache.KeepVerified(missing, got)
		for j, i := range at {
			if !r.skip(i, int64(len(got[j])), maxSize) {
				blobs[i] = got[j]
			}
		}
	}
	if r.total > maxBlobBatch {
		return tooLarge
	}
	data := make([]string, len(blobs))
	for i, b := range blobs {
		data[i] = base64.StdEncoding.EncodeToString(b)
	}
	return datasAnswer{data, r.large}
}

type blobReply struct {
	total int64
	large []int
}

// skip records blob i of size n as large when it passes maxSize, and counts
// it toward the batch otherwise.
func (r *blobReply) skip(i int, n, maxSize int64) bool {
	if maxSize > 0 && n > maxSize {
		r.large = append(r.large, i)
		return true
	}
	r.total += n
	return false
}
