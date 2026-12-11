//go:build linux

package lower

import (
	"context"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/hanwen/go-fuse/v2/fuse"

	"go.majorcontext.com/motte/internal/gitpack"
)

type blockedBlobs struct {
	bodies
	entered chan struct{}
	once    *sync.Once
	fail    error
}

func (s blockedBlobs) Blobs(ctx context.Context, _ []gitpack.SHA) ([][]byte, error) {
	if s.fail != nil {
		return nil, s.fail
	}
	s.once.Do(func() { close(s.entered) })
	<-ctx.Done()
	return nil, ctx.Err()
}

func openWhileBlobRead(t *testing.T, fail error, interrupt bool) fuse.Status {
	t.Helper()
	rt := newRawTree(t)
	b := newRawFS(rt.open(t, ""), time.Hour, nil)
	s := &side{name: "raw", fs: b, ids: map[string]uint64{"": 1}}
	s.walk(t, []string{"README"})
	bs := blockedBlobs{bodies: rt.cache.Store.(bodies), entered: make(chan struct{}), once: new(sync.Once), fail: fail}
	rt.cache.Store = bs
	cancel := make(chan struct{})
	done := make(chan fuse.Status, 1)
	go func() {
		var out fuse.OpenOut
		done <- b.Open(cancel, &fuse.OpenIn{InHeader: hdr(s.ids["README"])}, &out)
	}()
	if interrupt {
		<-bs.entered
		close(cancel)
	}
	return <-done
}

func TestAnInterruptedColdOpenAnswersEINTR(t *testing.T) {
	t.Parallel()
	if st := openWhileBlobRead(t, nil, true); st != fuse.Status(syscall.EINTR) {
		t.Errorf("Open interrupted by the kernel = %v, want EINTR", st)
	}
}

func TestACanceledStoreReadWithoutAnInterruptAnswersEIO(t *testing.T) {
	t.Parallel()
	if st := openWhileBlobRead(t, context.Canceled, false); st != fuse.Status(syscall.EIO) {
		t.Errorf("Open whose store was canceled = %v, want EIO", st)
	}
}
