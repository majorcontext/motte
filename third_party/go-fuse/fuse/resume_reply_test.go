//go:build linux && (amd64 || arm64)

package fuse

import (
	"syscall"
	"testing"
)

func TestOnlyAnInterruptReplyMayFindItsRequestRetired(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		op   uint32
		err  error
		want replyOutcome
	}{
		{_OP_INTERRUPT, syscall.ENOENT, failRetired},
		{_OP_READ, syscall.ENOENT, failUnclean},
		{_OP_INTERRUPT, syscall.EPIPE, failUnclean},
		{_OP_READ, syscall.ENODEV, failDisconnected},
		{_OP_INTERRUPT, syscall.ENODEV, failDisconnected},
	} {
		if got := replyFailure(c.op, c.err); got != c.want {
			t.Errorf("replyFailure(%d, %v) = %d, want %d", c.op, c.err, got, c.want)
		}
	}
}
