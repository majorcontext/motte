package nodeid

import (
	"os"
	"testing"

	"golang.org/x/sys/unix"
)

func TestReserveRetriesAnInterruptedFallocate(t *testing.T) {
	calls, prev := 0, fallocate
	fallocate = func(int, uint32, int64, int64) error {
		if calls++; calls == 1 {
			return unix.EINTR
		}
		return nil
	}
	t.Cleanup(func() { fallocate = prev })
	if err := reserve(os.Stdin, 4096); err != nil || calls != 2 {
		t.Fatalf("reserve = %v after %d calls, want nil after 2", err, calls)
	}
}
