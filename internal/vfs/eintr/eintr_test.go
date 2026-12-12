package eintr_test

import (
	"testing"

	"golang.org/x/sys/unix"

	"go.majorcontext.com/motte/internal/vfs/eintr"
)

func TestACallThatASignalInterruptedRunsAgainAndAnotherErrorEndsIt(t *testing.T) {
	t.Parallel()
	calls := 0
	n, err := eintr.Value(func() (int, error) {
		calls++
		if calls < 3 {
			return -1, unix.EINTR
		}
		return 7, nil
	})
	if n != 7 || err != nil || calls != 3 {
		t.Fatalf("Value gave %d, %v after %d calls, want 7, nil after 3", n, err, calls)
	}
	calls = 0
	if err := eintr.Do(func() error { calls++; return unix.EBUSY }); err != unix.EBUSY || calls != 1 {
		t.Fatalf("Do gave %v after %d calls, want EBUSY after 1", err, calls)
	}
	calls = 0
	if err := eintr.Do(func() error {
		calls++
		if calls < 3 {
			return unix.EINTR
		}
		return unix.EBUSY
	}); err != unix.EBUSY || calls != 3 {
		t.Fatalf("Do gave %v after %d calls, want EBUSY after 3", err, calls)
	}
}
