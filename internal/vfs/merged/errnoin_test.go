package merged

import (
	"context"
	"errors"
	"syscall"
	"testing"
)

func TestAnInterruptedBaseReadAnswersEINTRAndAShutdownCancelDoesNot(t *testing.T) {
	t.Parallel()
	live, canceled := t.Context(), func() context.Context { c, stop := context.WithCancel(context.Background()); stop(); return c }()
	if err := errnoIn(canceled, context.Canceled); !errors.Is(err, syscall.EINTR) {
		t.Errorf("canceled request = %v, want EINTR", err)
	}
	if err := errnoIn(live, context.Canceled); !errors.Is(err, syscall.EIO) {
		t.Errorf("live request with a canceled store = %v, want EIO", err)
	}
}
