package gitpack

import (
	"bytes"
	"context"
	"errors"
	"testing"
)

func TestScanWithinStopsAtTheContextAndAtTheInflatedLimit(t *testing.T) {
	t.Parallel()
	pack, _, _ := Build([]Object{{Blob, bytes.Repeat([]byte("z"), 1<<20)}})
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := ScanWithin(canceled, pack, 1<<30); !errors.Is(err, context.Canceled) {
		t.Errorf("ScanWithin with a canceled context = %v, want context.Canceled", err)
	}
	if _, err := ScanWithin(context.Background(), pack, 1<<10); !errors.Is(err, ErrTooLarge) {
		t.Errorf("ScanWithin of 1 MiB under a limit of 1 KiB = %v, want ErrTooLarge", err)
	}
	if spans, err := ScanWithin(context.Background(), pack, 1<<20); err != nil || len(spans) != 1 {
		t.Errorf("ScanWithin at the exact size = %d spans, %v, want 1 span", len(spans), err)
	}
}
