package ctl

import (
	"bytes"
	"errors"
	"io"
	"testing"
)

func TestReadSpanFailsWhenTheFileEndsInsideTheSpan(t *testing.T) {
	t.Parallel()
	if _, err := readSpan(bytes.NewReader([]byte("0123456789")), 4, 50); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Errorf("readSpan of a cut file = %v, want io.ErrUnexpectedEOF", err)
	}
}
