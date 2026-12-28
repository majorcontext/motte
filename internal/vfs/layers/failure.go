package layers

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"syscall"

	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/layerpack"
)

var (
	errInputsChanged = errors.New("the input files changed during the pack")
	errInputsRead    = errors.New("the input files cannot be read after the pack")
)

// inputsReadError marks a failed read of the input files after the pack and keeps the text of its error, which is the
// answer of layerstate.
type inputsReadError struct{ error }

func (e *inputsReadError) Unwrap() error        { return e.error }
func (e *inputsReadError) Is(target error) bool { return target == errInputsRead }

var classes = []struct {
	err   error
	class string
}{
	{errInputsChanged, "inputs_changed"},
	{errInputsRead, "inputs_unreadable"},
	{context.Canceled, "canceled"},
	{context.DeadlineExceeded, "timeout"},
	{layerpack.ErrChanged, "file_changed"},
	{layerpack.ErrUnsupported, "unsupported"},
	{layerpack.ErrTooLarge, "too_large"},
	{layerpack.ErrEmpty, "empty"},
}

// failure returns the class and a text of the error of a pack for the log and the span. The text of the error itself
// can hold a path of the user or a text of the server, so only a fixed text, a known wire code, the text of an errno
// or a Go type goes out.
func failure(err error) (class, text string) {
	var no syscall.Errno
	if errors.As(err, &no) {
		text = no.Error()
	} else if errors.Is(err, fs.ErrNotExist) {
		text = fs.ErrNotExist.Error()
	}
	for _, c := range classes {
		if errors.Is(err, c.err) {
			if text != "" {
				return c.class, c.err.Error() + ": " + text
			}
			return c.class, c.err.Error()
		}
	}
	var ce *client.Error
	if errors.As(err, &ce) {
		// The client gives the error of a code that it knows a cause of its own. The text of any other code is free.
		if cause := errors.Unwrap(ce); ce.Code == "" || cause == nil || errors.Is(cause, client.ErrUnexpected) {
			return "other", fmt.Sprintf("the store answered %d", ce.Status)
		}
		return string(ce.Code), fmt.Sprintf("the store answered %d %s", ce.Status, ce.Code)
	}
	if text != "" {
		return "io", text
	}
	for u := errors.Unwrap(err); u != nil; u = errors.Unwrap(err) {
		err = u
	}
	return "other", fmt.Sprintf("%T", err)
}
