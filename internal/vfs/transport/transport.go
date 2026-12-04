// Package transport is the seam between the workspace host and the way that the kernel reaches a workspace. The host
// owns the interface; an implementation serves one workspace and shows its merged view to the processes of the host.
package transport

import (
	"context"
	"errors"
	"fmt"

	"github.com/majorcontext/motte/internal/clock"
	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/vfs/ctl"
	"github.com/majorcontext/motte/internal/vfs/store"
	"github.com/majorcontext/motte/internal/vfs/tel"
	volattr "github.com/majorcontext/motte/volume"
)

// Transport attaches a workspace.
type Transport interface {
	Attach(ctx context.Context, w Workspace) (Attachment, error)
}

// Attachment is one attached workspace. It answers the control protocol.
type Attachment interface {
	ctl.Workspace
	// Path is the directory that shows the merged view. It is empty for a transport that serves no kernel.
	Path() string
	// Barrier returns when every write that returned to its caller before the call shows in Dirty.
	Barrier(ctx context.Context) error
	// Detach unmounts, flushes and releases the state. A second call returns nil.
	Detach(ctx context.Context) error
}

// Workspace is what the host gives a transport to attach one workspace.
type Workspace struct {
	// Cache is the node cache. It holds the store that answers for the base commit. The host owns it.
	Cache *store.Cache
	Base  gitpack.SHA
	// StateDir is the directory that the transport owns for this workspace. It is durable across attachments.
	StateDir string
	// Target is the directory where a kernel transport mounts the merged view.
	Target    string
	UID, GID  uint32
	Telemetry tel.Telemetry
	Clock     clock.Clock
	// LayerEnv names the layers that a kernel transport mounts below the view. Nil means none.
	LayerEnv *volattr.LayerEnv
	// Packs receives the service that packs the declared layers of the view. Nil means the host serves none.
	Packs func(ctl.LayerPacker)
}

// Reclaimer is the part of a transport whose state outlives the process that attached it.
type Reclaimer interface {
	// Release unmounts what a process that died left for w, without deleting state. It reports false when the
	// transport holds no state for w.
	Release(ctx context.Context, w Workspace) (held bool, err error)
	// Remove deletes the state of w. The workspace must be released.
	Remove(ctx context.Context, w Workspace) error
}

// The kinds of failure that a host tells apart. Any other error is an internal failure.
var (
	ErrInvalid      = errors.New("invalid workspace")
	ErrPrecondition = errors.New("workspace precondition failed")
	// ErrUnavailable means that the state is kept and a retry can succeed.
	ErrUnavailable = errors.New("workspace unavailable")
	ErrDenied      = errors.New("workspace refused")
)

type kindError struct {
	kind error
	msg  string
}

func (e *kindError) Error() string { return e.msg }
func (e *kindError) Unwrap() error { return e.kind }

// Wrap returns an error with the text of format that errors.Is matches to kind.
func Wrap(kind error, format string, a ...any) error {
	return &kindError{kind: kind, msg: fmt.Sprintf(format, a...)}
}
