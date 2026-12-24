// Motte patch. This file is not part of upstream go-fuse; see resume_linux.go.

package fuse

import (
	"errors"
	"sync"
)

var (
	// ErrQuiesced is the result of ServeFD after a successful Quiesce.
	ErrQuiesced = errors.New("fuse: server quiesced")
	// ErrUnclean means that a reply write failed or a request ended without
	// an outcome, so a request can stay unanswered in the kernel; the
	// descriptor must not be handed on.
	ErrUnclean = errors.New("fuse: server is unclean")
	// ErrBlockingFD means that the descriptor is not non-blocking, so a reader
	// could not be stopped.
	ErrBlockingFD = errors.New("fuse: descriptor must be non-blocking and pollable")
	// ErrUnsupportedOption means that a MountOptions field has no effect on a
	// resumable server and is refused instead of ignored.
	ErrUnsupportedOption = errors.New("fuse: option not supported by a resumable server")
	// ErrInitConsumed means that the kernel FUSE_INIT request was read and
	// cannot be read again; the caller must abort or unmount the connection.
	ErrInitConsumed = errors.New("fuse: FUSE_INIT was read from the descriptor")
	// ErrDisconnected means that the kernel ended the connection.
	ErrDisconnected = errors.New("fuse: connection ended")
)

// Profile is what a later process needs to serve a connection whose FUSE_INIT
// exchange already happened.
type Profile struct {
	// KernelRequest is the FUSE_INIT request as the kernel sent it, header included.
	KernelRequest []byte
	// Reply is the fuse_init_out body that the server sent, without the header.
	Reply []byte
	// MaxWrite and PageSize are the values that the reply depends on.
	MaxWrite int
	PageSize int
}

type resumeState int

const (
	rsNew resumeState = iota
	rsRunning
	rsDraining
	rsParked
	rsQuiesced
	rsDead
)

type resumeCtl struct {
	mu             sync.Mutex
	cond           *sync.Cond
	state          resumeState
	starting       bool
	readFD         int
	readers        []int
	inflight       int
	quiesceWaiters int
	makePipe       func([]int) error
	cause          error
	profile        Profile
	done           chan struct{}
}
