//go:build linux && (amd64 || arm64)

package fuse

import (
	"context"
	"errors"
	"io"
	"log"
	"runtime"
	"testing"

	"golang.org/x/sys/unix"
)

func TestADrainThatCannotWatchTheConnectionLeavesTheServerServing(t *testing.T) {
	t.Parallel()
	p, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_SEQPACKET|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(p[0])
	unix.SetNonblock(p[1], true)
	ms, err := newServerOn(NewDefaultRawFileSystem(), p[1], nil)
	if err != nil {
		t.Fatal(err)
	}
	boom := errors.New("no descriptors")
	ms.resume.state, ms.resume.makePipe = rsRunning, func([]int) error { return boom }
	if _, err := ms.Quiesce(context.Background()); !errors.Is(err, boom) || ms.resume.state != rsRunning {
		t.Fatalf("a drain without a watcher gave %v in state %d, want the error and a running server", err, ms.resume.state)
	}
}

type pausedWriter struct{ entered, release chan struct{} }

func (w pausedWriter) Write(p []byte) (int, error) {
	close(w.entered)
	<-w.release
	return len(p), nil
}

func serveShortFrame(t *testing.T, w io.Writer) (*Server, chan error) {
	t.Helper()
	p, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_SEQPACKET|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { unix.Close(p[0]) })
	unix.SetNonblock(p[1], true)
	ms, err := newServerOn(NewDefaultRawFileSystem(), p[1], &MountOptions{Logger: log.New(w, "", 0)})
	if err != nil {
		t.Fatal(err)
	}
	ms.finishNew(p[1])
	served := make(chan error, 1)
	go func() { served <- ms.ServeFD() }()
	if _, err := unix.Write(p[0], make([]byte, 20)); err != nil {
		t.Fatal(err)
	}
	return ms, served
}

type exitWriter struct{}

func (exitWriter) Write([]byte) (int, error) {
	runtime.Goexit()
	return 0, nil
}

func TestOnlyAReaderWithAnOutcomeLeavesTheServerClean(t *testing.T) {
	t.Parallel()
	_, served := serveShortFrame(t, exitWriter{})
	if err := <-served; !errors.Is(err, ErrUnclean) {
		t.Fatalf("ServeFD after a reader exited gave %v, want ErrUnclean", err)
	}
}

func TestADrainDoesNotOvertakeAReadErrorThatIsNotRecordedYet(t *testing.T) {
	t.Parallel()
	w := pausedWriter{make(chan struct{}), make(chan struct{})}
	ms, _ := serveShortFrame(t, w)
	<-w.entered
	drained := make(chan error, 1)
	go func() {
		_, err := ms.Quiesce(context.Background())
		drained <- err
	}()
	for st := rsRunning; st == rsRunning; runtime.Gosched() {
		ms.resume.mu.Lock()
		st = ms.resume.state
		ms.resume.mu.Unlock()
	}
	close(w.release)
	if err := <-drained; !errors.Is(err, errShortFrame) {
		t.Fatalf("a drain during a fatal read gave %v, want the error of the read", err)
	}
}
