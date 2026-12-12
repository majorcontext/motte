package ctl

import (
	"errors"
	"net"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
)

type failingListener struct {
	net.Listener
	order  *[]string
	closed chan struct{}
}

func (l failingListener) Accept() (net.Conn, error) { return nil, errors.New("too many open files") }
func (l failingListener) Close() error {
	*l.order = append(*l.order, "close")
	close(l.closed)
	return nil
}

func TestAServeThatFailsToAcceptRunsBeforeCloseBeforeItClosesTheListener(t *testing.T) {
	t.Parallel()
	var order []string
	closed := make(chan struct{})
	srv := &Server{BeforeClose: func() { order = append(order, "before") }}
	if err := srv.Serve(t.Context(), failingListener{order: &order, closed: closed}); err == nil {
		t.Fatal("a failed accept ended Serve with no error")
	}
	<-closed
	if !slices.Equal(order, []string{"before", "close"}) {
		t.Fatalf("order %v, want before then close", order)
	}
}

func TestAFreezeThatLandsDuringRebindsAnswersBusyAndNeverClaimLost(t *testing.T) {
	t.Parallel()
	ep := NewEpoch(1)
	s := &Server{Epoch: ep}
	var frozen atomic.Bool
	var wg sync.WaitGroup
	bad := make(chan string, 64)
	for range 8 {
		wg.Go(func() {
			for range 2000 {
				after := frozen.Load()
				f, refused := s.rebind(request{Epoch: 2}).(failure)
				switch {
				case !refused && after:
					report(bad, "accepted after the freeze")
				case refused && f.Code != CodeBusy:
					report(bad, string(f.Code))
				}
			}
		})
	}
	for ep.Load() != 2 {
		runtime.Gosched()
	}
	ep.Freeze()
	frozen.Store(true)
	wg.Wait()
	close(bad)
	for b := range bad {
		t.Errorf("a rebind answered %q while the epoch was frozen", b)
	}
	if ep.Load() != 2 {
		t.Fatalf("the epoch moved to %d", ep.Load())
	}
}

func report(c chan string, s string) {
	select {
	case c <- s:
	default:
	}
}
