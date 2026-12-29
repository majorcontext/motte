package ctl

import (
	"errors"
	"fmt"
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

func TestARebindAsksForItsGrantOnlyWhenItWouldMoveTheEpoch(t *testing.T) {
	t.Parallel()
	var asked []string
	s := &Server{Epoch: NewEpoch(2), AllowRebind: func(grant string, epoch uint64) error {
		asked = append(asked, fmt.Sprint(grant, epoch))
		if grant != "good" {
			return errors.New("refused")
		}
		return nil
	}}
	for _, c := range []struct {
		rq    request
		code  Code
		epoch uint64
	}{
		{request{Epoch: 2}, "", 2},
		{request{Epoch: 1}, CodeClaimLost, 2},
		{request{Epoch: 3}, CodeForbidden, 2},
		{request{Epoch: 3, Grant: "bad"}, CodeForbidden, 2},
		{request{Epoch: 3, Grant: "good"}, "", 3},
		{request{Epoch: 3, Grant: "expired"}, "", 3},
	} {
		f, _ := s.rebind(c.rq).(failure)
		if f.Code != c.code || s.Epoch.Load() != c.epoch {
			t.Errorf("%+v answers %q at epoch %d, want %q at %d", c.rq, f.Code, s.Epoch.Load(), c.code, c.epoch)
		}
	}
	if want := []string{"3", "bad3", "good3"}; !slices.Equal(asked, want) {
		t.Errorf("asked for %q, want %q", asked, want)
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
