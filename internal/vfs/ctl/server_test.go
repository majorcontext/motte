package ctl

import (
	"errors"
	"net"
	"slices"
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
