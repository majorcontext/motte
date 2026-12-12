//go:build linux

package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"go.majorcontext.com/motte/internal/vfs/csi"
	"go.majorcontext.com/motte/internal/vfs/lower"
	"go.majorcontext.com/motte/internal/vfs/store"
	"go.majorcontext.com/motte/internal/vfs/transport"
)

type emptyTransport struct{ transport.Transport }

type emptyExport struct{}

func (emptyExport) Meta() []byte             { return nil }
func (emptyExport) Items() []lower.GroupItem { return nil }
func (emptyExport) Rollback() error          { return nil }
func (emptyExport) Done() error              { return nil }

type nopAdopted struct{}

func (nopAdopted) Start()         {}
func (nopAdopted) Abandon() error { return nil }

func (emptyTransport) ExportGroup(context.Context) (lower.GroupExport, error) {
	return emptyExport{}, nil
}

func (emptyTransport) AdoptGroup(context.Context, []byte, []lower.GroupItem, func(string) (transport.Workspace, error)) (lower.Adopted, map[string]transport.Attachment, error) {
	return nopAdopted{}, nil, nil
}

func quietPlugin(dir string) *csi.NodePlugin {
	return &csi.NodePlugin{DriverName: "d", NodeID: "n", StateDir: dir, Transport: emptyTransport{}, Logger: slog.New(slog.DiscardHandler),
		UID: uint32(os.Getuid()), GID: uint32(os.Getgid()), AllowedNamespaces: []string{"ns"}}
}

func TestTheHandoffNameIsPublishedByAColdStartAtOnceAndByAFollowerOnlyAfterTheOldProcessExited(t *testing.T) {
	t.Parallel()
	dir := shortDir(t)
	endpoint, handoff := filepath.Join(dir, "csi.sock"), filepath.Join(dir, "h.sock")
	probe := func() bool { _, ok := probeTakeover(t.Context(), handoff); return ok }
	refused := func() bool {
		c, err := net.DialUnix("unixpacket", nil, &net.UnixAddr{Name: handoff, Net: "unixpacket"})
		if err == nil {
			_ = c.Close()
		}
		return errors.Is(err, syscall.ECONNREFUSED)
	}

	ctx1, stop1 := context.WithCancel(t.Context())
	defer stop1()
	p1 := quietPlugin(dir)
	h1, err := newCSIHandoff(handoff, p1.TakeoverServer(nil), stop1)
	if err != nil {
		t.Fatal(err)
	}
	listening := make(chan struct{})
	p1.Bound = func() error { defer close(listening); return h1.bound(ctx1) }
	ended1 := make(chan error, 1)
	go func() { ended1 <- p1.Serve(ctx1, endpoint) }()
	<-listening
	if !probe() {
		t.Fatal("a cold start does not answer at the handoff name once it holds the endpoint")
	}

	ctx2, stop2 := context.WithCancel(t.Context())
	defer stop2()
	p2 := quietPlugin(dir)
	scratch, err := store.NewFollowerScratch(filepath.Join(dir, "cache"))
	if err != nil {
		t.Fatal(err)
	}
	oldExited := make(chan struct{})
	p2.Follow = &csi.Follow{Scratch: scratch, Report: func(string, time.Duration, error) {}, Exited: func(c context.Context) error {
		select {
		case <-oldExited:
			return nil
		case <-c.Done():
			return c.Err()
		}
	}}
	h2, err := newCSIHandoff(handoff, p2.TakeoverServer(nil), stop2)
	if err != nil {
		t.Fatal(err)
	}
	published := make(chan struct{})
	h2.sweep = func() { close(published) }
	h2.exited = p2.Follow.Exited
	taken, err := p2.RequestTakeover(ctx2, handoff, endpoint, p2.NewRebuilder())
	if err != nil || !taken {
		t.Fatalf("taken %v, error %v", taken, err)
	}
	if err := <-ended1; err != nil {
		t.Fatalf("the old plugin ended with %v after the takeover", err)
	}
	if !refused() {
		t.Fatal("the old plugin still accepts at its handoff name after GO")
	}
	if _, err := os.Lstat(handoff); err != nil {
		t.Fatalf("the old plugin removed its handoff name: %v", err)
	}
	defer h1.stop()
	cacheDir := filepath.Join(dir, "cache")
	third := csiStartEnv{
		canFollow: func() error { return nil },
		prove: func() *store.OwnerProof {
			return store.ProveOwner(cacheDir, func() (int, bool) { return probeTakeover(t.Context(), handoff) })
		},
		endpointLive: func() (bool, error) { return csi.EndpointLive(endpoint) },
		cacheHeld:    func() (bool, error) { return store.NodeCacheHeld(cacheDir) },
	}
	err = startCSI(t.Context(), true, third, quietPlugin(dir), cacheDir, nil, func(context.Context) error {
		t.Error("a third start served between GO and the exit of the old process")
		return nil
	})
	if err == nil || !strings.Contains(err.Error(), "no takeover server") {
		t.Fatalf("a third start between GO and the exit of the old process gave %v, want the refusal of a node without a takeover server", err)
	}
	listening2 := make(chan struct{})
	p2.Bound = func() error { defer close(listening2); return h2.bound(ctx2) }
	ended2 := make(chan error, 1)
	go func() { ended2 <- p2.Serve(ctx2, endpoint) }()
	<-listening2
	if !refused() {
		t.Fatal("the follower accepts at the handoff name before the old process exited")
	}
	close(oldExited)
	<-published
	if !probe() {
		t.Fatal("the follower does not answer at the handoff name after the old process exited")
	}
	stop2()
	if err := <-ended2; err != nil {
		t.Fatalf("the follower ended with %v", err)
	}
	h2.stop()
	if !refused() {
		t.Fatal("a plugin that ended still accepts at the handoff name")
	}
}
