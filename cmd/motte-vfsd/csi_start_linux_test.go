//go:build linux && (amd64 || arm64)

package main

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/sys/unix"

	"go.majorcontext.com/motte/internal/vfs/csi"
	"go.majorcontext.com/motte/internal/vfs/lower"
	"go.majorcontext.com/motte/internal/vfs/store"
	"go.majorcontext.com/motte/internal/vfs/transport"
)

func serveGroup(t *testing.T, srv *lower.GroupServer, path string) {
	t.Helper()
	ln, err := net.ListenUnix("unixpacket", &net.UnixAddr{Name: path, Net: "unixpacket"})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { _ = srv.Serve(ctx, ln); close(done) }()
	t.Cleanup(func() { cancel(); _ = ln.Close(); <-done })
}

func TestAPeerThatDoesNotOwnTheNodeCacheIsRefusedBeforeHELLO(t *testing.T) {
	t.Parallel()
	dir := shortDir(t)
	path := filepath.Join(dir, "h.sock")
	exports := make(chan bool, 2)
	serveGroup(t, &lower.GroupServer{Hello: lower.NewGroupHello(), Export: func(_ context.Context, listeners bool) (lower.GroupExport, error) {
		exports <- listeners
		return nil, errors.New("not exported")
	}}, path)
	b := &boundOwner{}
	taken, err := lower.RequestGroupTakeover(t.Context(), path, lower.NewGroupHello(), nil, lower.WithGroupPeer(ownerCheck(filepath.Join(dir, "cache"), store.ProveOwnerOf, b)))
	if taken || !errors.Is(err, lower.ErrTakeoverFailed) || !strings.Contains(err.Error(), "does not own the node cache") {
		t.Fatalf("taken %v, error %v", taken, err)
	}
	hello := lower.NewGroupHello()
	hello.Listener = true
	raw, _ := json.Marshal(hello)
	c, err := net.DialUnix("unixpacket", nil, &net.UnixAddr{Name: path, Net: "unixpacket"})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := c.Write(raw); err != nil {
		t.Fatal(err)
	}
	if listeners := <-exports; !listeners {
		t.Fatal("the old side exported for a peer that does not own the node cache, before the next peer")
	}
}

type noLowers struct{ transport.Transport }

func (noLowers) ExportGroup(context.Context) (lower.GroupExport, error) {
	return nil, errors.New("none")
}
func (noLowers) AdoptGroup(context.Context, []byte, []lower.GroupItem, func(string) (transport.Workspace, error)) (lower.Adopted, map[string]transport.Attachment, error) {
	return nil, nil, errors.New("none")
}

func TestARefusedRealRequestLeavesNoFollowNoScratchAndNoHold(t *testing.T) {
	t.Parallel()
	dir := shortDir(t)
	cacheDir, handoff := filepath.Join(dir, "cache"), filepath.Join(dir, "h.sock")
	serveGroup(t, &lower.GroupServer{Hello: lower.NewHello()}, handoff)
	p := &csi.NodePlugin{Transport: noLowers{}, StateDir: dir}
	fakeProof := func(_ string, _, pidfd int) *store.OwnerProof {
		if pidfd >= 0 {
			_ = unix.Close(pidfd)
		}
		return &store.OwnerProof{}
	}
	e := csiStartEnv{
		canFollow: func() error { return nil }, prove: func() *store.OwnerProof { return &store.OwnerProof{} },
		endpointLive: func() (bool, error) { return false, nil }, cacheHeld: func() (bool, error) { return false, nil },
	}
	request := func(ctx context.Context, b *boundOwner) (bool, error) {
		return p.RequestTakeover(ctx, handoff, filepath.Join(dir, "csi.sock"), p.NewRebuilder(), lower.WithGroupPeer(ownerCheck(cacheDir, fakeProof, b)))
	}
	err := startCSI(t.Context(), true, e, p, cacheDir, request, func(context.Context, int) error { t.Error("served after a refusal"); return nil })
	if err == nil || p.Follow != nil {
		t.Fatalf("error %v, Follow %v", err, p.Follow)
	}
	if !strings.Contains(err.Error(), "refused the takeover") {
		t.Fatalf("the request failed for another reason: %v", err)
	}
	left, _ := os.ReadDir(dir)
	for _, e := range left {
		if e.Name() != "h.sock" {
			t.Fatalf("the refusal left %s", e.Name())
		}
	}
	if release, err := store.HoldNodeCache(cacheDir); err != nil {
		t.Fatalf("the refusal left a hold: %v", err)
	} else {
		release()
	}
}

func TestTheOwnerCheckProvesTheProcessWithTheHandleOfTheConnection(t *testing.T) {
	t.Parallel()
	var gotPID, gotFD int
	prove := func(_ string, pid, pidfd int) *store.OwnerProof { gotPID, gotFD = pid, pidfd; return nil }
	if err := ownerCheck("c", prove, &boundOwner{})(lower.GroupPeer{PID: 41, PidFD: 42}); err == nil || gotPID != 41 || gotFD != 42 {
		t.Fatalf("error %v, proved pid %d with handle %d", err, gotPID, gotFD)
	}
}
