//go:build linux

package main

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"go.majorcontext.com/motte/internal/vfs/csi"
	"go.majorcontext.com/motte/internal/vfs/lower"
	"go.majorcontext.com/motte/internal/vfs/store"
	"go.majorcontext.com/motte/internal/vfs/transport"
)

func TestTheStartOfThePluginNeverServesBesideALiveProcessAndNeverServesHalfFollowed(t *testing.T) {
	t.Parallel()
	cant, broken := errors.New("no /proc/locks"), errors.New("the probe failed")
	refused := func(context.Context, *boundOwner) (bool, error) { return false, errors.New("refused") }
	for _, c := range []struct {
		name     string
		takeover bool
		canErr   error
		proof    *store.OwnerProof
		live     bool
		held     bool
		liveErr  error
		heldErr  error
		request  func(context.Context, *boundOwner) (bool, error)
		serves   bool
		follows  bool
		wantErr  string
	}{
		{name: "the flag is off", serves: true},
		{name: "a system that cannot follow starts cold on a free node", takeover: true, canErr: cant, serves: true},
		{name: "a system that cannot follow fails beside a live endpoint", takeover: true, canErr: cant, live: true, wantErr: "cannot follow"},
		{name: "no takeover server and a free node starts cold", takeover: true, serves: true},
		{name: "no takeover server beside a live endpoint fails", takeover: true, live: true, wantErr: "no takeover server"},
		{name: "no takeover server beside a held cache fails", takeover: true, held: true, wantErr: "no takeover server"},
		{name: "an endpoint probe that fails closes the start", takeover: true, liveErr: broken, wantErr: "probe failed"},
		{name: "a cache probe that fails closes the start", takeover: true, heldErr: broken, wantErr: "probe failed"},
		{name: "a refused takeover fails", takeover: true, proof: &store.OwnerProof{}, request: refused, wantErr: "refused"},
		{name: "a takeover that did not take fails", takeover: true, proof: &store.OwnerProof{}, request: func(context.Context, *boundOwner) (bool, error) { return false, nil }, wantErr: "ended before it handed over"},
		{name: "a taken takeover serves as the follower", takeover: true, proof: &store.OwnerProof{}, request: func(context.Context, *boundOwner) (bool, error) { return true, nil }, serves: true, follows: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			e := csiStartEnv{
				canFollow:    func() error { return c.canErr },
				prove:        func() *store.OwnerProof { return c.proof },
				endpointLive: func() (bool, error) { return c.live, c.liveErr },
				cacheHeld:    func() (bool, error) { return c.held, c.heldErr },
			}
			if !c.takeover {
				asked := func() { t.Error("the start asked the system with the flag off") }
				e = csiStartEnv{
					canFollow:    func() error { asked(); return nil },
					prove:        func() *store.OwnerProof { asked(); return nil },
					endpointLive: func() (bool, error) { asked(); return false, nil },
					cacheHeld:    func() (bool, error) { asked(); return false, nil },
				}
			}
			p := &csi.NodePlugin{}
			served := false
			err := startCSI(t.Context(), c.takeover, e, p, filepath.Join(t.TempDir(), "cache"), c.request, func(context.Context) error {
				served = true
				if (p.Follow != nil) != c.follows {
					t.Errorf("Serve ran with Follow %v, want %v", p.Follow != nil, c.follows)
				}
				return nil
			})
			if c.wantErr == "" && err != nil || c.wantErr != "" && (err == nil || !strings.Contains(err.Error(), c.wantErr)) {
				t.Fatalf("error %v, want %q", err, c.wantErr)
			}
			if served != c.serves || (err != nil && p.Follow != nil) {
				t.Fatalf("served %v, want %v; Follow after a failed start: %v", served, c.serves, p.Follow != nil)
			}
		})
	}
}

// The flags are refused before the start asks the system or any peer anything.
func TestATakeoverStartNeedsAnAbsoluteEndpointAndTheInTreeServer(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name, endpoint, handoff string
		takeover, intree        bool
		ok                      bool
	}{
		{"off needs nothing", "csi.sock", "h", false, false, true},
		{"a relative endpoint", "csi.sock", "/s/h", true, true, false},
		{"a relative handoff socket", "/csi/csi.sock", "h", true, true, false},
		{"no in-tree server", "/csi/csi.sock", "/s/h", true, false, false},
		{"all set", "/csi/csi.sock", "/s/h", true, true, true},
	} {
		if err := checkCSITakeoverFlags(c.takeover, c.intree, c.endpoint, c.handoff); (err == nil) != c.ok {
			t.Errorf("%s: %v", c.name, err)
		}
	}
}

// A process other than the one that the probe saw now answers at the handoff socket: the check on the request
// connection refuses it before HELLO, so the old side drains nothing.
func TestAPeerThatDoesNotOwnTheNodeCacheIsRefusedBeforeHELLO(t *testing.T) {
	t.Parallel()
	dir, err := os.MkdirTemp("", "hs")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	path := filepath.Join(dir, "h.sock")
	ln, err := net.ListenUnix("unixpacket", &net.UnixAddr{Name: path, Net: "unixpacket"})
	if err != nil {
		t.Fatal(err)
	}
	exports := make(chan struct{}, 1)
	srv := &lower.GroupServer{Hello: lower.NewGroupHello(), Export: func(context.Context, bool) (lower.GroupExport, error) {
		exports <- struct{}{}
		return nil, errors.New("not exported")
	}}
	go func() { _ = srv.Serve(t.Context(), ln) }()
	b := &boundOwner{}
	notOwner := func(string, func() (int, bool)) *store.OwnerProof { return nil }
	taken, err := lower.RequestGroupTakeover(t.Context(), path, lower.NewGroupHello(), nil, lower.WithGroupPeer(ownerCheck("c", notOwner, b)))
	if taken || !errors.Is(err, lower.ErrTakeoverFailed) || !strings.Contains(err.Error(), "does not own the node cache") {
		t.Fatalf("taken %v, error %v", taken, err)
	}
	select {
	case <-exports:
		t.Fatal("the old side began an export for a peer that does not own the node cache")
	default:
	}
}

type noLowers struct{ transport.Transport }

func (noLowers) ExportGroup(context.Context) (lower.GroupExport, error) {
	return nil, errors.New("none")
}
func (noLowers) AdoptGroup(context.Context, []byte, []lower.GroupItem, func(string) (transport.Workspace, error)) (lower.Adopted, map[string]transport.Attachment, error) {
	return nil, nil, errors.New("none")
}

// The start through the real guards: a live plugin that serves a socket and holds the cache, and no takeover server.
func TestAStartBesideALivePluginWithoutATakeoverServerFailsAndLeavesItServing(t *testing.T) {
	t.Parallel()
	dir, err := os.MkdirTemp("", "st")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	cacheDir, endpoint, handoff := filepath.Join(dir, "cache"), filepath.Join(dir, "csi.sock"), filepath.Join(dir, "h.sock")
	release, err := store.HoldNodeCache(cacheDir)
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("unix", endpoint)
	if err != nil {
		t.Fatal(err)
	}
	e := csiStartEnv{
		canFollow: func() error { return nil },
		prove: func() *store.OwnerProof {
			return store.ProveOwner(cacheDir, func() (int, bool) { return probeTakeover(t.Context(), handoff) })
		},
		endpointLive: func() (bool, error) { return csi.EndpointLive(endpoint) },
		cacheHeld:    func() (bool, error) { return store.NodeCacheHeld(cacheDir) },
	}
	serve := func(context.Context) error { t.Error("the start served beside a live plugin"); return nil }
	if err := startCSI(t.Context(), true, e, &csi.NodePlugin{}, cacheDir, nil, serve); err == nil || !strings.Contains(err.Error(), "no takeover server") {
		t.Fatalf("the start beside a live plugin gave %v", err)
	}
	if held, _ := store.NodeCacheHeld(cacheDir); !held {
		t.Fatal("the failed start released the cache of the live plugin")
	}
	if live, err := csi.EndpointLive(endpoint); !live || err != nil {
		t.Fatalf("the failed start left the endpoint dead: %v, %v", live, err)
	}
	release()
	_ = ln.Close()
	served := false
	if err := startCSI(t.Context(), true, e, &csi.NodePlugin{}, cacheDir, nil, func(context.Context) error { served = true; return nil }); err != nil || !served {
		t.Fatalf("after the live plugin ended: served %v, error %v", served, err)
	}
}

// A real request that the old side refuses leaves no Follow, no scratch directory and no hold.
func TestARefusedRealRequestLeavesNoFollowNoScratchAndNoHold(t *testing.T) {
	t.Parallel()
	dir, err := os.MkdirTemp("", "rf")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	cacheDir, handoff := filepath.Join(dir, "cache"), filepath.Join(dir, "h.sock")
	ln, err := net.ListenUnix("unixpacket", &net.UnixAddr{Name: handoff, Net: "unixpacket"})
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = (&lower.GroupServer{Hello: lower.NewHello(), Export: nil}).Serve(t.Context(), ln) }()
	p := &csi.NodePlugin{Transport: noLowers{}, StateDir: dir}
	fakeProof := func(string, func() (int, bool)) *store.OwnerProof { return &store.OwnerProof{} }
	e := csiStartEnv{
		canFollow: func() error { return nil }, prove: func() *store.OwnerProof { return &store.OwnerProof{} },
		endpointLive: func() (bool, error) { return false, nil }, cacheHeld: func() (bool, error) { return false, nil },
	}
	request := func(ctx context.Context, b *boundOwner) (bool, error) {
		return p.RequestTakeover(ctx, handoff, filepath.Join(dir, "csi.sock"), p.NewRebuilder(), lower.WithGroupPeer(ownerCheck(cacheDir, fakeProof, b)))
	}
	err = startCSI(t.Context(), true, e, p, cacheDir, request, func(context.Context) error { t.Error("served after a refusal"); return nil })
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
