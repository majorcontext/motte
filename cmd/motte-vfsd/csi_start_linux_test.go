//go:build linux

package main

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"go.majorcontext.com/motte/internal/vfs/csi"
	"go.majorcontext.com/motte/internal/vfs/store"
)

func TestTheStartOfThePluginNeverServesBesideALiveProcessAndNeverServesHalfFollowed(t *testing.T) {
	t.Parallel()
	cant := errors.New("no /proc/locks")
	for _, c := range []struct {
		name     string
		takeover bool
		canErr   error
		proof    *store.OwnerProof
		live     bool
		held     bool
		request  func(context.Context) (bool, error)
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
		{name: "a refused takeover fails", takeover: true, proof: &store.OwnerProof{}, request: func(context.Context) (bool, error) { return false, errors.New("refused") }, wantErr: "refused"},
		{name: "a takeover that did not take fails", takeover: true, proof: &store.OwnerProof{}, request: func(context.Context) (bool, error) { return false, nil }, wantErr: "ended before it handed over"},
		{name: "a taken takeover serves as the follower", takeover: true, proof: &store.OwnerProof{}, request: func(context.Context) (bool, error) { return true, nil }, serves: true, follows: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			asked := func(string) { t.Helper(); t.Error("the start asked the system with the flag off") }
			e := csiStartEnv{
				canFollow:    func() error { return c.canErr },
				prove:        func() *store.OwnerProof { return c.proof },
				endpointLive: func() (bool, error) { return c.live, nil },
				cacheHeld:    func() (bool, error) { return c.held, nil },
			}
			if !c.takeover {
				e = csiStartEnv{
					canFollow:    func() error { asked("canFollow"); return nil },
					prove:        func() *store.OwnerProof { asked("prove"); return nil },
					endpointLive: func() (bool, error) { asked("endpoint"); return false, nil },
					cacheHeld:    func() (bool, error) { asked("cache"); return false, nil },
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
