package metatest

import (
	"errors"
	"testing"
	"time"

	"github.com/majorcontext/motte/meta"
)

// Pause arms one pause for the next call of method on the store of the same newStore call. That call stops after its
// unit began and before the first statement that reads or writes a row of the repo, and reached closes when it has
// stopped. The unit holds no lock that DeleteRepo needs while it is stopped. release lets it go on.
type Pause func(method string) (reached <-chan struct{}, release func())

// InterleavedMethods are the methods that RunInterleaving pauses.
var InterleavedMethods = []string{"Claim", "SwapManifest", "UpdateRef", "AcquireLandLease"}

// RunInterleaving runs the case a fenced write that began before DeleteRepo fails when it commits after it: for each
// of InterleavedMethods it pauses the write, commits DeleteRepo on the same store, lets the write go on, and requires
// ErrRepoDeleted and no change of a row.
func RunInterleaving(t *testing.T, newStore func(t *testing.T) (meta.Store, Pause)) {
	rt := text(pathA)
	writes := map[string]func(meta.Store) error{
		"Claim":        func(s meta.Store) error { _, err := s.Claim(ctx, "ws-late", 1, "o1", rt); return err },
		"SwapManifest": func(s meta.Store) error { _, err := s.SwapManifest(ctx, rt, 1, []byte("late")); return err },
		"UpdateRef": func(s meta.Store) error {
			_, err := s.UpdateRef(ctx, rt, "main", commitA, commitB, meta.WriterMerge)
			return err
		},
		"AcquireLandLease": func(s meta.Store) error {
			return acquire(s, rt, landRef, "leader", t0.Add(time.Second), t0.Add(time.Minute))
		},
	}
	for _, method := range InterleavedMethods {
		t.Run(method, func(t *testing.T) {
			t.Parallel()
			s, pause := newStore(t)
			ids := seedRepo(t, s, pathA, 1)
			ok(t, acquire(s, rt, landRef, "leader", t0, t0.Add(lease)))
			reached, release := pause(method)
			done := make(chan error, 1)
			go func() { done <- writes[method](s) }()
			<-reached
			tombstone(t, s, pathA, t0)
			before := readState(s, pathA, ids)
			release()
			if err := <-done; !errors.Is(err, meta.ErrRepoDeleted) {
				t.Errorf("%s that committed after the tombstone = %v, want ErrRepoDeleted", method, err)
			}
			if after := readState(s, pathA, ids); after != before {
				t.Errorf("%s changed a row after the tombstone:\nbefore %s\nafter  %s", method, before, after)
			}
		})
	}
}
