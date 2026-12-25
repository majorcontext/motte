package metatest

import (
	"errors"
	"slices"
	"testing"
	"time"

	"go.majorcontext.com/motte/meta"
)

// Pausable is a store that Run also drives through the interleaving cases. Pause arms one pause for the next call of
// method on the store. That call stops after its unit began and before the first statement that reads or writes a row
// of the repo, and reached closes when it has stopped. The unit holds no lock that DeleteRepo needs while it is
// stopped. release lets it go on.
type Pausable interface {
	Pause(method string) (reached <-chan struct{}, release func())
}

var interleavedMethods = []string{"Claim", "SwapManifest", "UpdateRef", "AcquireLandLease"}

// interleaving runs the case a fenced write that began before DeleteRepo fails when it commits after it: for each of
// interleavedMethods it pauses the write, commits DeleteRepo on the same store, lets the write go on, and requires
// ErrRepoDeleted and no change of a row.
func interleaving(t *testing.T, s meta.Store, p Pausable) {
	writes := map[string]func(s meta.Store, rt string) error{
		"Claim":        func(s meta.Store, rt string) error { _, err := s.Claim(ctx, "ws-late", 1, "o1", rt); return err },
		"SwapManifest": func(s meta.Store, rt string) error { _, err := s.SwapManifest(ctx, rt, 1, []byte("late")); return err },
		"UpdateRef": func(s meta.Store, rt string) error {
			_, err := s.UpdateRef(ctx, rt, "main", commitA, commitB, meta.WriterMerge, nil)
			return err
		},
		"AcquireLandLease": func(s meta.Store, rt string) error {
			return acquire(s, rt, landRef, "leader", t0.Add(time.Second), t0.Add(time.Minute))
		},
	}
	for _, method := range interleavedMethods {
		t.Run(method, func(t *testing.T) {
			sfx := "_" + method
			path := pathA + sfx
			rt := text(path)
			ids := seedRepo(t, s, path, 1)
			ok(t, acquire(s, rt, landRef, "leader", t0, t0.Add(lease)))
			reached, release := p.Pause(method)
			done := make(chan error, 1)
			go func() { done <- writes[method](s, rt) }()
			<-reached
			tombstone(t, s, path, t0)
			before := readState(s, path, ids)
			release()
			if err := <-done; !errors.Is(err, meta.ErrRepoDeleted) {
				t.Errorf("%s that committed after the tombstone = %v, want ErrRepoDeleted", method, err)
			}
			if after := readState(s, path, ids); after != before {
				t.Errorf("%s changed a row after the tombstone:\nbefore %s\nafter  %s", method, before, after)
			}
		})
	}
}

// lateRules pauses the removal of the ref rules until its grant is over. The rules must stay, or a repository loses its
// protection and nobody sees it.
func lateRules(t *testing.T, s meta.Store, p Pausable) {
	const repo = "gh:acme/late"
	set := map[string]func(until time.Time, patterns ...string) error{
		"SetProtectedRefs": func(until time.Time, patterns ...string) error { return s.SetProtectedRefs(ctx, repo, patterns, until) },
		"SetFixedRefs": func(until time.Time, patterns ...string) error {
			return s.SetFixedRefs(ctx, repo, patterns, until, meta.RepoAudit(meta.FixedRefsRoute, meta.FixedRefsReplaced, repo, "", homeActor))
		},
	}
	trail := func() int {
		entries, _, err := s.Audit(ctx, meta.AuditFilter{Repo: repo}, "", 100)
		ok(t, err)
		return len(entries)
	}
	for method, set := range set {
		t.Run("a late "+method, func(t *testing.T) {
			ok(t, set(inTime(), "main"))
			before := trail()
			until := time.Now().Add(200 * time.Millisecond)
			reached, release := p.Pause(method)
			done := make(chan error, 1)
			go func() { done <- set(until) }()
			<-reached
			time.Sleep(time.Until(until) + 20*time.Millisecond) //lint:allow wallclock the end is compared with the clock of the database, which a test cannot move
			release()
			if err := <-done; !errors.Is(err, meta.ErrGrantEnded) {
				t.Errorf("a change after the end of its grant = %v, want ErrGrantEnded", err)
			}
			if got := trail(); got != before {
				t.Errorf("a refused change left %d rows in the audit trail", got-before)
			}
		})
	}
	if got, err := s.RefRules(ctx, repo); err != nil || !slices.Equal(got.Protected, []string{"main"}) || !slices.Equal(got.Fixed, []string{"main"}) {
		t.Errorf("rules = %+v, %v, want the ones of before", got, err)
	}
}
