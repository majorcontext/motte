package server

import (
	"context"
	"testing"
)

func TestTheBulkRequestsOfOneOwnerLeaveAPartOfTheShareToOthers(t *testing.T) {
	t.Parallel()
	g := newBulkGate()
	first, err := g.enter(t.Context(), "a", bulkOwnerShare)
	if err != nil {
		t.Fatal(err)
	}
	gone, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := g.enter(gone, "a", 1); err == nil {
		t.Error("an owner passed its share")
	}
	other, err := g.enter(t.Context(), "b", bulkShare-bulkOwnerShare)
	if err != nil {
		t.Fatalf("another owner, with a part of the share free: %v", err)
	}
	first()
	other()
	if !g.all.TryAcquire(bulkShare) || len(g.owners.uses) != 0 {
		t.Errorf("after all left, the gate keeps %d owners or a part of its share", len(g.owners.uses))
	}
}
