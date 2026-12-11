package server_test

import (
	"testing"

	"go.majorcontext.com/motte/internal/server"
	"go.majorcontext.com/motte/internal/testhook"
	"go.majorcontext.com/motte/testserver"
)

func TestAHistoryHandlerThatPanicsGivesBackItsReservation(t *testing.T) {
	t.Parallel()
	ts := testserver.Start(t)
	srv := server.New(server.Config{Meta: testhook.Of(ts).Meta, Bucket: testhook.Of(ts).Bucket, Verifier: testhook.Of(ts).Verifier, History: true})
	server.PanicInHistoryRequest(srv)
	if !server.BudgetIsFree(srv) {
		t.Fatal("the memory budget is not whole after a history handler that panicked")
	}
}
