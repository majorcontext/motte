package server_test

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/majorcontext/motte/internal/server"
	"github.com/majorcontext/motte/internal/testhook"
	"github.com/majorcontext/motte/internal/workers"
	"github.com/majorcontext/motte/testserver"
)

func TestDrainJoinsEveryBackgroundWorker(t *testing.T) {
	t.Parallel()
	ts := testserver.Start(t)
	srv := server.New(server.Config{Meta: testhook.Of(ts).Meta, Bucket: testhook.Of(ts).Bucket, Verifier: testhook.Of(ts).Verifier, Warm: true})
	g := workers.New(context.Background())
	if err := srv.Start(g, true); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"deliver", "maintain", "sweep"} {
		if !slices.Contains(g.Running(), name) {
			t.Fatalf("%s is not running: %v", name, g.Running())
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := g.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	srv.Close()
	if left := g.Running(); len(left) != 0 {
		t.Fatalf("running after Drain: %v", left)
	}
}
