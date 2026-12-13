//go:build linux

package ctl_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.majorcontext.com/motte/testserver"
)

func TestCommitSmallAnswersUnknownOpWhenTheRealServerHasTheSwitchOff(t *testing.T) {
	t.Parallel()
	d := startDaemon(t, 0)
	got := d.send(`{"op": "commitsmall", "id": "c1c1c1c1c1c1c1c1", "expect": 0, "heads": ["a1a1a1a1a1a1a1a1"], "objects": [], "ops": [{"type": "operations", "sha": "a1a1a1a1a1a1a1a1", "data": "b3A="}]}`)
	if got["code"] != "unknown_op" {
		t.Errorf("a server with the switch off answered %v, want unknown_op", got)
	}
	if got := d.send(`{"op": "drain"}`); got["code"] != "unknown_op" {
		t.Errorf("a drain on a server with the switch off answered %v, want unknown_op", got)
	}
}

func TestADrainEndsWhenItsPeerHangsUpBeforeTheServerFinishes(t *testing.T) {
	t.Parallel()
	var armed atomic.Bool
	var first sync.Once
	entered, ended := make(chan struct{}), make(chan struct{})
	hold := func(ctx context.Context, _ string) error {
		held := false
		if armed.Load() {
			first.Do(func() { held = true })
		}
		if !held {
			return nil
		}
		close(entered)
		<-ctx.Done()
		close(ended)
		return ctx.Err()
	}
	d := startDaemonLogged(t, 0, nil, testserver.WithSmallCommit(), testserver.WithFaults(testserver.Faults{BucketCreate: hold}))
	const op = "a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1"
	if got := d.send(`{"op": "commitsmall", "id": "c1c1c1c1c1c1c1c1", "expect": 0, "heads": ["` + op + `"], "objects": [], "ops": [{"type": "operations", "sha": "` + op + `", "data": "b3A="}]}`); got["code"] != nil {
		t.Fatalf("commitsmall = %v", got)
	}
	armed.Store(true)
	if _, err := d.conn.Write([]byte(`{"op": "drain"}` + "\n")); err != nil {
		t.Fatal(err)
	}
	waitFor(t, entered, "the drain never reached the bucket")
	_ = d.conn.Close()
	waitFor(t, ended, "the drain outlived the hangup of its peer")
}

func waitFor(t *testing.T, ch <-chan struct{}, msg string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(4 * time.Second): //lint:allow wallclock a wait on a socket and a server that no bubble can hold
		t.Fatal(msg)
	}
}
