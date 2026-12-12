//go:build linux

package main

import (
	"context"
	"testing"
	"testing/synctest"
)

func TestAPodWhosePluginWasTakenOverIsSupersededAndNoOtherPodIs(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	if isSuperseded(dir, "p1") {
		t.Fatal("a pod is superseded before a takeover")
	}
	if err := markSuperseded(dir, "p1"); err != nil {
		t.Fatal(err)
	}
	if !isSuperseded(dir, "p1") || isSuperseded(dir, "p2") || isSuperseded(dir, "") {
		t.Fatal("the mark must name the pod that was taken over and no other")
	}
	if err := markSuperseded(dir, "p2"); err != nil || isSuperseded(dir, "p1") || !isSuperseded(dir, "p2") {
		t.Fatalf("the mark of a later takeover replaces the earlier one: %v", err)
	}
}

func TestARestartedProcessOfASupersededPodIdlesUntilSIGTERMAndAnotherPodStarts(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	if err := markSuperseded(dir, "p1"); err != nil {
		t.Fatal(err)
	}
	synctest.Test(t, func(t *testing.T) {
		if idleWhileSuperseded(t.Context(), dir, "p2") {
			t.Fatal("a pod that was not taken over idled")
		}
		ctx, stop := context.WithCancel(t.Context())
		done := make(chan bool, 1)
		go func() { done <- idleWhileSuperseded(ctx, dir, "p1") }()
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("the restarted process of the superseded pod went on to take the node back")
		default:
		}
		stop()
		if !<-done {
			t.Fatal("the process did not idle")
		}
	})
}

func TestTakeoverWithoutAPodNameIsRefused(t *testing.T) {
	t.Parallel()
	if checkPodName(true, "") == nil || checkPodName(true, "p") != nil || checkPodName(false, "") != nil {
		t.Fatal("-takeover must need POD_NAME and nothing else does")
	}
}
