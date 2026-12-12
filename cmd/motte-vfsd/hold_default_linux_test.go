//go:build linux && !e2ehook

package main

import "testing"

func TestTheDefaultBuildHasNoHoldAtAStep(t *testing.T) {
	t.Parallel()
	if holdStep != nil {
		t.Fatal("a build without the tag e2ehook holds the old plugin")
	}
}
