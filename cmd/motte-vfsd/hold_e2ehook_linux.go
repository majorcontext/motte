//go:build linux && e2ehook

package main

import (
	"context"
	"os"
	"time"
)

func init() { holdStep = holdWhileFileExists }

// holdWhileFileExists holds the old plugin at the step that MOTTE_E2E_HOLD_STEP names for as long as the file that
// MOTTE_E2E_HOLD_FILE names exists, and logs once when ctx ends while it holds, so a test can wait for the proof that the
// plugin saw its cancellation. It does nothing when either variable is unset or the step is another one.
func holdWhileFileExists(ctx context.Context, step string) {
	name := os.Getenv("MOTTE_E2E_HOLD_FILE")
	if name == "" || os.Getenv("MOTTE_E2E_HOLD_STEP") != step {
		return
	}
	logger.Info("the old plugin is held at a step of the takeover", "step", step)
	saw := false
	for {
		if _, err := os.Stat(name); err != nil {
			return
		}
		if !saw && ctx.Err() != nil {
			saw = true
			logger.Info("the old plugin saw the cancellation while held", "step", step)
		}
		time.Sleep(20 * time.Millisecond) //lint:allow wallclock the file is the event of a process that the test does not control
	}
}
