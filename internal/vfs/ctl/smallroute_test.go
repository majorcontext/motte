//go:build linux

package ctl_test

import "testing"

func TestCommitSmallAnswersUnknownOpWhenTheRealServerHasTheSwitchOff(t *testing.T) {
	t.Parallel()
	d := startDaemon(t, 0)
	got := d.send(`{"op": "commitsmall", "id": "c1c1c1c1c1c1c1c1", "expect": 0, "heads": ["a1a1a1a1a1a1a1a1"], "objects": [], "ops": [{"type": "operations", "sha": "a1a1a1a1a1a1a1a1", "data": "b3A="}]}`)
	if got["code"] != "unknown_op" {
		t.Errorf("a server with the switch off answered %v, want unknown_op", got)
	}
}
