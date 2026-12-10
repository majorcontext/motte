//go:build linux

package lower

import "testing"

func TestTheDefaultBridgeIsTheNodeBridge(t *testing.T) {
	t.Parallel()
	for _, c := range []struct{ opt, cfg, want string }{
		{"", "", BridgeFS},
		{"", BridgeRaw, BridgeRaw},
		{BridgeRaw, BridgeFS, BridgeRaw},
		{"", BridgeFS, BridgeFS},
	} {
		if got, err := bridgeOf(c.opt, c.cfg); err != nil || got != c.want {
			t.Errorf("bridgeOf(%q, %q) = %q, %v; want %q", c.opt, c.cfg, got, err, c.want)
		}
	}
	if _, err := bridgeOf("x", ""); err == nil {
		t.Error("an unknown bridge was accepted")
	}
}
