//go:build linux && (amd64 || arm64)

package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"go.majorcontext.com/motte/internal/vfs/csi"
	"go.majorcontext.com/motte/internal/vfs/transport/fuseoverlay"
)

// Catches a pod that serves, cold or after a takeover, without the record that it did, and one that a refused takeover
// marks for good.
func TestNoPluginServesWithoutTheRecordOfItsPod(t *testing.T) {
	t.Parallel()
	dir := shortDir(t)
	wire := func(state string) (*csiTakeoverWire, *csi.NodePlugin, pod) {
		p := &csi.NodePlugin{Transport: &fuseoverlay.Transport{Intree: true}}
		self := pod{state, "p"}
		w, err := wireCSITakeover(t.Context(), csiTakeoverEnv{p: p, logger: logger, takeover: true, pod: self,
			handoff: filepath.Join(dir, "h.sock"), endpoint: filepath.Join(dir, "csi.sock"), stopPlugin: func() {}})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(w.stop)
		return w, p, self
	}
	noRecord := func(what string, err error, self pod) {
		t.Helper()
		if err == nil || !strings.Contains(err.Error(), "could not be written at "+self.servedPath()) {
			t.Errorf("%s without a record gave %v", what, err)
		}
	}
	w, p, self := wire(filepath.Join(dir, "missing"))
	noRecord("a cold start", p.Bound(), self)
	_, err := w.request(t.Context(), &boundOwner{})
	noRecord("a takeover", err, self)

	w, _, self = wire(dir)
	if taken, err := w.request(t.Context(), &boundOwner{}); taken || err != nil {
		t.Fatalf("a takeover from nobody gave %v, %v", taken, err)
	}
	if _, err := os.Lstat(self.servedPath()); !os.IsNotExist(err) {
		t.Fatalf("a pod that never served has its record: %v", err)
	}
}
