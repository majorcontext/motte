//go:build linux

package ctl_test

import (
	"fmt"
	"testing"
)

func TestLayerPackRunsToDoneAndTheStateIsReadable(t *testing.T) {
	t.Parallel()
	d := startDaemon(t, 0)
	req := `{"op":"layerpack","layer":{"platform":"linux/amd64/glibc","mount":"/work/app","roots":["node_modules"],"tools":[],"files":["pnpm-lock.yaml"]}}`
	key, _ := d.send(req)["key"].(string)
	if key == "" {
		t.Fatal("no key")
	}
	if st := d.lay.Wait(t.Context(), key); st.State != "done" {
		t.Fatalf("state = %+v", st)
	}
	got := d.send(fmt.Sprintf(`{"op":"layerstate","key":%q}`, key))
	if got["state"] != "done" || got["files"] != float64(1) || len(fmt.Sprint(got["tree"])) != 40 {
		t.Errorf("layerstate = %v", got)
	}
	if again := d.send(req); again["key"] != key {
		t.Errorf("a repeat answered %v, want the same key", again)
	}
}
