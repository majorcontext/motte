//go:build linux

package ctl_test

import (
	"fmt"
	"strings"
	"testing"
)

func TestLayerPackRunsToDoneAndTheStateIsReadable(t *testing.T) {
	t.Parallel()
	d := startDaemon(t, 0)
	const pinned = "e351e3da624489c7b14a883bfd25fe209c9624ddcf8d1ec665b36a51a047d594"
	keys, _ := d.send(`{"op":"layerpack"}`)["keys"].([]any)
	if len(keys) != 1 || keys[0] != pinned {
		t.Fatalf("keys = %v, want the pinned key of the declaration", keys)
	}
	if st := d.lay.Wait(t.Context(), pinned); st.State != "done" {
		t.Fatalf("state = %+v", st)
	}
	got := d.send(fmt.Sprintf(`{"op":"layerstate","key":%q}`, pinned))
	if hit, ok := got["hit"].(bool); !ok || hit || got["base"] != strings.Repeat("b", 64) {
		t.Errorf("layerstate hit/base = %v/%v, want false and the base that the daemon mounted", got["hit"], got["base"])
	}
	if got["state"] != "done" || got["files"] != float64(1) || len(fmt.Sprint(got["tree"])) != 40 {
		t.Errorf("layerstate = %v", got)
	}
	if again := d.send(`{"op":"layerpack","index":0}`); fmt.Sprint(again["keys"]) != fmt.Sprint(keys) {
		t.Errorf("a repeat answered %v, want the same keys", again)
	}
}

func TestLayerMountsAnswersWhatTheDaemonRecordedAndStartsNothing(t *testing.T) {
	t.Parallel()
	d := startDaemon(t, 0)
	got := d.send(`{"op":"layermounts"}`)
	list, _ := got["layers"].([]any)
	if len(list) != 1 {
		t.Fatalf("layermounts = %v", got)
	}
	m, _ := list[0].(map[string]any)
	if m["hit"] != false || m["base"] != strings.Repeat("b", 64) || m["index"] != float64(0) || fmt.Sprint(m["roots"]) != "[node_modules]" {
		t.Errorf("entry = %v, want a base mount and no hit", m)
	}
	if st := d.lay.State(t.Context(), fmt.Sprint(m["key"])); st.State != "none" {
		t.Errorf("layermounts started a pack: %+v", st)
	}
}
