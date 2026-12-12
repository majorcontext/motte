//go:build linux && (amd64 || arm64)

package fuseoverlay

import (
	"testing"
)

func TestAGroupExportCarriesTheWiringAndEveryLowerAndAdoptsOnTheOtherSide(t *testing.T) {
	t.Parallel()
	a, f, resolve := attachTwo(t)
	g, err := a.ExportGroup(t.Context())
	must(t, err)
	if len(g.Items()) != 4 {
		t.Fatalf("%d items, want 4", len(g.Items()))
	}
	for i, it := range g.Items() {
		if len(it.Files) != 2 || len(it.State) == 0 {
			t.Fatalf("item %d has %d files and %d bytes of state", i, len(it.Files), len(it.State))
		}
	}
	b := &Transport{mnt: f}
	ad, atts, err := b.AdoptGroup(t.Context(), g.Meta(), g.Items(), resolve)
	must(t, err)
	if len(atts) != 2 {
		t.Fatalf("%d attachments, want 2", len(atts))
	}
	ad.Start()
	must(t, g.Done())
	if _, _, err := b.AdoptGroup(t.Context(), g.Meta(), g.Items()[:3], resolve); err == nil {
		t.Fatal("a group with a lower fewer was adopted")
	}
}
