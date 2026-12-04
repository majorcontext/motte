package volume

import (
	"reflect"
	"strings"
	"testing"
)

func TestLayersTravelAsAnAttribute(t *testing.T) {
	t.Parallel()
	p := Publication{Workspace: "w1", Epoch: 1, Repo: "gh:o/r", Commit: "0123456789abcdef0123456789abcdef01234567",
		Layers: []Layer{{Platform: "linux/amd64/glibc", Mount: "/w", Roots: []string{"node_modules"}, Tools: []Tool{{"node", "22"}}, Files: []string{"pnpm-lock.yaml"}}}}
	got, err := ParsePublication(p.Attributes())
	if err != nil || !reflect.DeepEqual(got.Layers, p.Layers) {
		t.Fatalf("got %+v, %v", got.Layers, err)
	}
	if _, ok := (Publication{}).Attributes()[layersAttr]; ok {
		t.Error("a publication with no layers set the attribute")
	}
	for name, raw := range map[string]string{
		"not JSON":     "x",
		"too long":     `[{"platform":"` + strings.Repeat("p", maxLayersAttr) + `"}]`,
		"too many":     strings.Repeat(`{},`, maxLayers) + `{}`,
		"unknown type": `{"platform":"p"}`,
	} {
		attrs := p.Attributes()
		attrs[layersAttr] = raw
		if name == "too many" {
			attrs[layersAttr] = "[" + raw + "]"
		}
		if _, err := ParsePublication(attrs); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}
