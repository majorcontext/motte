package volume

import (
	"reflect"
	"strings"
	"testing"
)

func TestLayerEnvTravelsAsAnAttribute(t *testing.T) {
	t.Parallel()
	p := Publication{Workspace: "w1", Epoch: 1, Repo: "gh:o/r", Commit: "0123456789abcdef0123456789abcdef01234567",
		LayerEnv: &LayerEnv{Platform: "linux/amd64/glibc", Mount: "/w", Tools: map[string]string{"node": "22"}}}
	got, err := ParsePublication(p.Attributes())
	if err != nil || !reflect.DeepEqual(got.LayerEnv, p.LayerEnv) {
		t.Fatalf("got %+v, %v", got.LayerEnv, err)
	}
	if _, ok := (Publication{}).Attributes()[layerEnvAttr]; ok {
		t.Error("a publication with no layer environment set the attribute")
	}
	for name, raw := range map[string]string{
		"not JSON":      "x",
		"too long":      `{"platform":"` + strings.Repeat("p", maxLayerEnvAttr) + `"}`,
		"unknown field": `{"platform":"p","layers":[]}`,
		"a list":        `[]`,
		"trailing data": `{"platform":"p"} x`,
		"repeated name": `{"platform":"p","platform":"q"}`,
		"repeated tool": `{"tools":{"node":"1","node":"2"}}`,
	} {
		attrs := p.Attributes()
		attrs[layerEnvAttr] = raw
		if _, err := ParsePublication(attrs); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}
