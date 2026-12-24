package volume

import (
	"maps"
	"slices"
	"testing"
)

func TestOnlyAnAttributeOfAnotherBuildIsUnknown(t *testing.T) {
	t.Parallel()
	kubelet := map[string]string{PodUIDAttr: "u", PodNamespaceAttr: "n", "csi.storage.k8s.io/ephemeral": "true", "csi.storage.k8s.io/serviceAccount.name": "s"}
	for name, c := range map[string]struct {
		attrs map[string]string
		want  []string
	}{
		"workspace":      {Publication{Workspace: "w", Epoch: 1, LayerEnv: &LayerEnv{}}.Attributes(), nil},
		"ctl":            {CtlAttributes("w"), nil},
		"repos":          {Repos{Workspace: "w", AttachURL: "https://h/a", Budget: DefaultAttachBudget + 1}.Attributes(), nil},
		"two new":        {map[string]string{"workspace": "w", "z": "", "a": ""}, []string{"a", "z"}},
		"of another":     {map[string]string{"volume": "ctl", "workspace": "w", "epoch": "1"}, []string{"epoch"}},
		"of a new kind":  {map[string]string{"volume": "new", "workspace": "w"}, []string{"volume"}},
		"near a kubelet": {map[string]string{"csi.storage.k8s.io": "x"}, []string{"csi.storage.k8s.io"}},
	} {
		maps.Copy(c.attrs, kubelet)
		if got := UnknownAttributes(c.attrs); !slices.Equal(got, c.want) {
			t.Errorf("%s: unknown %q, want %q", name, got, c.want)
		}
	}
}
