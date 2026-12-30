package layers

import (
	"errors"
	"io/fs"
	"reflect"
	"strings"
	"testing"

	"go.majorcontext.com/motte/volume"
)

func TestResolveJoinsTheFileWithTheEnvironment(t *testing.T) {
	t.Parallel()
	env := volume.LayerEnv{Platform: "linux/amd64/glibc", Mount: "/w", Tools: map[string]string{"node": "22", "pnpm": "9"}}
	reader := func(doc string) func(string) ([]byte, error) {
		return func(name string) ([]byte, error) {
			if name != FilePath || doc == "" {
				return nil, fs.ErrNotExist
			}
			return []byte(doc), nil
		}
	}
	got, err := Resolve(reader(`{"version":1,"layers":[{"roots":["node_modules"],"files":["pnpm-lock.yaml"],"tools":["pnpm","node"]},{"roots":["x"],"files":["y"],"tools":["go"]},{"roots":["z"],"files":["y"]}]}`), env)
	want := []Declaration{
		{Platform: "linux/amd64/glibc", Mount: "/w", Roots: []string{"node_modules"}, Files: []string{"pnpm-lock.yaml"}, Tools: []Tool{{"node", "22"}, {"pnpm", "9"}}, Index: 0},
		{Platform: "linux/amd64/glibc", Mount: "/w", Roots: []string{"z"}, Files: []string{"y"}, Index: 2},
	}
	if !reflect.DeepEqual(got, want) || err == nil || !strings.Contains(err.Error(), `"go"`) {
		t.Errorf("got %+v, %v; want %+v and an error that names the tool go", got, err, want)
	}
	if got, err := Resolve(reader(""), env); got != nil || err != nil {
		t.Errorf("no file: %v, %v", got, err)
	}
	for name, doc := range map[string]string{
		"control root":  `{"version":1,"layers":[{"roots":["a/.jj/x"],"files":["f"]}]}`,
		"not JSON":      "x",
		"version 2":     `{"version":2,"layers":[]}`,
		"no version":    `{"layers":[]}`,
		"unknown field": `{"version":1,"layers":[],"extra":1}`,
		"five layers":   `{"version":1,"layers":[{},{},{},{},{}]}`,
		"long list":     `{"version":1,"layers":[{"roots":[` + strings.Repeat(`"a",`, 64) + `"a"]}]}`,
		"trailing data": `{"version":1,"layers":[]} x`,
		"second value":  `{"version":1,"layers":[]}{"version":1,"layers":[]}`,
		"repeated name": `{"version":2,"version":1,"layers":[]}`,
		"too large":     `{"version":1,"layers":[],"pad":"` + strings.Repeat("p", maxFileBytes) + `"}`,
	} {
		if got, err := Resolve(reader(doc), env); got != nil || !errors.Is(err, ErrFile) {
			t.Errorf("%s: %v, %v, want no layer and ErrFile", name, got, err)
		}
	}
}
