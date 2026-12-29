// Package publishtest is the conformance suite of publish.Publisher.
package publishtest

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"go.majorcontext.com/motte/internal/release/publish"
)

const tag = "v1.2.3"

// Run runs the suite. newPublisher returns a publisher with nothing published and a function that
// reads what it published for the tag, by base name.
func Run(t *testing.T, newPublisher func(t *testing.T) (publish.Publisher, func() map[string]string)) {
	t.Run("files are published under their base names and never replaced", func(t *testing.T) {
		t.Parallel()
		p, seen := newPublisher(t)
		a := write(t, "jj-linux-amd64", "one")
		b := write(t, "jj-linux-amd64.sha256", "sum")
		if err := p.Publish(tag, []string{a, b}); err != nil {
			t.Fatal(err)
		}
		want := map[string]string{"jj-linux-amd64": "one", "jj-linux-amd64.sha256": "sum"}
		if got := seen(); !reflect.DeepEqual(got, want) {
			t.Fatalf("published %v, want %v", got, want)
		}
		c := write(t, "jj-linux-arm64", "three")
		if err := p.Publish(tag, []string{a, b, c}); err != nil {
			t.Errorf("a publish of the same files and a new one = %v, want it to pass", err)
		}
		want["jj-linux-arm64"] = "three"
		if err := p.Publish(tag, []string{write(t, "jj-linux-amd64", "two")}); err == nil {
			t.Error("a publish of other bytes under a published name succeeded")
		}
		if got := seen(); !reflect.DeepEqual(got, want) {
			t.Errorf("published %v, want %v", got, want)
		}
	})
	t.Run("an unreadable file fails the publish", func(t *testing.T) {
		t.Parallel()
		p, _ := newPublisher(t)
		if err := p.Publish(tag, []string{filepath.Join(t.TempDir(), "missing")}); err == nil {
			t.Error("publish of a missing file succeeded")
		}
	})
}

func write(t *testing.T, name, data string) string {
	p := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(p, []byte(data), 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}
