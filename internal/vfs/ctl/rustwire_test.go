//go:build linux

package ctl_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// TestTheRustShimKnowsEveryFixtureOp catches a control op that a fixture names and the Rust shim does not know, in the
// Go land check, which runs no Rust: the shim needs a variant of Request and its fake daemon needs an arm.
func TestTheRustShimKnowsEveryFixtureOp(t *testing.T) {
	t.Parallel()
	wire := read(t, "../../../jj/src/ctl/wire.rs")
	enum := wire[strings.Index(wire, "pub enum Request {"):]
	enum = enum[:strings.Index(enum, "\n}\n")]
	variants := map[string]bool{}
	for _, m := range regexp.MustCompile(`(?m)^    ([A-Z][A-Za-z0-9]*)\b`).FindAllStringSubmatch(enum, -1) {
		variants[strings.ToLower(m[1])] = true
	}
	arms := map[string]bool{}
	for _, line := range regexp.MustCompile(`(?m)^\s+((?:"[a-z]+"\s*\|?\s*)+)(?:if [^=]*)?=>`).FindAllStringSubmatch(read(t, "../../../jj/tests/common/mod.rs"), -1) {
		for _, name := range regexp.MustCompile(`"([a-z]+)"`).FindAllStringSubmatch(line[1], -1) {
			arms[name[1]] = true
		}
	}
	files, err := filepath.Glob("../../../testdata/ctl/*.json")
	if err != nil || len(files) == 0 {
		t.Fatalf("no fixtures: %v", err)
	}
	for _, f := range files {
		var doc struct {
			Steps []struct {
				Name    string
				Request struct{ Op string }
				Answer  struct{ Code string }
			}
		}
		if err := json.Unmarshal([]byte(read(t, f)), &doc); err != nil {
			t.Fatal(err)
		}
		for _, s := range doc.Steps {
			op := s.Request.Op
			if op == "" || s.Answer.Code == "unknown_op" {
				continue
			}
			if !variants[op] || !arms[op] {
				t.Errorf("%s: the op %q is in a fixture, but jj/src/ctl/wire.rs has the variant = %v and jj/tests/common/mod.rs has the arm = %v", filepath.Base(f), op, variants[op], arms[op])
			}
		}
	}
	if len(variants) < 15 || len(arms) < 15 {
		t.Errorf("read %d variants and %d arms: the patterns no longer match the Rust code", len(variants), len(arms))
	}
}

func read(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}
