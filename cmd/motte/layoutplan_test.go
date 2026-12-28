package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestLayoutPlanNeedsOnlyTheBucket: the command must run without a meta store, because opening one can migrate it, must
// create nothing, and must not name the repository in an error.
func TestLayoutPlanNeedsOnlyTheBucket(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	manifest := filepath.Join(dir, "manifest.json")
	if err := os.WriteFile(manifest, []byte(`{"v":1,"l":[]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(dir, ".tmp"), 0o700); err != nil {
		t.Fatal(err)
	}
	none := filepath.Join(dir, "none")
	for _, c := range []struct {
		bucket string
		more   []string
		code   int
		want   string
	}{
		{dir, nil, 1, "motte layout-plan: read the commits: store: object not found\n"},
		{none, nil, 2, "motte layout-plan: the directory holds no bucket\n"},
		{dir, []string{"-max-reads", "secretname"}, 2, "usage: "},
		{dir, []string{"-secretname"}, 2, "usage: "},
		{dir, []string{"-max-reads", "0"}, 1, "motte layout-plan: read the commits: the limit of bucket reads is reached (-max-reads 0)\n"},
		{dir, []string{"-max-bytes", "9"}, 1, "motte layout-plan: read the commits: the limit of bucket bytes is reached (-max-bytes 9)\n"},
		{dir, []string{"-timeout", "0s"}, 1, "motte layout-plan: read the commits: context deadline exceeded\n"},
	} {
		env := map[string]string{"MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": c.bucket}
		var out, errs bytes.Buffer
		args := append([]string{"-repo", "native:secretname", "-commit", strings.Repeat("ab", 20), "-manifest", manifest}, c.more...)
		code := runLayoutPlan(t.Context(), args, func(k string) string { return env[k] }, &out, &errs)
		if got := errs.String(); code != c.code || out.Len() != 0 || !strings.HasPrefix(got, c.want) || strings.Contains(got, "secretname") {
			t.Errorf("%v = %d, %q, %q, want %d, %q", c.more, code, out.String(), got, c.code, c.want)
		}
	}
	if _, err := os.Stat(none); !os.IsNotExist(err) {
		t.Errorf("the command created the bucket: %v", err)
	}
}
