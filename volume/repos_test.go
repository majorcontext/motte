package volume

import (
	"testing"
	"time"
)

func TestReposAttributesRoundTrip(t *testing.T) {
	t.Parallel()
	in := Repos{Workspace: "w1", AttachURL: "https://cp.example/attach", Budget: 45 * time.Second}
	attrs := in.Attributes()
	if !IsRepos(attrs) || IsCtl(attrs) {
		t.Fatalf("attributes %v are not a repos volume only", attrs)
	}
	got, err := ParseRepos(attrs)
	if err != nil || got != in {
		t.Fatalf("ParseRepos = %+v, %v, want %+v", got, err, in)
	}
	attrs = Repos{Workspace: "w1", AttachURL: "http://cp:8080/a"}.Attributes()
	if got, err = ParseRepos(attrs); err != nil || got.Budget != DefaultAttachBudget {
		t.Fatalf("default budget = %+v, %v", got, err)
	}
}

func TestParseReposRefusesBadAttributes(t *testing.T) {
	t.Parallel()
	good := func() map[string]string {
		return Repos{Workspace: "w1", AttachURL: "https://cp.example/attach"}.Attributes()
	}
	for name, mod := range map[string]func(map[string]string){
		"no workspace":       func(a map[string]string) { delete(a, "workspace") },
		"bad workspace":      func(a map[string]string) { a["workspace"] = "a/b" },
		"no url":             func(a map[string]string) { delete(a, "attach-url") },
		"file url":           func(a map[string]string) { a["attach-url"] = "file:///etc/passwd" },
		"url with a user":    func(a map[string]string) { a["attach-url"] = "https://u:p@cp.example/a" },
		"url with no host":   func(a map[string]string) { a["attach-url"] = "https:///a" },
		"budget not a time":  func(a map[string]string) { a["attach-budget"] = "soon" },
		"budget too short":   func(a map[string]string) { a["attach-budget"] = "100ms" },
		"budget too long":    func(a map[string]string) { a["attach-budget"] = "10m" },
		"not a repos volume": func(a map[string]string) { a["volume"] = "ctl" },
	} {
		a := good()
		mod(a)
		if _, err := ParseRepos(a); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}
