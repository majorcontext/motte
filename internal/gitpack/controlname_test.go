package gitpack

import (
	"strings"
	"testing"
)

func TestControlNameIsEveryFormOfTheDirectoriesOfTheTools(t *testing.T) {
	t.Parallel()
	for _, n := range []string{
		".git", ".GIT", ".Git", ".git ", ".git.", ".git. .", ".git::$INDEX_ALLOCATION", `.git\x`, "git~1", "GIT~1", "git~1.", `a\.git`, `a\b\GIT~1 `,
		".g\u200cit", "\ufeff.git", "\u206a.GI\u202eT\u200f", ".git\xff", ".git\ufffe", ".git\uffffx", ".jj", ".JJ", ".jj.", ".j\u200dj",
	} {
		if !ControlName(n) {
			t.Errorf("%q passed as the name of a file", n)
		}
	}
	for _, n := range []string{
		"", ".", "..", "git", "jj", ".gitignore", ".gitmodules", ".gitattributes", ".github", ".gi", ".git~1", "git~2", "git~10", "jj~1", ".jjconfig", ".jj-unsynced",
		"a.git", "x.jj", `a\b`, ".g\u00edt", "\u200c", "\ufffd.git", ".git\ufffd", "\u2013.git",
	} {
		if ControlName(n) {
			t.Errorf("%q is refused", n)
		}
	}
}

func TestAShownPathIsShortAndKeepsTheRefusedName(t *testing.T) {
	t.Parallel()
	if got := ShowPath("a/b/", ".git"); got != "a/b/.git" {
		t.Errorf("a short path is shown as %q", got)
	}
	if got := ShowPath(strings.Repeat("d", 1<<20)+"/", ".git"+strings.Repeat("/x", 1<<20)); len(got) > 1024 || !strings.Contains(got, "d/.git/x") {
		t.Errorf("a long path is shown with %d bytes: %q", len(got), got)
	}
}
