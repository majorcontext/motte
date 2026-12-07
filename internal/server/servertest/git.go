package servertest

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/majorcontext/tools/testcount"
)

type GitEnv struct {
	*Env
	Path, Text string
	Trace      string
}

func NewGitEnv(t *testing.T) *GitEnv { return NewGitEnvOn(t, Postgres) }

func NewGitEnvOn(t *testing.T, b Backend) *GitEnv {
	t.Helper()
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("the git binary is not installed")
	}
	e := NewEnvOn(t, b)
	path, err := e.Client(e.OperatorToken()).CreateRepo(context.Background(), "widgets", "o1")
	if err != nil {
		t.Fatal(err)
	}
	return &GitEnv{Env: e, Path: path, Text: "native:" + path}
}

func (g *GitEnv) Remote(repoPath, token string) string {
	return strings.Replace(g.URL, "http://", "http://git:"+token+"@", 1) + "/git/native/" + repoPath + ".git"
}

// Git runs git in dir and returns its output. It fails the test unless the command ends as wantOK says.
func (g *GitEnv) Git(dir string, wantOK bool, args ...string) string {
	g.T.Helper()
	cmd := testcount.Command(g.T, "git", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "HOME="+dir, "GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1", "GIT_TERMINAL_PROMPT=0",
		"GIT_AUTHOR_NAME=a", "GIT_AUTHOR_EMAIL=a@example.com", "GIT_COMMITTER_NAME=a", "GIT_COMMITTER_EMAIL=a@example.com")
	out, err := cmd.CombinedOutput()
	if (err == nil) != wantOK {
		g.T.Fatalf("git %s: err = %v, want ok = %v\n%s", strings.Join(args, " "), err, wantOK, out)
	}
	return strings.TrimSpace(string(out))
}

// Head returns the commit that HEAD of the clone in dir names, read from the repository files without a process.
func (g *GitEnv) Head(dir string) string {
	g.T.Helper()
	raw, err := os.ReadFile(filepath.Join(dir, ".git", "HEAD"))
	if err != nil {
		g.T.Fatal(err)
	}
	ref, ok := strings.CutPrefix(strings.TrimSpace(string(raw)), "ref: ")
	if !ok {
		return strings.TrimSpace(string(raw))
	}
	if raw, err := os.ReadFile(filepath.Join(dir, ".git", ref)); err == nil {
		return strings.TrimSpace(string(raw))
	}
	packed, err := os.ReadFile(filepath.Join(dir, ".git", "packed-refs"))
	if err != nil {
		g.T.Fatal(err)
	}
	for _, line := range strings.Split(string(packed), "\n") {
		if sha, name, ok := strings.Cut(line, " "); ok && name == ref {
			return sha
		}
	}
	g.T.Fatalf("HEAD of %s names %s, which holds no commit", dir, ref)
	return ""
}

func (g *GitEnv) Clone(token string, extra ...string) string {
	g.T.Helper()
	dir := g.T.TempDir()
	g.Git(filepath.Dir(dir), true, append(append([]string{"clone", "-q"}, extra...), g.Remote(g.Path, token), dir)...)
	return dir
}

func (g *GitEnv) Commit(dir, file, content string) {
	g.T.Helper()
	if err := os.WriteFile(filepath.Join(dir, file), []byte(content), 0o644); err != nil {
		g.T.Fatal(err)
	}
	g.Git(dir, true, "add", file)
	g.Git(dir, true, "commit", "-q", "-m", "edit "+file)
}

func (g *GitEnv) RawPush(token, command, pack string) string {
	g.T.Helper()
	body := fmt.Sprintf("%04x%s0000%s", len(command)+4, command, pack)
	resp, err := http.Post(g.Remote(g.Path, token)+"/git-receive-pack", "application/x-git-receive-pack-request", strings.NewReader(body))
	if err != nil {
		g.T.Fatal(err)
	}
	defer resp.Body.Close()
	var reply bytes.Buffer
	_, _ = reply.ReadFrom(resp.Body)
	return reply.String()
}
