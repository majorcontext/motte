package pgtest

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/majorcontext/tools/testcount"
)

// BinEnv names a directory that holds initdb and postgres. Without it, Pool looks for both on PATH.
const BinEnv = "MOTTE_TEST_PG_BIN"

// RequireEnv set to 1 makes Pool fail, not skip, when no database is available.
const RequireEnv = "MOTTE_TEST_REQUIRE_PG"

var (
	clusterOnce sync.Once
	clusterDSN  string
	clusterErr  error
)

// binary returns the path of a PostgreSQL server binary, or "" when there is none.
func binary(name string) string {
	if dir := os.Getenv(BinEnv); dir != "" {
		p := filepath.Join(dir, name)
		if _, err := os.Stat(p); err != nil {
			return ""
		}
		return p
	}
	p, err := exec.LookPath(name)
	if err != nil {
		return ""
	}
	return p
}

// startCluster starts the throwaway cluster of the package on first use. It returns "" and a nil error when the
// binaries are missing.
func startCluster(t testing.TB) (string, error) {
	t.Helper()
	initdb, postgres := binary("initdb"), binary("postgres")
	if initdb == "" || postgres == "" {
		return "", nil
	}
	clusterOnce.Do(func() {
		testcount.Add(t, testcount.Processes)
		clusterDSN, clusterErr = launch(initdb, postgres)
	})
	return clusterDSN, clusterErr
}

func launch(initdb, postgres string) (string, error) {
	dir, err := os.MkdirTemp("", "motte-pg")
	if err != nil {
		return "", err
	}
	var cmd *exec.Cmd
	trashed := make(chan struct{})
	go func() {
		defer close(trashed)
		emptyTrash()
	}()
	stop := func() {
		if cmd != nil && cmd.Process != nil {
			_ = cmd.Process.Signal(syscall.SIGQUIT)
			_ = cmd.Wait()
		}
		<-trashed
		discard(dir)
	}
	if !testcount.AtExit(stop) {
		_ = os.RemoveAll(dir)
		return "", errors.New("the package does not call testcount.Run from TestMain, so it cannot stop the PostgreSQL cluster")
	}
	data := filepath.Join(dir, "data")
	env := append(os.Environ(), "LC_ALL=C")
	if err := initData(initdb, postgres, data, env); err != nil {
		return "", err
	}
	cmd = exec.Command(postgres, "-D", data, "-k", dir,
		"-c", "listen_addresses=", "-c", "fsync=off", "-c", "synchronous_commit=off", "-c", "full_page_writes=off",
		"-c", "max_connections=300")
	cmd.Env = env
	pipe, err := cmd.StderrPipe()
	if err != nil {
		return "", err
	}
	if err := cmd.Start(); err != nil {
		return "", err
	}
	ready := make(chan error, 1)
	go func() {
		sc := bufio.NewScanner(pipe)
		var seen []string
		for sc.Scan() {
			seen = append(seen, sc.Text())
			if strings.Contains(sc.Text(), "ready to accept connections") {
				ready <- nil
				for sc.Scan() {
				}
				return
			}
		}
		ready <- fmt.Errorf("postgres exited before it was ready:\n%s", strings.Join(seen, "\n"))
	}()
	if err := <-ready; err != nil {
		return "", err
	}
	u := url.URL{Scheme: "postgres", User: url.User("postgres"), Path: "/postgres", RawQuery: url.Values{"host": {dir}}.Encode()}
	return u.String(), nil
}

func missingDatabase(t testing.TB, required bool) {
	t.Helper()
	msg := DSNEnv + " is not set and no PostgreSQL binaries were found: the test needs a PostgreSQL database"
	if required || os.Getenv(RequireEnv) == "1" {
		t.Fatal(msg)
	}
	t.Skip(msg)
}

func cacheRoot() string { return filepath.Join(os.TempDir(), "motte-pgtest") }

func cacheKey(bins ...string) (string, error) {
	h := sha256.New()
	for _, b := range bins {
		fi, err := os.Stat(b)
		if err != nil {
			return "", err
		}
		fmt.Fprintf(h, "%s %d %d\n", b, fi.Size(), fi.ModTime().UnixNano())
	}
	return hex.EncodeToString(h.Sum(nil))[:16], nil
}

// initData copies a data directory that initdb made once for these binaries, because initdb costs much more than
// the copy and every package that uses PostgreSQL starts a cluster.
func initData(initdb, postgres, data string, env []string) error {
	key, err := cacheKey(initdb, postgres)
	if err != nil {
		return err
	}
	cached := filepath.Join(cacheRoot(), "initdb-"+key)
	if _, err := os.Stat(cached); err != nil {
		if err := os.MkdirAll(cacheRoot(), 0o700); err != nil {
			return err
		}
		tmp, err := os.MkdirTemp(cacheRoot(), "build-")
		if err != nil {
			return err
		}
		init := exec.Command(initdb, "-D", filepath.Join(tmp, "data"), "-E", "UTF8", "-U", "postgres", "-A", "trust", "--no-sync")
		init.Env = env
		if out, err := init.CombinedOutput(); err != nil {
			_ = os.RemoveAll(tmp)
			return fmt.Errorf("initdb: %w\n%s", err, out)
		}
		if err := os.Rename(filepath.Join(tmp, "data"), cached); err != nil && !errors.Is(err, fs.ErrExist) {
			if _, serr := os.Stat(cached); serr != nil {
				_ = os.RemoveAll(tmp)
				return err
			}
		}
		_ = os.RemoveAll(tmp)
	}
	return copyDir(cached, data)
}

func copyDir(from, to string) error {
	return filepath.WalkDir(from, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(from, path)
		if err != nil {
			return err
		}
		target := filepath.Join(to, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o700)
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		in, err := os.Open(path)
		if err != nil {
			return err
		}
		defer in.Close()
		out, err := os.OpenFile(target, os.O_CREATE|os.O_EXCL|os.O_WRONLY, info.Mode().Perm())
		if err != nil {
			return err
		}
		if _, err := io.Copy(out, in); err != nil {
			_ = out.Close()
			return err
		}
		return out.Close()
	})
}

// discard moves a stopped cluster to the trash, which a later cluster empties while its tests run, because removing
// the files of every database of a package takes about half a second at its end.
func discard(dir string) {
	trash := filepath.Join(cacheRoot(), "trash")
	if os.MkdirAll(trash, 0o700) == nil && os.Rename(dir, filepath.Join(trash, filepath.Base(dir))) == nil {
		return
	}
	_ = os.RemoveAll(dir)
}

// emptyTrash also removes a build of the initdb cache that a crashed process left an hour ago or earlier.
func emptyTrash() {
	if entries, err := os.ReadDir(filepath.Join(cacheRoot(), "trash")); err == nil {
		for _, e := range entries {
			_ = os.RemoveAll(filepath.Join(cacheRoot(), "trash", e.Name()))
		}
	}
	builds, _ := filepath.Glob(filepath.Join(cacheRoot(), "build-*"))
	for _, b := range builds {
		if fi, err := os.Stat(b); err == nil && time.Since(fi.ModTime()) > time.Hour {
			_ = os.RemoveAll(b)
		}
	}
}
