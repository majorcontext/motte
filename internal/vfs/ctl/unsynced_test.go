//go:build linux

package ctl_test

import (
	"bufio"
	"context"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/majorcontext/motte/internal/vfs/ctl"
)

func askUnsynced(t *testing.T, file, line string) []any {
	t.Helper()
	dir, err := os.MkdirTemp("", "ux")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	sock := filepath.Join(dir, "s")
	l, err := ctl.Listen(sock, os.Getuid(), os.Getgid())
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		_ = (&ctl.Server{UnsyncedFile: file}).Serve(ctx, l)
		close(done)
	}()
	defer func() { stop(); <-done }()
	c, err := net.Dial("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	if _, err := c.Write([]byte(line + "\n")); err != nil {
		t.Fatal(err)
	}
	text, err := bufio.NewReader(c).ReadBytes('\n')
	if err != nil {
		t.Fatal(err)
	}
	var ans struct {
		Unsynced []any `json:"unsynced"`
	}
	if err := json.Unmarshal(text, &ans); err != nil {
		t.Fatal(err)
	}
	return ans.Unsynced
}

// TestUnsyncedSurvivesADaemonRestart catches a list that lives in the memory of the daemon: the volume and its upper
// directory outlive the process, so a rebuild after a restart must still see the operations that never synced.
func TestUnsyncedSurvivesADaemonRestart(t *testing.T) {
	t.Parallel()
	file := filepath.Join(t.TempDir(), "unsynced")
	askUnsynced(t, file, `{"op":"unsynced","add":["a1","b2"]}`)
	got := askUnsynced(t, file, `{"op":"unsynced"}`)
	if !reflect.DeepEqual(got, []any{"a1", "b2"}) {
		t.Fatalf("a new daemon read %v", got)
	}
	if got := askUnsynced(t, file, `{"op":"unsynced","remove":["a1","b2"]}`); len(got) != 0 {
		t.Fatalf("clear left %v", got)
	}
	if _, err := os.Stat(file); !os.IsNotExist(err) {
		t.Fatalf("an empty list left the file: %v", err)
	}
}
