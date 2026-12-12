//go:build linux && (amd64 || arm64)

package fuseoverlay_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"

	"golang.org/x/sys/unix"

	"go.majorcontext.com/motte/internal/vfs/store"
	"go.majorcontext.com/motte/internal/vfs/transport"
	"go.majorcontext.com/motte/internal/vfs/transport/fuseoverlay"
	"go.majorcontext.com/motte/internal/vfs/transport/transporttest"
)

const fuseConnections = "/sys/fs/fuse/connections"

func mountFusectl(t *testing.T) {
	t.Helper()
	switch err := unix.Mount("none", fuseConnections, "fusectl", 0, ""); {
	case err == nil:
		t.Cleanup(func() { _ = unix.Unmount(fuseConnections, 0) })
	case !errors.Is(err, unix.EBUSY):
		t.Fatalf("mount fusectl: %v", err)
	}
}

func connectionOf(t *testing.T, dir string) string {
	t.Helper()
	var st unix.Stat_t
	if err := unix.Stat(dir, &st); err != nil {
		t.Fatal(err)
	}
	return filepath.Join(fuseConnections, strconv.Itoa(int(unix.Minor(st.Dev))), "waiting")
}

func awaitParked(t *testing.T, waiting string) {
	t.Helper()
	for i := 0; ; i++ {
		b, err := os.ReadFile(waiting)
		if err != nil {
			t.Fatal(err)
		}
		if n, _ := strconv.Atoi(strings.TrimSpace(string(b))); n > 0 {
			return
		}
		if i > 1<<22 {
			t.Fatalf("no request waits on %s after %d checks", waiting, i)
		}
		runtime.Gosched()
	}
}

func TestRequestsThatTheExportParkedCompleteOnTheNewTransportAfterStart(t *testing.T) {
	t.Parallel()
	requireFuse(t)
	mountFusectl(t)
	ctx := t.Context()
	w := transporttest.NewWorkspace(t, map[string]string{"a": "A", "d/e/x": "X"})
	tree, _, err := w.Cache.Trees.Commit(ctx, w.Cache.Store, w.Base)
	if err != nil {
		t.Fatal(err)
	}
	for p, body := range map[string]string{"base": w.Base.String(), "upper/seed": "s", "layers": strings.Repeat("0", 64) + " tree " + tree.String()} {
		if err := os.MkdirAll(filepath.Dir(filepath.Join(w.StateDir, p)), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(w.StateDir, p), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	cold := w
	cold.Cache = store.NewCache(w.Cache.Store, t.TempDir())
	a, b := &fuseoverlay.Transport{Intree: true}, &fuseoverlay.Transport{Intree: true}
	att, err := a.Attach(ctx, w)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = att.Detach(context.Background()) })
	held, err := os.Open(filepath.Join(att.Path(), "d/e/x"))
	if err != nil {
		t.Fatal(err)
	}
	lowerWaiting, layerWaiting := connectionOf(t, filepath.Join(w.StateDir, "lower")), connectionOf(t, filepath.Join(w.StateDir, "layer0"))
	var x *fuseoverlay.Export
	var ad *fuseoverlay.Adopted
	started := false
	t.Cleanup(func() {
		_ = held.Close()
		switch {
		case ad != nil && started:
			_ = x.Done()
			_ = ad.Attachments[w.StateDir].Detach(context.Background())
		case ad != nil:
			_ = ad.Abandon()
			_ = x.Rollback()
		case x != nil:
			_ = x.Rollback()
		}
	})
	if x, err = a.ExportLowers(ctx); err != nil {
		t.Fatal(err)
	}
	paths := []string{filepath.Join(att.Path(), "a"), filepath.Join(w.StateDir, "layer0", "a")}
	read := make(chan string, len(paths))
	for _, p := range paths {
		go func() {
			b, err := os.ReadFile(p)
			if err != nil {
				b = []byte(err.Error())
			}
			read <- string(b)
		}()
	}
	awaitParked(t, lowerWaiting)
	awaitParked(t, layerWaiting)
	adoptCtx, cancel := context.WithCancel(ctx)
	ad, err = b.AdoptLowers(adoptCtx, x.Lowers, func(string) (transport.Workspace, error) { return cold, nil })
	cancel()
	if err != nil {
		t.Fatal(err)
	}
	if err := ad.Attachments[w.StateDir].Detach(ctx); !errors.Is(err, transport.ErrUnavailable) {
		t.Fatalf("Detach before Start = %v, want ErrUnavailable", err)
	}
	select {
	case got := <-read:
		t.Fatalf("a request that the export parked answered %q before Start", got)
	default:
	}
	started = true
	ad.Start()
	for range paths {
		if got := <-read; got != "A" {
			t.Fatalf("a parked read answered %q, want A", got)
		}
	}
	got := make([]byte, 1)
	if _, err := held.ReadAt(got, 0); err != nil || string(got) != "X" {
		t.Fatalf("a handle that moved read %q, %v: the receiver must rebuild d and d/e from the replayed log under the context that it keeps, with a cold tree cache, after the adopt context ended", got, err)
	}
	_ = held.Close()
	if err := x.Done(); err != nil {
		t.Fatal(err)
	}
	if err := ad.Attachments[w.StateDir].Detach(ctx); err != nil {
		t.Fatal(err)
	}
}
