package direct_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/majorcontext/motte/internal/vfs/ctl"
	"github.com/majorcontext/motte/internal/vfs/merged"
	telemetry "github.com/majorcontext/motte/internal/vfs/tel"
	"github.com/majorcontext/motte/internal/vfs/transport"
	"github.com/majorcontext/motte/internal/vfs/transport/direct"
	"github.com/majorcontext/motte/internal/vfs/transport/transporttest"
	"github.com/majorcontext/motte/internal/vfs/upperstore"
)

// faultDisk fails every flush from the failAt-th segment fsync on. A failAt of 0 never fails. after runs once, in
// the same goroutine, when a segment fsync succeeds.
type faultDisk struct {
	upperstore.OSDisk
	mu        sync.Mutex
	syncs     int
	failAt    int
	after     func()
	failPoint string
}

func (d *faultDisk) Point(name string) error {
	d.mu.Lock()
	var run func()
	failed := false
	switch name {
	case upperstore.PointBeforeSegmentFsync:
		d.syncs++
		failed = d.failAt > 0 && d.syncs >= d.failAt
	case upperstore.PointAfterSegmentFsync:
		run, d.after = d.after, nil
	}
	failed = failed || (d.failPoint != "" && name == d.failPoint)
	d.mu.Unlock()
	if failed {
		return errors.New("injected fsync failure")
	}
	if run != nil {
		run()
	}
	return nil
}

type faulty struct {
	direct.Transport
	disk *faultDisk
}

// FailDetach lets the flush of the Barrier succeed and fails the one after it, which is the final flush of Detach.
func (f faulty) FailDetach(*testing.T, transport.Attachment) func() {
	f.disk.mu.Lock()
	f.disk.failAt = f.disk.syncs + 2
	f.disk.mu.Unlock()
	return nil
}

func TestTransportConformance(t *testing.T) {
	t.Parallel()
	transporttest.Run(t, func(*testing.T) transport.Transport {
		d := &faultDisk{}
		return faulty{direct.Transport{Merged: merged.Options{Disk: d}}, d}
	})
}

// A Barrier that returns without flushing the upper store loses an acknowledged write at a power loss.
func TestBarrierMakesAWriteSurvivePowerLoss(t *testing.T) {
	t.Parallel()
	disk := upperstore.NewFakeDisk()
	w := transporttest.NewWorkspace(t, nil)
	attach := func(boot string) *direct.Attachment {
		att, err := direct.Transport{Merged: merged.Options{Disk: disk, Dir: "/u", Boot: boot}}.Attach(t.Context(), w)
		if err != nil {
			t.Fatal(err)
		}
		return att.(*direct.Attachment)
	}
	a := attach("b1")
	e, err := a.FS().Create(t.Context(), merged.RootHandle, "n", 0o644)
	if err == nil {
		_, err = a.FS().Write(t.Context(), e.Handle, 0, []byte("bytes"))
	}
	if err == nil {
		err = a.Barrier(t.Context())
	}
	if err != nil {
		t.Fatal(err)
	}
	disk.Crash(upperstore.DropUnflushed, 1)
	disk.Restart()
	es, _, err := attach("b2").Dirty(t.Context(), nil)
	if err != nil || len(es) != 1 || es[0].Path != "n" {
		t.Fatalf("after the power loss the dirty set is %+v, %v, want n", es, err)
	}
}

// A mutation that lands between the flush and the release of a Detach, and a flush that then fails, must leave the
// lock held: a second attachment of the same state would otherwise open a store with an unflushed record.
func TestDetachRacedByAMutationKeepsTheLockWhenTheFlushFails(t *testing.T) {
	t.Parallel()
	d := &faultDisk{}
	w := transporttest.NewWorkspace(t, nil)
	w.StateDir = t.TempDir()
	tr := direct.Transport{Merged: merged.Options{Disk: d}}
	att, err := tr.Attach(t.Context(), w)
	if err != nil {
		t.Fatal(err)
	}
	a := att.(*direct.Attachment)
	if _, err := a.FS().Create(t.Context(), merged.RootHandle, "n", 0o644); err != nil {
		t.Fatal(err)
	}
	d.mu.Lock()
	d.after = func() {
		_, _ = a.FS().Create(t.Context(), merged.RootHandle, "late", 0o644)
		d.mu.Lock()
		d.failAt = d.syncs + 1
		d.mu.Unlock()
	}
	d.mu.Unlock()
	if err := a.Detach(t.Context()); err == nil {
		return
	}
	if err := a.Detach(t.Context()); err == nil {
		t.Fatal("a repeated Detach answered nil after the flush failed")
	}
	if _, err := tr.Attach(t.Context(), w); err == nil {
		t.Fatal("a second attachment opened the state while the first still holds unflushed records")
	}
}

// A checkpoint that failed and was not retried does not fail Detach, because the journal holds every record, but
// Detach reports the failure once.
func TestDetachLogsTheFailureOfTheLastCheckpointOnce(t *testing.T) {
	t.Parallel()
	d := &faultDisk{failPoint: upperstore.PointBeforeSnapshotRename}
	w := transporttest.NewWorkspace(t, nil)
	w.StateDir = t.TempDir()
	var logs bytes.Buffer
	w.Telemetry.Logger = slog.New(slog.NewTextHandler(&logs, nil))
	att, err := direct.Transport{Merged: merged.Options{Disk: d}}.Attach(t.Context(), w)
	if err != nil {
		t.Fatal(err)
	}
	a := att.(*direct.Attachment)
	if _, err := a.FS().Create(t.Context(), merged.RootHandle, "n", 0o644); err != nil {
		t.Fatal(err)
	}
	if err := a.FS().Checkpoint(); err == nil {
		t.Fatal("the checkpoint did not fail")
	}
	for range 2 {
		if err := a.Detach(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if n := strings.Count(logs.String(), "the last checkpoint of the upper store failed"); n != 1 {
		t.Fatalf("the failure was logged %d times: %q", n, logs.String())
	}
}

type serveHost struct{ served ctl.Workspace }

func (*serveHost) Prepare() error            { return nil }
func (*serveHost) Open() error               { return nil }
func (*serveHost) Listen() error             { return nil }
func (h *serveHost) Serve(w ctl.Workspace)   { h.served = w }
func (*serveHost) SetLayers(ctl.LayerPacker) {}
func (*serveHost) Stop()                     {}
func (*serveHost) Close()                    {}

// A served workspace that hides the recorder of its base makes the control server skip the call statistics.
func TestServedWorkspaceReportsCallStats(t *testing.T) {
	t.Parallel()
	h := &serveHost{}
	w := transporttest.NewWorkspace(t, nil)
	w.Host = h
	att, err := direct.Transport{}.Attach(t.Context(), w)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = att.Detach(context.Background()) })
	cs, ok := h.served.(interface{ CallStats() *telemetry.CallStats })
	if !ok || cs.CallStats() == nil {
		t.Fatalf("served workspace %T has no call statistics", h.served)
	}
}
