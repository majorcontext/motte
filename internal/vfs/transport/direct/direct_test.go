package direct_test

import (
	"errors"
	"sync/atomic"
	"testing"

	"github.com/majorcontext/motte/internal/vfs/merged"
	"github.com/majorcontext/motte/internal/vfs/transport"
	"github.com/majorcontext/motte/internal/vfs/transport/direct"
	"github.com/majorcontext/motte/internal/vfs/transport/transporttest"
	"github.com/majorcontext/motte/internal/vfs/upperstore"
)

type faultDisk struct {
	upperstore.OSDisk
	armed atomic.Bool
}

func (d *faultDisk) Point(name string) error {
	if d.armed.Load() && name == upperstore.PointBeforeSegmentFsync {
		return errors.New("injected fsync failure")
	}
	return nil
}

type faulty struct {
	direct.Transport
	disk *faultDisk
}

func (f faulty) FailDetach(*testing.T, transport.Attachment) func() {
	f.disk.armed.Store(true)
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
	es, _, err := attach("b2").Dirty(t.Context())
	if err != nil || len(es) != 1 || es[0].Path != "n" {
		t.Fatalf("after the power loss the dirty set is %+v, %v, want n", es, err)
	}
}
