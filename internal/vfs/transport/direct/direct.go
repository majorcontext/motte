// Package direct is the transport that serves merged.FS in the process. It has no kernel interface, so it runs on
// every operating system.
package direct

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"go.majorcontext.com/motte/internal/vfs/ctl"
	"go.majorcontext.com/motte/internal/vfs/lower"
	"go.majorcontext.com/motte/internal/vfs/merged"
	telemetry "go.majorcontext.com/motte/internal/vfs/tel"
	"go.majorcontext.com/motte/internal/vfs/transport"
	"go.majorcontext.com/motte/internal/vfs/upperstore"
)

// Transport attaches a workspace as a merged.FS. Merged holds the options of merged.Open that the workspace does
// not decide: Attach fills what it leaves empty. The upper store lives in StateDir/upper on the disk of the
// operating system, and the base is the tree of the base commit.
type Transport struct {
	Merged merged.Options
}

var (
	_ transport.Transport = Transport{}
	_ transport.Reclaimer = Transport{}
)

func (t Transport) Attach(ctx context.Context, w transport.Workspace) (transport.Attachment, error) {
	o := t.Merged
	if w.Host != nil {
		if err := w.Host.Prepare(); err != nil {
			closeHost(w)
			return nil, err
		}
		if err := w.Host.Open(); err != nil {
			closeHost(w)
			return nil, err
		}
	}
	var base *lower.VFS
	if o.Base == nil {
		tree, when, err := w.Cache.Store.Commit(ctx, w.Base)
		if err != nil {
			closeHost(w)
			return nil, err
		}
		if base, err = lower.New(ctx, lower.Config{Store: w.Cache.Store, Cache: w.Cache, Tree: tree, TreeTime: when, UID: w.UID, GID: w.GID, Clock: w.Clock, Telemetry: w.Telemetry}); err != nil {
			closeHost(w)
			return nil, err
		}
		o.Base = base
	}
	if o.Disk == nil {
		o.Disk = upperstore.OSDisk{}
	}
	if o.Dir == "" {
		o.Dir, o.Root = filepath.Join(w.StateDir, "upper"), w.StateDir
	}
	if o.Boot == "" {
		var b [8]byte
		_, _ = rand.Read(b[:])
		o.Boot = hex.EncodeToString(b[:])
	}
	if o.Clock == nil {
		o.Clock = w.Clock
	}
	if o.UID == 0 && o.GID == 0 {
		o.UID, o.GID = w.UID, w.GID
	}
	f, err := merged.Open(ctx, o)
	if err != nil {
		if base != nil {
			base.Close()
		}
		closeHost(w)
		return nil, err
	}
	a := &Attachment{fs: f, base: base, host: w.Host, tel: w.Telemetry, boot: o.Boot}
	if w.Host == nil {
		return a, nil
	}
	if err := w.Host.Listen(); err != nil {
		return nil, a.abort(ctx, fmt.Errorf("control socket: %w", err))
	}
	w.Host.Serve(a)
	return a, nil
}

func closeHost(w transport.Workspace) {
	if w.Host != nil {
		w.Host.Close()
	}
}

func (a *Attachment) abort(ctx context.Context, err error) error {
	if a.host != nil {
		a.host.Stop()
	}
	if derr := a.fs.Detach(ctx); derr != nil {
		err = errors.Join(err, derr)
	}
	if a.base != nil {
		a.base.Close()
	}
	if a.host != nil {
		a.host.Close()
	}
	return err
}

// Release unmounts nothing: no kernel state outlives the process.
func (Transport) Release(_ context.Context, w transport.Workspace) (bool, error) {
	_, err := os.Stat(w.StateDir)
	return err == nil, nil
}

func (Transport) Remove(_ context.Context, w transport.Workspace) error {
	return os.RemoveAll(w.StateDir)
}

type Attachment struct {
	fs   *merged.FS
	base *lower.VFS
	host transport.Host
	tel  telemetry.Telemetry
	boot string

	mu   sync.Mutex
	done bool
}

var (
	_ transport.Attachment = (*Attachment)(nil)
	_ ctl.MergedView       = (*Attachment)(nil)
)

func (a *Attachment) FS() *merged.FS { return a.fs }

// Boot is the boot ID of the daemon process, the first half of the change token.
func (a *Attachment) Boot() string { return a.boot }

func (a *Attachment) Path() string { return "" }

func (a *Attachment) Barrier(ctx context.Context) error { return a.fs.Sync(ctx) }

// Detach flushes the upper store and releases it in one step of the store. When that fails nothing is closed, the
// attachment stays served and the next call returns the failure again. Only after it succeeds does Detach stop the
// control socket and close the base and the node cache.
func (a *Attachment) Detach(ctx context.Context) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.done {
		return nil
	}
	if err := a.fs.Detach(ctx); err != nil {
		return err
	}
	if err := a.fs.Health(); err != nil {
		a.tel.LogError(ctx, "the last checkpoint of the upper store failed", err)
	}
	if a.host != nil {
		a.host.Stop()
	}
	if a.base != nil {
		a.base.Close()
	}
	if a.host != nil {
		a.host.Close()
	}
	a.done = true
	return nil
}

func (a *Attachment) BaseTree() string { return a.fs.BaseTree() }

func (a *Attachment) MergedView() {}

func (a *Attachment) Token(skip []string) (ctl.Token, error) { return a.fs.Token(skip) }

func (a *Attachment) Dirty(ctx context.Context, skip []string) ([]ctl.DirtyEntry, ctl.Token, error) {
	return a.fs.Dirty(ctx, skip)
}

func (a *Attachment) Changes(ctx context.Context) ([]ctl.ChangeEntry, ctl.Token, error) {
	return a.fs.Changes(ctx)
}

func (a *Attachment) Stats() ctl.Stats                { return a.fs.Stats() }
func (a *Attachment) CallStats() *telemetry.CallStats { return a.fs.CallStats() }
