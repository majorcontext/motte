// Package direct is the transport that serves merged.FS in the process. It has no kernel interface, so it runs on
// every operating system.
package direct

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"path/filepath"
	"sync"

	"github.com/majorcontext/motte/internal/vfs/ctl"
	"github.com/majorcontext/motte/internal/vfs/lower"
	"github.com/majorcontext/motte/internal/vfs/merged"
	"github.com/majorcontext/motte/internal/vfs/transport"
	"github.com/majorcontext/motte/internal/vfs/upperstore"
)

// Transport attaches a workspace as a merged.FS. Merged holds the options of merged.Open that the workspace does
// not decide: Attach fills what it leaves empty. The upper store lives in StateDir/upper on the disk of the
// operating system, and the base is the tree of the base commit.
type Transport struct {
	Merged merged.Options
}

var _ transport.Transport = Transport{}

// Attach opens the base tree and the upper store of w.
func (t Transport) Attach(ctx context.Context, w transport.Workspace) (transport.Attachment, error) {
	o := t.Merged
	var base *lower.VFS
	if o.Base == nil {
		tree, when, err := w.Cache.Store.Commit(ctx, w.Base)
		if err != nil {
			return nil, err
		}
		if base, err = lower.New(ctx, lower.Config{Store: w.Cache.Store, Cache: w.Cache, Tree: tree, TreeTime: when, UID: w.UID, GID: w.GID, Clock: w.Clock, Telemetry: w.Telemetry}); err != nil {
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
		return nil, err
	}
	return &Attachment{fs: f, base: base}, nil
}

// Attachment is a workspace served in the process.
type Attachment struct {
	fs   *merged.FS
	base *lower.VFS

	once sync.Once
	err  error
}

var _ transport.Attachment = (*Attachment)(nil)

// FS is the merged view that the attachment serves.
func (a *Attachment) FS() *merged.FS { return a.fs }

func (a *Attachment) Path() string { return "" }

func (a *Attachment) Barrier(ctx context.Context) error { return a.fs.Sync(ctx) }

// Detach flushes the upper store, releases it and closes the base that Attach opened.
func (a *Attachment) Detach(ctx context.Context) error {
	a.once.Do(func() {
		a.err = a.fs.Detach(ctx)
		if a.base != nil {
			a.base.Close()
		}
	})
	return a.err
}

func (a *Attachment) BaseTree() string { return a.fs.BaseTree() }

func (a *Attachment) Token() (ctl.Token, error) { return a.fs.Token() }

func (a *Attachment) Dirty(ctx context.Context) ([]ctl.DirtyEntry, ctl.Token, error) {
	return a.fs.Dirty(ctx)
}

func (a *Attachment) Changes(ctx context.Context) ([]ctl.ChangeEntry, ctl.Token, error) {
	return a.fs.Changes(ctx)
}

func (a *Attachment) Stats() ctl.Stats { return a.fs.Stats() }
