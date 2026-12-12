//go:build linux && (amd64 || arm64)

package csi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"go.majorcontext.com/motte/internal/vfs/lower"
	"go.majorcontext.com/motte/internal/vfs/transport"
)

// LowerTransport is the part of a transport that moves the lowers of every volume to another process.
type LowerTransport interface {
	transport.Transport
	ExportGroup(ctx context.Context) (lower.GroupExport, error)
	AdoptGroup(ctx context.Context, meta []byte, items []lower.GroupItem, resolve func(volumeID string) (transport.Workspace, error)) (lower.Adopted, map[string]transport.Attachment, error)
}

// VolumeRecord is what the new process needs to rebuild one volume. Epoch is the value at the export; the new process
// owns it from SERVING on.
type VolumeRecord struct {
	ID        string            `json:"id"`
	Workspace bool              `json:"workspace,omitempty"`
	Target    string            `json:"target"`
	Attrs     map[string]string `json:"attrs"`
	CtlDir    string            `json:"ctl_dir"`
	Epoch     uint64            `json:"epoch,omitempty"`
}

// listenerEntry names a passed listener. Item is its index among the items of the group, after the items of the
// transport; Path is where the old process publishes the socket.
type listenerEntry struct {
	Kind string `json:"kind"`
	Item int    `json:"item"`
	Path string `json:"path"`
}

const listenerCSI = "csi"

type takeoverPlan struct {
	Volumes   []VolumeRecord  `json:"volumes"`
	Transport []byte          `json:"transport"`
	Listeners []listenerEntry `json:"listeners,omitempty"`
}

// records lists the volumes for an export, in the order of their IDs. It refuses a volume that a takeover cannot move.
func (p *NodePlugin) records() ([]VolumeRecord, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	var recs []VolumeRecord
	for id, v := range p.vols {
		switch {
		case v.repos != nil:
			return nil, fmt.Errorf("the volume %s is a repos volume", id)
		case !v.ready || v.rec == nil:
			return nil, fmt.Errorf("the volume %s is not ready", id)
		}
		r := VolumeRecord{ID: id, Target: v.rec.target, Attrs: v.rec.attrs, CtlDir: v.rec.ctlDir}
		if v.lay != nil {
			r.Workspace, r.Epoch = true, v.lay.epoch.Load()
		}
		recs = append(recs, r)
	}
	slices.SortFunc(recs, func(a, b VolumeRecord) int { return strings.Compare(a.ID, b.ID) })
	return recs, nil
}

type groupExport struct {
	p *NodePlugin
	lower.GroupExport
	meta []byte
	tok  uint64
	// lis is the duplicate of the csi.sock listener that travels as the last item, or nil when the new process did not
	// ask or this process serves no socket.
	lis   *os.File
	ln    *parkListener
	items []lower.GroupItem
	mu    sync.Mutex
	over  bool
}

var errExportEnded = errors.New("csi: the export has ended")

func (g *groupExport) Meta() []byte { return g.meta }

func (g *groupExport) Items() []lower.GroupItem {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.items == nil {
		g.items = slices.Clone(g.GroupExport.Items())
		if g.lis != nil {
			g.items = append(g.items, lower.GroupItem{Files: []*os.File{g.lis}})
		}
	}
	return g.items
}

// Park stops this process from accepting on csi.sock after READY and before GO. A connect then waits in the backlog and
// the new process accepts it after SERVING.
func (g *groupExport) Park(ctx context.Context) error {
	if g.lis == nil {
		return nil
	}
	return g.ln.park(ctx)
}

// Unpark serves csi.sock again. The group server calls it only on a failure before GO.
func (g *groupExport) Unpark() {
	if g.lis != nil {
		g.ln.unpark()
	}
}

// release closes the duplicate of the listener, which the old process no longer needs after SERVING or on a rollback.
// A rollback serves the path again; after SERVING the new process owns it, and this process must leave it in place.
func (g *groupExport) release(serve bool) {
	if g.lis == nil {
		return
	}
	_ = g.lis.Close()
	g.ln.keepPath(!serve)
}

// end makes the first Rollback or Done the terminal decision of the export.
func (g *groupExport) end() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.over {
		return errExportEnded
	}
	g.over = true
	return nil
}

// Rollback releases the freeze of this export and the epochs, and returns the answer of the transport, also when the
// transport resumed the lowers but reported an error: a lower that does not serve gains nothing from a frozen plugin.
// After Done or a second Rollback it returns an error and leaves the freeze as it is.
func (g *groupExport) Rollback() error {
	if err := g.end(); err != nil {
		return err
	}
	err := g.GroupExport.Rollback()
	g.release(true)
	g.p.unfreeze(g.tok)
	return err
}

// Done ends the export for good: the old plugin stays frozen until it ends. When the listener moved, the old plugin
// stops serving, which closes the connections that it accepted, and the kubelet reconnects to the new process.
func (g *groupExport) Done() error {
	if err := g.end(); err != nil {
		return err
	}
	err := g.GroupExport.Done()
	if g.lis != nil {
		g.release(false)
		g.p.mu.Lock()
		srv := g.p.srv
		g.p.mu.Unlock()
		srv.Stop()
	}
	return err
}

// exportGroup freezes the plugin, refuses what a takeover cannot move before it drains anything, and exports the
// lowers. The plugin stays frozen until Rollback, and for good after Done.
func (p *NodePlugin) exportGroup(ctx context.Context, listeners bool) (lower.GroupExport, error) {
	lt, ok := p.Transport.(LowerTransport)
	if !ok {
		return nil, errors.New("the transport cannot export its lowers")
	}
	if err := p.refuseRepos(); err != nil {
		return nil, err
	}
	fctx, cancel := context.WithTimeout(ctx, lower.GroupFreezeWait)
	tok, err := p.freeze(fctx)
	cancel()
	if err != nil {
		return nil, err
	}
	if err := p.checkPlan(); err != nil {
		p.unfreeze(tok)
		return nil, err
	}
	p.freezeEpochs()
	x, err := lt.ExportGroup(ctx)
	if err != nil {
		p.unfreeze(tok)
		return nil, err
	}
	recs, err := p.records()
	var lis *os.File
	var ln *parkListener
	var entries []listenerEntry
	if err == nil && listeners {
		lis, ln, entries, err = p.csiListener(len(x.Items()))
	}
	var meta []byte
	if err == nil {
		meta, err = json.Marshal(takeoverPlan{Volumes: recs, Transport: x.Meta(), Listeners: entries})
	}
	if err == nil && len(meta) > lower.GroupMetaMax {
		err = fmt.Errorf("the plan is %d bytes, over %d", len(meta), lower.GroupMetaMax)
	}
	if err != nil {
		err = errors.Join(err, x.Rollback())
		if lis != nil {
			_ = lis.Close()
			ln.keepPath(false)
		}
		p.unfreeze(tok)
		return nil, err
	}
	return &groupExport{p: p, GroupExport: x, meta: meta, tok: tok, lis: lis, ln: ln}, nil
}

// csiListener duplicates the listener of csi.sock for the new process. It returns nothing when this process serves no
// absolute socket path, and the new process then binds its own. The old process must not unlink the path when it ends,
// because the new process serves it.
func (p *NodePlugin) csiListener(transportItems int) (*os.File, *parkListener, []listenerEntry, error) {
	p.mu.Lock()
	ln, socket := p.ln, p.socket
	p.mu.Unlock()
	if ln == nil || socket == "" {
		return nil, nil, nil, nil
	}
	f, err := ln.dup()
	if err != nil {
		return nil, nil, nil, err
	}
	ln.keepPath(true)
	return f, ln, []listenerEntry{{Kind: listenerCSI, Item: transportItems, Path: socket}}, nil
}

// refuseRepos refuses a repos volume before the freeze waits for anything.
func (p *NodePlugin) refuseRepos() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	for id, v := range p.vols {
		if v.repos != nil {
			return fmt.Errorf("the volume %s is a repos volume", id)
		}
	}
	return nil
}

// checkPlan refuses what a takeover cannot move, and a plan that its frame cannot hold, before any drain.
func (p *NodePlugin) checkPlan() error {
	recs, err := p.records()
	if err != nil {
		return err
	}
	b, err := json.Marshal(recs)
	if err != nil {
		return err
	}
	if len(b) > lower.GroupMetaMax {
		return fmt.Errorf("the volume records are %d bytes, over %d", len(b), lower.GroupMetaMax)
	}
	return nil
}

// TakeoverServer answers a new process at the handoff socket. It does not know the socket.
func (p *NodePlugin) TakeoverServer(logf func(format string, args ...any)) *lower.GroupServer {
	return &lower.GroupServer{Hello: lower.NewGroupHello(), Export: p.exportGroup, Logf: logf}
}

// Rebuilder gives the new process the workspace of each volume that it adopts, and takes the result after the new
// process started to serve.
type Rebuilder interface {
	// Check refuses a record before anything is adopted.
	Check(rec VolumeRecord) error
	Workspace(ctx context.Context, rec VolumeRecord) (transport.Workspace, error)
	Adopted(recs []VolumeRecord, atts map[string]transport.Attachment)
	// Release frees what Workspace built when the takeover did not end in Adopted.
	Release()
}

type adoptedGroup struct {
	ad   lower.Adopted
	rb   Rebuilder
	p    *NodePlugin
	recs []VolumeRecord
	atts map[string]transport.Attachment
	// ln is the listener of csi.sock that the old process passed, or nil when the new process asked for none. Start hands
	// it to Serve.
	ln *passedListener
}

func (a *adoptedGroup) Start() {
	a.ad.Start()
	a.rb.Adopted(a.recs, a.atts)
	if a.ln != nil {
		a.p.mu.Lock()
		a.p.passed = a.ln
		a.p.mu.Unlock()
	}
}

func (a *adoptedGroup) Abandon() error {
	if a.ln != nil {
		_ = a.ln.ln.Close()
	}
	return a.ad.Abandon()
}

// takeEndpoint turns the listener item of the plan into the listener of csi.sock, and returns the items that belong to
// the transport. The plan comes from another process: when this process asks for the listener it needs exactly one, at
// the last item, published at its own socket, and a descriptor that is not a listening stream socket refuses the whole
// takeover before READY. A sender that passes none is refused too, because this process would have no endpoint to serve
// and must not bind one beside a live process. A process that asks for none gets none.
func (p *NodePlugin) takeEndpoint(socket string, pl takeoverPlan, items []lower.GroupItem) (*passedListener, []lower.GroupItem, error) {
	asked := filepath.IsAbs(socket)
	if !asked || len(pl.Listeners) == 0 {
		if asked || len(pl.Listeners) != 0 {
			return nil, nil, fmt.Errorf("the takeover plan passes %d listeners and this process asked for %v", len(pl.Listeners), asked)
		}
		return nil, items, nil
	}
	n := len(items) - len(pl.Listeners)
	e := pl.Listeners[0]
	if len(pl.Listeners) != 1 || n < 0 || e.Kind != listenerCSI || e.Item != n {
		return nil, nil, fmt.Errorf("the takeover plan passes %d listeners for %d items", len(pl.Listeners), len(items))
	}
	it := items[n]
	if len(it.Files) != 1 || len(it.State) != 0 {
		return nil, nil, fmt.Errorf("the listener item carries %d descriptors and %d bytes of state", len(it.Files), len(it.State))
	}
	ln, err := adoptListener(it.Files[0], e.Path, filepath.Clean(socket))
	return ln, items[:n], err
}

// RequestTakeover takes the volumes of the process that serves the handoff socket at path, and the listener of the
// socket csi.sock when socket is an absolute path and the old process passes it. It reports false with no error when
// nobody serves the handoff socket; the caller then binds the socket itself, with Serve. When the old process passes no
// listener, or refuses the takeover, the call reports the refusal as an error before READY, the old process serves on,
// and the caller takes the cold path. The plugin answers Aborted to publishes and unpublishes until the takeover ended.
func (p *NodePlugin) RequestTakeover(ctx context.Context, path, socket string, rb Rebuilder) (bool, error) {
	lt, ok := p.Transport.(LowerTransport)
	if !ok {
		return false, errors.New("the transport cannot adopt lowers")
	}
	tok, err := p.freeze(ctx)
	if err != nil {
		return false, err
	}
	defer p.unfreeze(tok)
	p.mu.Lock()
	n := len(p.vols)
	p.mu.Unlock()
	if n != 0 {
		return false, fmt.Errorf("the plugin already serves %d volumes", n)
	}
	hello := lower.NewGroupHello()
	hello.Listener = filepath.IsAbs(socket)
	taken, err := lower.RequestGroupTakeover(ctx, path, hello, func(actx context.Context, meta []byte, items []lower.GroupItem) (lower.Adopted, error) {
		var pl takeoverPlan
		if err := json.Unmarshal(meta, &pl); err != nil {
			return nil, fmt.Errorf("the takeover plan: %w", err)
		}
		byDir, seen, owners := map[string]VolumeRecord{}, map[string]bool{}, map[string]bool{}
		for _, r := range pl.Volumes {
			if r.ID == "" || r.ID == "." || r.ID == ".." || strings.Contains(r.ID, "/") {
				return nil, fmt.Errorf("the takeover plan names the volume %q", r.ID)
			}
			if seen[r.ID] || r.Workspace && owners[r.CtlDir] {
				return nil, fmt.Errorf("the takeover plan repeats the volume %q or its control directory", r.ID)
			}
			if err := rb.Check(r); err != nil {
				return nil, err
			}
			seen[r.ID] = true
			if r.Workspace {
				owners[r.CtlDir] = true
				byDir[p.volDir(r.ID)] = r
			}
		}
		ln, items, err := p.takeEndpoint(socket, pl, items)
		if err != nil {
			return nil, err
		}
		abandon := func() {
			if ln != nil {
				_ = ln.ln.Close()
			}
		}
		resolve := func(dir string) (transport.Workspace, error) {
			r, ok := byDir[dir]
			if !ok {
				return transport.Workspace{}, fmt.Errorf("the takeover plan has no workspace volume for %s", dir)
			}
			return rb.Workspace(actx, r)
		}
		ad, byState, err := lt.AdoptGroup(actx, pl.Transport, items, resolve)
		if err != nil {
			abandon()
			return nil, err
		}
		atts := map[string]transport.Attachment{}
		for dir, r := range byDir {
			att, ok := byState[dir]
			if !ok {
				abandon()
				return nil, errors.Join(fmt.Errorf("the adopted lowers have no attachment for %s", filepath.Base(dir)), ad.Abandon())
			}
			atts[r.ID] = att
		}
		if len(byState) != len(atts) {
			abandon()
			return nil, errors.Join(errors.New("the adopted lowers hold more volumes than the plan"), ad.Abandon())
		}
		return &adoptedGroup{ad: ad, rb: rb, p: p, recs: pl.Volumes, atts: atts, ln: ln}, nil
	}, lower.WithGroupLog(p.logf))
	if !taken {
		rb.Release()
	}
	return taken, err
}

func (p *NodePlugin) logf(format string, args ...any) {
	if p.Logger != nil {
		p.Logger.Warn(fmt.Sprintf(format, args...))
	}
}
