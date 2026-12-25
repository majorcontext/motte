//go:build linux && (amd64 || arm64)

package csi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"

	"go.majorcontext.com/motte/internal/vfs/ctlhost"
	"go.majorcontext.com/motte/internal/vfs/lower"
	"go.majorcontext.com/motte/internal/vfs/transport"
	volattr "go.majorcontext.com/motte/volume"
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
	Repos     bool              `json:"repos,omitempty"`
	Target    string            `json:"target"`
	Attrs     map[string]string `json:"attrs"`
	CtlDir    string            `json:"ctl_dir"`
	Epoch     uint64            `json:"epoch,omitempty"`
}

// listenerEntry names a passed listener. Item is its index among the items of the group, after the items of the
// transport; Path is where the old process publishes the socket, and Volume is the workspace volume of a control socket.
type listenerEntry struct {
	Kind   string `json:"kind"`
	Item   int    `json:"item"`
	Path   string `json:"path"`
	Volume string `json:"volume,omitempty"`
	// Dev and Ino name the file that the old process bound or adopted at Path. The new process serves the descriptor only
	// while the path still holds that file, and never compares the bound name.
	Dev uint64 `json:"dev"`
	Ino uint64 `json:"ino"`
	// Instance is the whoami instance of a control host, so that a client that bound it reconnects to the same daemon.
	Instance string `json:"instance,omitempty"`
}

const (
	listenerCSI = "csi"
	listenerCtl = "ctl"
)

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
		case !v.ready || v.rec == nil:
			return nil, fmt.Errorf("the volume %s is not ready", id)
		}
		r := VolumeRecord{ID: id, Repos: v.repos != nil, Target: v.rec.target, Attrs: v.rec.attrs, CtlDir: v.rec.ctlDir}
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
	// repos holds the drained repos volumes, in the order of their IDs.
	repos []reposExport
	eps   []endpoint
	items []lower.GroupItem
	mu    sync.Mutex
	over  bool
	// unfence ends the count that makes Serve wait for this export; it runs once.
	unfence func()
}

// endpoint is a listener that moves with the group: the duplicate that travels as an item, and what the old process does
// with its own listener. keep tells it whether a new process serves the socket path, so that it leaves the path in place.
type endpoint struct {
	file   *os.File
	park   func(context.Context) error
	unpark func()
	keep   func(bool)
	stop   func()
	// csi marks the endpoint of csi.sock, which stops last.
	csi bool
}

// releaseEndpoints closes the duplicates. A rollback serves the paths again; after SERVING the new process owns them,
// and this process must leave them in place.
func releaseEndpoints(eps []endpoint, serve bool) {
	for _, e := range eps {
		_ = e.file.Close()
		e.keep(!serve)
	}
}

var instanceName = regexp.MustCompile(`^[0-9a-f]{32}$`)

var errExportEnded = errors.New("csi: the export has ended")

func (g *groupExport) Meta() []byte { return g.meta }

func (g *groupExport) Items() []lower.GroupItem {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.items == nil {
		g.items = slices.Clone(g.GroupExport.Items())
		for _, x := range g.repos {
			g.items = append(g.items, x.Item())
		}
		for _, e := range g.eps {
			g.items = append(g.items, lower.GroupItem{Files: []*os.File{e.file}})
		}
	}
	return g.items
}

// Park stops this process from accepting on csi.sock and on every control socket after READY and before GO. A connect
// then waits in the backlog and the new process accepts it after SERVING.
func (g *groupExport) Park(ctx context.Context) error {
	for _, e := range g.eps {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := e.park(ctx); err != nil {
			return err
		}
	}
	return nil
}

// Unpark serves the sockets again. The group server calls it only on a failure before GO.
func (g *groupExport) Unpark() {
	for _, e := range g.eps {
		e.unpark()
	}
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
	err := errors.Join(g.GroupExport.Rollback(), rollbackRepos(g.repos))
	releaseEndpoints(g.eps, true)
	g.p.unfreeze(g.tok)
	g.unfence()
	return err
}

// Done ends the export for good: the old plugin stays frozen until it ends. When listeners moved, the old plugin stops
// serving on them without unlinking the paths, which closes the connections that it accepted, and the kubelet and the
// pods reconnect to the new process. The server of csi.sock stops last, after the hosts closed, so that the end of Serve
// shows that the old process gave the node cache up.
func (g *groupExport) Done() error {
	if err := g.end(); err != nil {
		return err
	}
	defer g.unfence()
	g.p.completed.Store(true)
	err := g.GroupExport.Done()
	for _, x := range g.repos {
		err = errors.Join(err, x.Done())
	}
	releaseEndpoints(g.eps, false)
	for _, e := range g.eps {
		if !e.csi {
			e.stop()
		}
	}
	g.p.closeHosts()
	for _, e := range g.eps {
		if e.csi {
			e.stop()
		}
	}
	return err
}

// exportGroup freezes the plugin, refuses what a takeover cannot move before it drains anything, and exports the
// lowers. The plugin stays frozen until Rollback, and for good after Done.
func (p *NodePlugin) exportGroup(ctx context.Context, listeners bool) (lower.GroupExport, error) {
	if err := p.beginExport(); err != nil {
		return nil, err
	}
	x, err := p.exportGroupFrozen(ctx, listeners)
	if err != nil {
		p.endExport()
		return nil, err
	}
	return x, nil
}

func (p *NodePlugin) exportGroupFrozen(ctx context.Context, listeners bool) (lower.GroupExport, error) {
	lt, ok := p.Transport.(LowerTransport)
	if !ok {
		return nil, errors.New("the transport cannot export its lowers")
	}
	if err := p.brokenVolumes(); err != nil {
		return nil, err
	}
	if _, err := p.reposMounts(); err != nil {
		return nil, err
	}
	fctx, cancel := context.WithTimeout(ctx, lower.GroupFreezeWait)
	defer cancel()
	tok, err := p.freeze(fctx)
	if err != nil {
		return nil, err
	}
	// A publish or an unpublish that ended while the freeze waited can have added a volume or left a server.
	rms, err := p.reposMounts()
	if err == nil {
		err = errors.Join(p.brokenVolumes(), p.checkPlan())
	}
	for _, m := range rms {
		if err == nil {
			err = m.Settle(fctx)
		}
	}
	if err != nil {
		p.unfreeze(tok)
		return nil, err
	}
	p.freezeEpochs()
	rxs, err := exportRepos(ctx, rms)
	if err != nil {
		p.unfreeze(tok)
		return nil, errors.Join(err, p.brokenVolumes())
	}
	x, err := lt.ExportGroup(ctx)
	if err != nil {
		err = errors.Join(err, p.brokenVolumes(), rollbackRepos(rxs))
		p.unfreeze(tok)
		return nil, err
	}
	recs, err := p.records()
	var eps []endpoint
	var entries []listenerEntry
	if err == nil && listeners {
		eps, entries, err = p.endpoints(len(x.Items()) + len(rxs))
	}
	var meta []byte
	if err == nil {
		meta, err = json.Marshal(takeoverPlan{Volumes: recs, Transport: x.Meta(), Listeners: entries})
	}
	if err == nil && len(meta) > lower.GroupMetaMax {
		err = fmt.Errorf("the plan is %d bytes, over %d", len(meta), lower.GroupMetaMax)
	}
	if err != nil {
		err = errors.Join(err, x.Rollback(), rollbackRepos(rxs))
		releaseEndpoints(eps, true)
		p.unfreeze(tok)
		return nil, err
	}
	return &groupExport{p: p, GroupExport: x, meta: meta, tok: tok, repos: rxs, eps: eps, unfence: sync.OnceFunc(p.endExport)}, nil
}

// brokenVolumes names every volume whose FUSE server ended, with its workspace and the mount of its pod: such a server
// cannot be drained, the volumes move together or not at all, and only a person can end the pod. It also names every
// directory with an unfinished unmount or a server that runs on, because only this process can finish it.
func (p *NodePlugin) brokenVolumes() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	var names []string
	for id, v := range p.vols {
		if v.rec != nil && v.lost() {
			names = append(names, fmt.Sprintf("%s (workspace %s, mounted at %s)", id, v.rec.attrs["workspace"], v.rec.target))
		}
	}
	var broken, left error
	if len(names) > 0 {
		slices.Sort(names)
		broken = fmt.Errorf("no takeover until these volumes are unpublished, because their FUSE servers ended: %s", strings.Join(names, ", "))
	}
	if dirs := p.unfinished(); len(dirs) > 0 {
		left = fmt.Errorf("no takeover until the teardown of these directories is finished: %s", strings.Join(dirs, ", "))
	}
	return errors.Join(broken, left)
}

// endpoints duplicates the listeners that move with the group: csi.sock, when this process serves an absolute socket
// path, and the control socket of each workspace volume. A new process asks for them and refuses the takeover when one
// is missing, so nothing here has a fallback. The entries list them in the order of the items, after the transport's.
func (p *NodePlugin) endpoints(transportItems int) (eps []endpoint, entries []listenerEntry, err error) {
	defer func() {
		if err != nil {
			releaseEndpoints(eps, true)
			eps, entries = nil, nil
		}
	}()
	add := func(e endpoint, en listenerEntry) error {
		if en.Dev == 0 && en.Ino == 0 {
			_ = e.file.Close()
			return fmt.Errorf("the endpoint %s has no recorded file", en.Path)
		}
		e.keep(true)
		eps = append(eps, e)
		en.Item = transportItems + len(eps) - 1
		entries = append(entries, en)
		return nil
	}
	p.mu.Lock()
	ln, srv, socket := p.ln, p.srv, p.socket
	var ids []string
	hosts := map[string]*ctlhost.Host{}
	for id, v := range p.vols {
		if v.lay != nil {
			ids, hosts[id] = append(ids, id), v.lay.host
		}
	}
	p.mu.Unlock()
	if ln != nil && socket != "" {
		f, err := ln.dup()
		if err != nil {
			return eps, entries, err
		}
		if err := add(endpoint{f, ln.park, ln.unpark, ln.keepPath, srv.Stop, true}, listenerEntry{Kind: listenerCSI, Path: socket, Dev: ln.id.dev, Ino: ln.id.ino}); err != nil {
			return eps, entries, err
		}
	}
	slices.Sort(ids)
	for _, id := range ids {
		h := hosts[id]
		f, err := h.Dup()
		if err != nil {
			return eps, entries, fmt.Errorf("the control socket of the volume %s: %w", id, err)
		}
		hid := h.ID()
		if err := add(endpoint{f, h.Park, h.Unpark, h.Handover, h.Stop, false}, listenerEntry{Kind: listenerCtl, Path: filepath.Clean(h.Sock), Volume: id, Dev: hid.Dev, Ino: hid.Ino, Instance: h.Srv.Instance()}); err != nil {
			return eps, entries, err
		}
	}
	return eps, entries, nil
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

// ControlListener is the control listener that the old process passed for a workspace volume, with the file that it was
// published as.
type ControlListener struct {
	Listener *net.UnixListener
	ID       ctlhost.FileID
	Instance string
}

// Rebuilder gives the new process the workspace of each volume that it adopts, and takes the result after the new
// process started to serve.
type Rebuilder interface {
	// Check refuses a record before anything is adopted.
	Check(rec VolumeRecord) error
	Workspace(ctx context.Context, rec VolumeRecord) (transport.Workspace, error)
	Adopted(recs []VolumeRecord, atts map[string]transport.Attachment, ctl map[string]ControlListener)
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
	// ctl holds the control listener of each workspace volume, by volume ID.
	ctl map[string]*passedListener
	// repos holds the adopted repos volumes.
	repos adoptedRepos
}

func (a *adoptedGroup) Start() {
	a.ad.Start()
	a.repos.start()
	ctl := map[string]ControlListener{}
	for id, l := range a.ctl {
		ctl[id] = ControlListener{Listener: l.ln, ID: ctlhost.FileID{Dev: l.id.dev, Ino: l.id.ino}, Instance: l.instance}
	}
	a.rb.Adopted(a.recs, a.atts, ctl)
	a.p.enterRepos(a.repos)
	if a.ln != nil {
		a.p.mu.Lock()
		a.p.passed = a.ln
		a.p.mu.Unlock()
	}
	a.p.startPromotion()
}

func (a *adoptedGroup) Abandon() error {
	if a.ln != nil {
		_ = a.ln.ln.Close()
	}
	for _, l := range a.ctl {
		_ = l.ln.Close()
	}
	return errors.Join(a.ad.Abandon(), a.repos.abandon())
}

// takeEndpoints turns the listener items of the plan into the listener of csi.sock and the control listener of each
// workspace record, and returns the items that belong to the transport. The plan comes from another process. When this
// process asks for listeners it needs exactly the entries that it serves, at the last items in order, each published at
// its own path: csi.sock at its socket, and the control socket of a workspace record at its control directory. A
// descriptor that is no listening stream socket, an entry without a record, two entries for one directory, and a
// workspace record without an entry refuse the whole takeover before READY. A sender that passes none is refused too,
// because this process would have no endpoint to serve and must not bind one beside a live process. A process that asks
// for none gets none.
func (p *NodePlugin) takeEndpoints(socket string, pl takeoverPlan, items []lower.GroupItem) (*passedListener, map[string]*passedListener, []lower.GroupItem, error) {
	asked := filepath.IsAbs(socket)
	if !asked || len(pl.Listeners) == 0 {
		if asked || len(pl.Listeners) != 0 {
			return nil, nil, nil, fmt.Errorf("the takeover plan passes %d listeners and this process asked for %v", len(pl.Listeners), asked)
		}
		return nil, nil, items, nil
	}
	n := len(items) - len(pl.Listeners)
	if n < 0 {
		return nil, nil, nil, fmt.Errorf("the takeover plan passes %d listeners for %d items", len(pl.Listeners), len(items))
	}
	var csi *passedListener
	ctl := map[string]*passedListener{}
	var err error
	defer func() {
		if err == nil {
			return
		}
		if csi != nil {
			_ = csi.ln.Close()
		}
		for _, l := range ctl {
			_ = l.ln.Close()
		}
	}()
	want := map[string]VolumeRecord{}
	for _, r := range pl.Volumes {
		if r.Workspace {
			want[r.ID] = r
		}
	}
	for i, e := range pl.Listeners {
		it := items[n+i]
		if e.Item != n+i || len(it.Files) != 1 || len(it.State) != 0 {
			err = fmt.Errorf("the listener entry %d names item %d, which carries %d descriptors and %d bytes of state", i, e.Item, len(it.Files), len(it.State))
			return nil, nil, nil, err
		}
		id := fileID{e.Dev, e.Ino}
		switch {
		case e.Kind == listenerCSI && i == 0 && e.Volume == "" && e.Instance == "":
			if csi, err = adoptListener(it.Files[0], e.Path, filepath.Clean(socket), id); err != nil {
				return nil, nil, nil, err
			}
		case e.Kind == listenerCtl && i > 0:
			r, ok := want[e.Volume]
			if !ok || ctl[e.Volume] != nil || !instanceName.MatchString(e.Instance) {
				err = fmt.Errorf("the takeover plan passes a control listener for %q, which has no workspace record, has two, or has no instance", e.Volume)
				return nil, nil, nil, err
			}
			var l *passedListener
			if l, err = adoptListener(it.Files[0], e.Path, filepath.Join(r.CtlDir, volattr.CtlSocket), id); err != nil {
				err = fmt.Errorf("the control listener of the volume %s: %w", e.Volume, err)
				return nil, nil, nil, err
			}
			l.instance = e.Instance
			ctl[e.Volume] = l
		default:
			err = fmt.Errorf("the listener entry %d has the kind %q", i, e.Kind)
			return nil, nil, nil, err
		}
	}
	if csi == nil || len(ctl) != len(want) {
		err = fmt.Errorf("the takeover plan passes %d control listeners for %d workspace volumes", len(ctl), len(want))
		return nil, nil, nil, err
	}
	return csi, ctl, items[:n], nil
}

// RequestTakeover takes the volumes of the process that serves the handoff socket at path, and the listener of the
// socket csi.sock when socket is an absolute path and the old process passes it. It reports false with no error when
// nobody serves the handoff socket; a caller without Follow then binds the socket itself, with Serve. When the old
// process passes no listener, or refuses the takeover, the call reports the refusal as an error before READY and the
// old process serves on; a caller without Follow takes the cold path, and a caller with Follow exits, because a
// follower never serves half-followed. The plugin answers Aborted to publishes and unpublishes until the takeover ended.
func (p *NodePlugin) RequestTakeover(ctx context.Context, path, socket string, rb Rebuilder, opts ...lower.GroupOption) (bool, error) {
	if p.Follow == nil {
		return p.requestTakeover(ctx, path, socket, rb, opts)
	}
	if err := p.claimAttempt(); err != nil {
		return false, err
	}
	if err := p.holdFollow(); err != nil {
		p.finishAttempt(false)
		return false, err
	}
	taken, err := p.requestTakeover(ctx, path, socket, rb, opts)
	if !taken {
		p.dropFollow()
	}
	p.finishAttempt(taken)
	return taken, err
}

func (p *NodePlugin) requestTakeover(ctx context.Context, path, socket string, rb Rebuilder, opts []lower.GroupOption) (bool, error) {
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
	if filepath.IsAbs(socket) && filepath.Clean(socket) != socket {
		return false, fmt.Errorf("the endpoint %q is not a clean path: the check before READY and Serve must name the same file", socket)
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
		ln, ctls, items, err := p.takeEndpoints(socket, pl, items)
		if err != nil {
			return nil, err
		}
		var rms adoptedRepos
		abandon := func() {
			if err := rms.abandon(); err != nil {
				p.logf("abandon the repos volumes: %v", err)
			}
			if ln != nil {
				_ = ln.ln.Close()
			}
			for _, l := range ctls {
				_ = l.ln.Close()
			}
		}
		resolve := func(dir string) (transport.Workspace, error) {
			r, ok := byDir[dir]
			if !ok {
				return transport.Workspace{}, fmt.Errorf("the takeover plan has no workspace volume for %s", dir)
			}
			return rb.Workspace(actx, r)
		}
		if rms, items, err = p.adoptRepos(actx, pl.Volumes, items); err != nil {
			abandon()
			return nil, err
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
		if p.BeforeReady != nil {
			p.BeforeReady()
		}
		return &adoptedGroup{ad: ad, rb: rb, p: p, recs: pl.Volumes, atts: atts, ln: ln, ctl: ctls, repos: rms}, nil
	}, append([]lower.GroupOption{lower.WithGroupLog(p.logf)}, opts...)...)
	if !taken {
		rb.Release()
	}
	return taken, err
}
