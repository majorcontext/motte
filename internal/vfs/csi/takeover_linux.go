//go:build linux && (amd64 || arm64)

package csi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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

type takeoverPlan struct {
	Volumes   []VolumeRecord `json:"volumes"`
	Transport []byte         `json:"transport"`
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
	mu   sync.Mutex
	over bool
}

var errExportEnded = errors.New("csi: the export has ended")

func (g *groupExport) Meta() []byte { return g.meta }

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
	g.p.unfreeze(g.tok)
	return err
}

// Done ends the export for good: the old plugin stays frozen until it ends.
func (g *groupExport) Done() error {
	if err := g.end(); err != nil {
		return err
	}
	return g.GroupExport.Done()
}

// exportGroup freezes the plugin, refuses what a takeover cannot move before it drains anything, and exports the
// lowers. The plugin stays frozen until Rollback, and for good after Done.
func (p *NodePlugin) exportGroup(ctx context.Context) (lower.GroupExport, error) {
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
	var meta []byte
	if err == nil {
		meta, err = json.Marshal(takeoverPlan{Volumes: recs, Transport: x.Meta()})
	}
	if err == nil && len(meta) > lower.GroupMetaMax {
		err = fmt.Errorf("the plan is %d bytes, over %d", len(meta), lower.GroupMetaMax)
	}
	if err != nil {
		err = errors.Join(err, x.Rollback())
		p.unfreeze(tok)
		return nil, err
	}
	return &groupExport{p: p, GroupExport: x, meta: meta, tok: tok}, nil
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
	recs []VolumeRecord
	atts map[string]transport.Attachment
}

func (a *adoptedGroup) Start() {
	a.ad.Start()
	a.rb.Adopted(a.recs, a.atts)
}

func (a *adoptedGroup) Abandon() error {
	return a.ad.Abandon()
}

// RequestTakeover takes the volumes of the process that serves the handoff socket at path. It reports false with no
// error when nobody serves it. The plugin answers Aborted to publishes and unpublishes until the takeover ended.
func (p *NodePlugin) RequestTakeover(ctx context.Context, path string, rb Rebuilder) (bool, error) {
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
	taken, err := lower.RequestGroupTakeover(ctx, path, lower.NewGroupHello(), func(actx context.Context, meta []byte, items []lower.GroupItem) (lower.Adopted, error) {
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
		resolve := func(dir string) (transport.Workspace, error) {
			r, ok := byDir[dir]
			if !ok {
				return transport.Workspace{}, fmt.Errorf("the takeover plan has no workspace volume for %s", dir)
			}
			return rb.Workspace(actx, r)
		}
		ad, byState, err := lt.AdoptGroup(actx, pl.Transport, items, resolve)
		if err != nil {
			return nil, err
		}
		atts := map[string]transport.Attachment{}
		for dir, r := range byDir {
			att, ok := byState[dir]
			if !ok {
				return nil, errors.Join(fmt.Errorf("the adopted lowers have no attachment for %s", filepath.Base(dir)), ad.Abandon())
			}
			atts[r.ID] = att
		}
		if len(byState) != len(atts) {
			return nil, errors.Join(errors.New("the adopted lowers hold more volumes than the plan"), ad.Abandon())
		}
		return &adoptedGroup{ad: ad, rb: rb, recs: pl.Volumes, atts: atts}, nil
	})
	if !taken {
		rb.Release()
	}
	return taken, err
}
