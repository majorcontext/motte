//go:build linux && (amd64 || arm64)

package fuseoverlay

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"

	"go.majorcontext.com/motte/internal/vfs/lower"
	"go.majorcontext.com/motte/internal/vfs/transport"
)

type groupLower struct {
	ID     string     `json:"id"`
	Dir    string     `json:"dir"`
	Shared *SharedKey `json:"shared,omitempty"`
}

type groupMeta struct {
	Lowers  []groupLower `json:"lowers"`
	Volumes []Volume     `json:"volumes"`
}

// GroupExport is an Export in the form of a group takeover: one item for each lower, with Dev and Log as its
// descriptors, and the wiring of the volumes as the metadata.
type GroupExport struct {
	x     *Export
	meta  []byte
	items []lower.GroupItem
}

func (g *GroupExport) Meta() []byte             { return g.meta }
func (g *GroupExport) Items() []lower.GroupItem { return g.items }
func (g *GroupExport) Rollback() error          { return g.x.Rollback() }
func (g *GroupExport) Done() error              { return g.x.Done() }

// ExportGroup is ExportLowers for lower.GroupServer.
func (t *Transport) ExportGroup(ctx context.Context) (lower.GroupExport, error) {
	x, err := t.ExportLowers(ctx)
	if err != nil {
		return nil, err
	}
	m := groupMeta{Volumes: x.Lowers.Volumes}
	g := &GroupExport{x: x}
	for _, l := range x.Lowers.Lowers {
		m.Lowers = append(m.Lowers, groupLower{ID: l.ID, Dir: l.Dir, Shared: l.Shared})
		g.items = append(g.items, lower.GroupItem{Files: []*os.File{l.Dev, l.Log}, State: l.State})
	}
	if g.meta, err = json.Marshal(m); err != nil {
		return nil, errors.Join(err, x.Rollback())
	}
	return g, nil
}

// AdoptGroup is AdoptLowers for lower.RequestGroupTakeover; it also returns the attachment of each volume. The caller keeps the descriptors of items.
func (t *Transport) AdoptGroup(ctx context.Context, meta []byte, items []lower.GroupItem, resolve func(volumeID string) (transport.Workspace, error)) (lower.Adopted, map[string]transport.Attachment, error) {
	var m groupMeta
	if err := json.Unmarshal(meta, &m); err != nil {
		return nil, nil, fmt.Errorf("the group metadata: %w", err)
	}
	if len(m.Lowers) != len(items) {
		return nil, nil, fmt.Errorf("the group names %d lowers and carries %d", len(m.Lowers), len(items))
	}
	set := Lowers{Volumes: m.Volumes}
	for i, l := range m.Lowers {
		if len(items[i].Files) != 2 {
			return nil, nil, fmt.Errorf("the lower %q carries %d descriptors, want 2", l.ID, len(items[i].Files))
		}
		set.Lowers = append(set.Lowers, Lower{ID: l.ID, Dir: l.Dir, Shared: l.Shared, Dev: items[i].Files[0], Log: items[i].Files[1], State: items[i].State})
	}
	ad, err := t.AdoptLowers(ctx, set, resolve)
	if err != nil {
		return nil, nil, err
	}
	return ad, ad.Attachments, nil
}
