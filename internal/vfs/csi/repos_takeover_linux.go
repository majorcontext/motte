//go:build linux && (amd64 || arm64)

package csi

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"

	"go.majorcontext.com/motte/internal/vfs/lower"
	"go.majorcontext.com/motte/internal/vfs/repos"
	volattr "go.majorcontext.com/motte/volume"
)

// movableRepos is a mount of a repos volume that a takeover can carry.
type movableRepos interface {
	reposServer
	Settle(ctx context.Context) error
	Export(ctx context.Context) (reposExport, error)
	Start()
	Abandon() error
}

// reposExport is a drained mount. Exactly one of Rollback and Done ends it.
type reposExport interface {
	Item() lower.GroupItem
	Rollback() error
	Done() error
}

type intreeRepos struct{ *repos.Mount }

func (m intreeRepos) Export(ctx context.Context) (reposExport, error) {
	x, err := m.Mount.Export(ctx)
	if err != nil {
		return nil, err
	}
	return x, nil
}

type adoptReposFunc func(ctx context.Context, cfg repos.Config, target string, dev *os.File, state []byte) (*repos.FS, movableRepos, error)

func adoptReposIntree(ctx context.Context, cfg repos.Config, target string, dev *os.File, state []byte) (*repos.FS, movableRepos, error) {
	f, m, err := repos.Adopt(ctx, cfg, target, dev, state)
	if err != nil {
		return nil, nil, err
	}
	return f, intreeRepos{m}, nil
}

func mountReposIntree(ctx context.Context, f *repos.FS, target string) (reposServer, error) {
	m, err := f.MountIntree(ctx, target)
	if err != nil {
		return nil, err
	}
	return intreeRepos{m}, nil
}

// reposMounts lists the mounts of the repos volumes in the order of the volume IDs. It refuses one that the in-tree
// server does not serve.
func (p *NodePlugin) reposMounts() ([]movableRepos, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	var ids []string
	for id, v := range p.vols {
		if v.repos != nil {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	var out []movableRepos
	for _, id := range ids {
		m, ok := p.vols[id].repos.srv.(movableRepos)
		if !ok {
			return nil, fmt.Errorf("the repos volume %s is not served by the in-tree server", id)
		}
		out = append(out, m)
	}
	return out, nil
}

// exportRepos drains every repos volume or none.
func exportRepos(ctx context.Context, ms []movableRepos) ([]reposExport, error) {
	ctx, cancel := context.WithTimeout(ctx, reposDrainWait)
	defer cancel()
	var out []reposExport
	for _, m := range ms {
		x, err := m.Export(ctx)
		if err != nil {
			return nil, errors.Join(fmt.Errorf("export a repos volume: %w", err), rollbackRepos(out))
		}
		out = append(out, x)
	}
	return out, nil
}

func rollbackRepos(xs []reposExport) error {
	var err error
	for _, x := range slices.Backward(xs) {
		err = errors.Join(err, x.Rollback())
	}
	return err
}

// checkRepos refuses a repos record that no plugin publishes, and every one when this plugin has no attach key.
func (p *NodePlugin) checkRepos(rec VolumeRecord) error {
	if p.Attach == nil {
		return fmt.Errorf("the plugin has no attach key, so it cannot serve the repos volume %s", rec.ID)
	}
	if _, err := volattr.ParseRepos(rec.Attrs); err != nil {
		return fmt.Errorf("the volume %s: %w", rec.ID, err)
	}
	if rec.Workspace || rec.Epoch != 0 || rec.CtlDir != "" || rec.Attrs[volattr.PodUIDAttr] == "" {
		return fmt.Errorf("the repos volume %s has the fields of another kind or no pod", rec.ID)
	}
	return nil
}

type adoptedRepo struct {
	rec VolumeRecord
	fs  *repos.FS
	m   movableRepos
}

type adoptedRepos []adoptedRepo

func (a adoptedRepos) start() {
	for _, r := range a {
		r.m.Start()
	}
}

func (a adoptedRepos) abandon() error {
	var err error
	for _, r := range a {
		err = errors.Join(err, r.m.Abandon())
		r.fs.Close()
	}
	return err
}

// adoptRepos adopts the repos volumes of the plan from the last items, one for each record in the order of the plan,
// and returns the other items. ctx bounds the preparation. The records passed Check. An error comes with what it adopted until then.
func (p *NodePlugin) adoptRepos(ctx context.Context, recs []VolumeRecord, items []lower.GroupItem) (adoptedRepos, []lower.GroupItem, error) {
	recs = slices.DeleteFunc(slices.Clone(recs), func(r VolumeRecord) bool { return !r.Repos })
	n := len(items) - len(recs)
	if n < 0 {
		return nil, nil, fmt.Errorf("the takeover plan has %d repos volumes for %d items", len(recs), len(items))
	}
	adopt := adoptReposFunc(adoptReposIntree)
	if p.adoptMount != nil {
		adopt = p.adoptMount
	}
	var out adoptedRepos
	pods := map[string]bool{}
	for i, r := range recs {
		pod := r.Attrs[volattr.PodUIDAttr]
		if pods[pod] {
			return out, nil, fmt.Errorf("the takeover plan has two repos volumes for the pod of the volume %s", r.ID)
		}
		pods[pod] = true
		it := items[n+i]
		if len(it.Files) != 1 {
			return out, nil, fmt.Errorf("the repos volume %s carries %d descriptors, want 1", r.ID, len(it.Files))
		}
		rv, err := volattr.ParseRepos(r.Attrs)
		if err != nil {
			return out, nil, err
		}
		f, m, err := adopt(ctx, p.reposFS(r.ID, rv, pod, p.reposTelemetry(r.ID, rv)), r.Target, it.Files[0], it.State)
		if err != nil {
			return out, nil, fmt.Errorf("adopt the repos volume %s: %w", r.ID, err)
		}
		out = append(out, adoptedRepo{r, f, m})
	}
	return out, items[:n], nil
}

// enterRepos enters the volumes into the plugin, with the claim of each pod, after the mounts started.
func (p *NodePlugin) enterRepos(a adoptedRepos) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.vols == nil {
		p.vols = map[string]*volume{}
	}
	if p.reposPods == nil {
		p.reposPods = map[string]string{}
	}
	for _, r := range a {
		rv, _ := volattr.ParseRepos(r.rec.Attrs)
		pod := r.rec.Attrs[volattr.PodUIDAttr]
		p.vols[r.rec.ID] = &volume{ready: true, tel: p.reposTelemetry(r.rec.ID, rv), repos: &reposMount{fs: r.fs, srv: r.m, pod: pod},
			rec: &volumeRecord{target: r.rec.Target, attrs: r.rec.Attrs}}
		p.reposPods[pod] = r.rec.ID
	}
}
