//go:build linux && (amd64 || arm64)

package csi

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"

	"golang.org/x/sys/unix"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/ctl"
	"go.majorcontext.com/motte/internal/vfs/ctlhost"
	"go.majorcontext.com/motte/internal/vfs/eintr"
	telemetry "go.majorcontext.com/motte/internal/vfs/tel"
	"go.majorcontext.com/motte/internal/vfs/transport"
	volattr "go.majorcontext.com/motte/volume"
)

var ctlDirName = regexp.MustCompile(`^[0-9a-f]{32}$`)

type rebuiltHost struct {
	host  *ctlhost.Host
	epoch *ctl.Epoch
	tel   telemetry.Telemetry
}

// planRebuilder is the Rebuilder of one takeover attempt: it builds the workspace of each volume of the plan with the
// code that NodePublishVolume uses, and enters the volumes into the plugin when the adopted lowers started. It binds no
// host and opens no history directory: the control listener and the node cache of an adopted
// volume belong to the passing of listeners and to the follower cache. It serves one attempt; after Release or Adopted
// it refuses to build.
type planRebuilder struct {
	p     *NodePlugin
	mu    sync.Mutex
	hosts map[string]rebuiltHost
	ended bool
	// bindOf proves that the visible mount at target is a bind of the control directory, and closeHost ends a host; tests
	// replace them.
	bindOf    func(target, ctlDir string) error
	closeHost func(*ctlhost.Host)
}

// NewRebuilder returns the Rebuilder that RequestTakeover needs for one attempt on this plugin.
func (p *NodePlugin) NewRebuilder() Rebuilder {
	return &planRebuilder{p: p, hosts: map[string]rebuiltHost{}, bindOf: bindOfDir, closeHost: func(h *ctlhost.Host) { h.Close() }}
}

// Check refuses a record that no plugin publishes. The plan comes from another process, and its paths and attributes
// name what this process will build and serve. Every record needs only attributes that this build knows, an absolute target and the canonical control
// directory: a direct child of the control root with a 32-digit hexadecimal name, a directory and no symbolic link. A
// workspace record also needs attributes that parse as a publication and an epoch of 1 or more. A control record needs
// exactly the control attributes of a valid workspace, and the visible mount at its target must be a bind of its control directory (the same device and the root that the directory has in its file system). Control volumes may share the
// directory of a workspace volume. A repos record needs what checkRepos asks.
func (r *planRebuilder) Check(rec VolumeRecord) error {
	if rec.Target == "" || !filepath.IsAbs(rec.Target) {
		return fmt.Errorf("the volume %s has the target %q", rec.ID, rec.Target)
	}
	if u := volattr.UnknownAttributes(rec.Attrs); len(u) != 0 {
		return fmt.Errorf("this build does not know the attributes %q of the volume %s", u, rec.ID)
	}
	if rec.Repos {
		return r.p.checkRepos(rec)
	}
	if rec.CtlDir != filepath.Join(r.p.StateDir, "ctl", filepath.Base(rec.CtlDir)) || !ctlDirName.MatchString(filepath.Base(rec.CtlDir)) {
		return fmt.Errorf("the volume %s has the control directory %q", rec.ID, rec.CtlDir)
	}
	if err := linkFree(r.p.StateDir, rec.CtlDir); err != nil {
		return fmt.Errorf("the control directory of the volume %s: %w", rec.ID, err)
	}
	if rec.Workspace {
		_, err := publicationOf(rec)
		return err
	}
	if !volattr.IsCtl(rec.Attrs) || !volattr.ValidWorkspace(rec.Attrs["workspace"]) || !maps.Equal(rec.Attrs, volattr.CtlAttributes(rec.Attrs["workspace"])) {
		return fmt.Errorf("the volume %s has no control attributes", rec.ID)
	}
	if err := r.bindOf(rec.Target, rec.CtlDir); err != nil {
		return fmt.Errorf("the control bind of the volume %s: %w", rec.ID, err)
	}
	return nil
}

func publicationOf(rec VolumeRecord) (volattr.Publication, error) {
	if rec.Attrs == nil || rec.Epoch == 0 {
		return volattr.Publication{}, fmt.Errorf("the volume %s has no attributes or no epoch", rec.ID)
	}
	attrs := maps.Clone(rec.Attrs)
	attrs["epoch"] = strconv.FormatUint(rec.Epoch, 10)
	pub, err := volattr.ParsePublication(attrs)
	if err != nil {
		return volattr.Publication{}, fmt.Errorf("the volume %s: %w", rec.ID, err)
	}
	return pub, nil
}

func (r *planRebuilder) Workspace(ctx context.Context, rec VolumeRecord) (transport.Workspace, error) {
	r.mu.Lock()
	ended := r.ended
	r.mu.Unlock()
	if ended {
		return transport.Workspace{}, errors.New("the rebuilder of this attempt has ended")
	}
	if err := r.Check(rec); err != nil {
		return transport.Workspace{}, err
	}
	pub, err := publicationOf(rec)
	if err != nil {
		return transport.Workspace{}, err
	}
	base, err := gitpack.ParseSHA(pub.Commit)
	if err != nil {
		return transport.Workspace{}, err
	}
	tel := r.p.telemetry(rec.ID, pub)
	ws := r.p.workspaceOf(rec.ID, rec.Target, tel)
	if v, ok := r.p.Transport.(transport.Validator); ok {
		if err := v.Validate(ws); err != nil {
			return transport.Workspace{}, err
		}
	}
	ws, h, epoch := r.p.assemble(ws, rec.CtlDir, pub, base, tel)
	if h.FollowScratch != "" {
		if err := h.Open(); err != nil {
			r.p.unfollow(h)
			r.closeHost(h)
			return transport.Workspace{}, err
		}
		r.p.markRebuilt(h)
	}
	r.mu.Lock()
	r.hosts[rec.ID] = rebuiltHost{h, epoch, tel}
	r.mu.Unlock()
	return ws, nil
}

// Adopted enters the volumes into the plugin. It opens no history directory: the sender may still write it, and hist.Open
// deletes what the catalog does not name. Opening it is the step that the follower cache takes after the sender ended or
// the cache was promoted, so until then the workspace reads from the store. The plugin holds no
// volume then, which RequestTakeover checked under the freeze.
func (r *planRebuilder) Adopted(recs []VolumeRecord, atts map[string]transport.Attachment, ctls map[string]ControlListener) {
	p := r.p
	r.mu.Lock()
	hosts := r.hosts
	r.hosts, r.ended = map[string]rebuiltHost{}, true
	r.mu.Unlock()
	p.mu.Lock()
	var serve []string
	if p.vols == nil {
		p.vols = map[string]*volume{}
	}
	if p.ctlOwners == nil {
		p.ctlOwners = map[string]string{}
	}
	for _, rec := range recs {
		if rec.Repos {
			continue
		}
		vr := &volumeRecord{target: rec.Target, ctlDir: rec.CtlDir}
		if !rec.Workspace {
			vr.attrs = volattr.CtlAttributes(rec.Attrs["workspace"])
			p.vols[rec.ID] = &volume{ready: true, rec: vr, tel: telemetry.Telemetry{Logger: p.Logger, Corr: telemetry.Correlation{MountID: rec.ID, Mode: "ctl", Node: p.NodeID}}}
			continue
		}
		b := hosts[rec.ID]
		vr.attrs = keepAttrs(rec.Attrs)
		p.vols[rec.ID] = &volume{ready: true, rec: vr, tel: b.tel, lay: &attached{att: atts[rec.ID], host: b.host, epoch: b.epoch}}
		p.ctlOwners[rec.CtlDir] = rec.ID
		serve = append(serve, rec.ID)
	}
	p.mu.Unlock()
	for _, id := range serve {
		l, ok := ctls[id]
		if !ok {
			continue
		}
		h := hosts[id].host
		if err := h.Adopt(l.Listener, l.ID); err != nil {
			p.logf("the control socket of the volume %s is lost: %v", id, err)
			continue
		}
		h.Srv.SetInstance(l.Instance)
		var w ctl.Workspace = atts[id]
		if sv, ok := atts[id].(transport.Served); ok {
			w = sv.Served()
		}
		h.Serve(w)
	}
}

// Release closes the hosts that Workspace built and Adopted did not take, after a takeover that failed.
func (r *planRebuilder) Release() {
	r.mu.Lock()
	hosts := r.hosts
	r.hosts, r.ended = map[string]rebuiltHost{}, true
	r.mu.Unlock()
	for _, b := range hosts {
		r.p.unfollow(b.host)
		r.closeHost(b.host)
	}
}

// linkFree checks that every component of path below root exists, is a directory and is no symbolic link. The control
// root must be link-free: a link inside it would name a directory that this process does not own.
func linkFree(root, path string) error {
	rel, err := filepath.Rel(root, path)
	if err != nil || !filepath.IsLocal(rel) {
		return fmt.Errorf("%q is not below %q", path, root)
	}
	cur := root
	for _, c := range strings.Split(rel, string(filepath.Separator)) {
		cur = filepath.Join(cur, c)
		if fi, err := os.Lstat(cur); err != nil || fi.Mode()&os.ModeSymlink != 0 || !fi.IsDir() {
			return fmt.Errorf("%q is no plain directory", cur)
		}
	}
	return nil
}

type mountRow struct {
	id, parent, dev, root, point string
}

var unescapeMount = strings.NewReplacer(`\040`, " ", `\011`, "\t", `\012`, "\n", `\134`, `\`)

func parseMounts(text string) []mountRow {
	var rows []mountRow
	for _, line := range strings.Split(text, "\n") {
		if f := strings.Fields(line); len(f) > 5 {
			rows = append(rows, mountRow{f[0], f[1], f[2], unescapeMount.Replace(f[3]), unescapeMount.Replace(f[4])})
		}
	}
	return rows
}

// bindOfRows decides from the text of a mountinfo file whether the visible mount at target binds dir, a resolved path
// of device dev ("major:minor"). dir lies in the mount of the same device with the longest mount point that holds it,
// and the bind has that mount's root plus the rest of the path. A target with more than one visible mount is ambiguous.
func bindOfRows(text, target, dir, dev string) error {
	rows := parseMounts(text)
	covered := map[string]bool{}
	for _, m := range rows {
		for _, c := range rows {
			if c.parent == m.id && c.point == m.point {
				covered[m.id] = true
			}
		}
	}
	var top []mountRow
	for _, m := range rows {
		if m.point == target && !covered[m.id] {
			top = append(top, m)
		}
	}
	if len(top) != 1 {
		return fmt.Errorf("%d visible mounts at %s, want 1", len(top), target)
	}
	var holder *mountRow
	for i, m := range rows {
		if m.dev == dev && (dir == m.point || strings.HasPrefix(dir, strings.TrimSuffix(m.point, "/")+"/")) && (holder == nil || len(m.point) > len(holder.point)) {
			holder = &rows[i]
		}
	}
	if holder == nil {
		return fmt.Errorf("no mount holds %s", dir)
	}
	rest, _ := filepath.Rel(holder.point, dir)
	if want := filepath.Join(holder.root, rest); top[0].dev != dev || top[0].root != want {
		return fmt.Errorf("the mount at %s is device %s root %s, not a bind of %s (device %s root %s)", target, top[0].dev, top[0].root, dir, dev, want)
	}
	return nil
}

func bindOfDir(target, dir string) error {
	var st unix.Stat_t
	if err := eintr.Do(func() error { return unix.Stat(dir, &st) }); err != nil {
		return err
	}
	real, err := filepath.EvalSymlinks(dir)
	if err != nil {
		return err
	}
	b, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return err
	}
	return bindOfRows(string(b), target, real, fmt.Sprintf("%d:%d", unix.Major(uint64(st.Dev)), unix.Minor(uint64(st.Dev))))
}
