//go:build linux

package fuseoverlay

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/lower"
	"go.majorcontext.com/motte/internal/vfs/store"
	"go.majorcontext.com/motte/internal/vfs/transport"
)

// ErrNoExport is the reason that ExportLowers refuses before it drains any lower.
var ErrNoExport = errors.New("fuseoverlay: the lowers cannot be exported")

// ErrExportEnded answers a second Rollback or Done.
var ErrExportEnded = errors.New("fuseoverlay: the export has ended")

// SharedKey names a shared layer mount: the tree, the commit time in nanoseconds and the owner of the files.
type SharedKey struct {
	Tree     string
	Time     int64
	UID, GID uint32
}

// Lower is one drained FUSE lower. A base lower has ID of its volume and no Shared; a shared lower has the name of its
// mount directory in ID and its key in Shared. Dev and Log are descriptors of their own: the receiver of an Export
// sends them, and Rollback and Done close them.
type Lower struct {
	ID     string
	Dir    string
	Shared *SharedKey
	Dev    *os.File
	Log    *os.File
	State  []byte
}

// Layer is a layer mount of a volume, in overlay order. Lower is the ID of its shared lower.
type Layer struct {
	Lower, Dir, Tree, Declared, Base string
}

// Volume is the wiring of one volume. Its ID is its state directory, which is the one name that Attach receives.
type Volume struct {
	ID     string
	Layers []Layer
}

// Lowers is everything that a takeover moves for the volumes of a Transport. A shared lower appears once.
type Lowers struct {
	Lowers  []Lower
	Volumes []Volume
}

// AdoptError names the volume and the lower that did not adopt. Shared is empty for a base lower.
type AdoptError struct {
	Volume, Lower, Shared string
	Err                   error
}

func (e *AdoptError) Error() string {
	s := fmt.Sprintf("adopt the lower %s of the volume %s", e.Lower, e.Volume)
	if e.Shared != "" {
		s += " (shared layer " + e.Shared + ")"
	}
	return s + ": " + e.Err.Error()
}

func (e *AdoptError) Unwrap() error { return e.Err }

func (k SharedKey) String() string {
	return fmt.Sprintf("%s-%d-%d-%d", k.Tree, k.Time, k.UID, k.GID)
}

type lowerExport interface {
	files() (dev, log *os.File, err error)
	state() []byte
	rollback() error
	done() error
}

type heldLower interface {
	start()
	abandon() error
}

func refuse(format string, a ...any) error {
	return fmt.Errorf("%w: %s", ErrNoExport, fmt.Sprintf(format, a...))
}

func (t *Transport) enter() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.frozen || t.adopting {
		return transport.Wrap(transport.ErrUnavailable, "a takeover holds the volumes")
	}
	t.busy++
	return nil
}

func (t *Transport) beginAdopt() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.frozen || t.busy > 0 || t.adopting {
		return transport.Wrap(transport.ErrUnavailable, "the transport is not idle")
	}
	t.adopting = true
	return nil
}

func (t *Transport) endAdopt() {
	t.mu.Lock()
	t.adopting = false
	t.mu.Unlock()
}

func (t *Transport) leave() {
	t.mu.Lock()
	t.busy--
	t.mu.Unlock()
}

func (t *Transport) register(a *attachment) {
	t.mu.Lock()
	if t.vols == nil {
		t.vols = map[string]*attachment{}
	}
	t.vols[a.o.vol] = a
	t.mu.Unlock()
}

func (t *Transport) unregister(a *attachment) {
	t.mu.Lock()
	if t.vols[a.o.vol] == a {
		delete(t.vols, a.o.vol)
	}
	t.mu.Unlock()
}

func (t *Transport) unfreeze() {
	t.mu.Lock()
	t.frozen = false
	t.mu.Unlock()
}

// Export is the drained state of every volume of a Transport. Exactly one of Rollback and Done ends it.
type Export struct {
	Lowers Lowers

	t     *Transport
	exps  []lowerExport
	atts  []*attachment
	mu    sync.Mutex
	ended bool
}

// ExportLowers drains the FUSE lower of every volume that the Transport holds, base lowers and shared lowers, each
// once, and returns them for a takeover. It refuses with ErrNoExport before it drains anything when a publish or an
// unpublish is in progress, when a lower is not served by the in-tree server with a node log, or when a shared layer is
// still opening. A failure after the first drain resumes every lower that drained. While an Export is open the
// Transport refuses Attach and Detach.
func (t *Transport) ExportLowers(ctx context.Context) (*Export, error) {
	t.mu.Lock()
	if t.frozen || t.busy > 0 || t.adopting {
		t.mu.Unlock()
		return nil, refuse("a publish, an unpublish, an export or an adoption is in progress")
	}
	if left := t.Retained(); len(left) > 0 {
		t.mu.Unlock()
		return nil, refuse("the FUSE servers of %s still run after their unmount", strings.Join(left, ", "))
	}
	t.frozen = true
	atts := make([]*attachment, 0, len(t.vols))
	for _, a := range t.vols {
		atts = append(atts, a)
	}
	t.mu.Unlock()
	slices.SortFunc(atts, func(a, b *attachment) int { return strings.Compare(a.o.vol, b.o.vol) })
	x, err := t.export(ctx, atts)
	if err != nil {
		t.unfreeze()
	}
	return x, err
}

func (t *Transport) export(ctx context.Context, atts []*attachment) (*Export, error) {
	x := &Export{t: t, atts: atts}
	ents, err := t.mountOps().ownMounts()
	if err != nil {
		return nil, fmt.Errorf("read mountinfo: %w", err)
	}
	type pending struct {
		l  lowerLayer
		to Lower
	}
	var todo []pending
	seen := map[*shared]bool{}
	var shs []*shared
	for _, a := range atts {
		a.mu.Lock()
		y, done := a.lay, a.done
		a.mu.Unlock()
		if done || !y.mounted || a.state.Load() != attLive {
			return nil, refuse("the volume %s is not mounted or not served yet", a.o.vol)
		}
		if !slices.ContainsFunc(ents, func(e mountEntry) bool {
			return e.Mountpoint == a.target && e.FSType == "overlay" && e.upperdir() == a.o.upper && e.Opts["workdir"] == a.o.work
		}) {
			return nil, refuse("the overlay of the volume %s is not mounted at %s with its upper and work directories", a.o.vol, a.target)
		}
		if err := y.lower.canExport(); err != nil {
			return nil, err
		}
		v := Volume{ID: a.o.vol}
		for _, lm := range y.extra {
			sh := lm.ref.sh
			select {
			case <-sh.ready:
			default:
				return nil, refuse("the shared layer %s is still opening", filepath.Base(sh.dir))
			}
			if lm.closed || !lm.mounted || sh.err != nil || !sh.mounted {
				return nil, refuse("the layer %s of the volume %s is not mounted", lm.dir, a.o.vol)
			}
			if err := sh.lower.canExport(); err != nil {
				return nil, err
			}
			if !seen[sh] {
				seen[sh] = true
				shs = append(shs, sh)
			}
			v.Layers = append(v.Layers, Layer{Lower: filepath.Base(sh.dir), Dir: lm.dir, Tree: lm.tree, Declared: lm.declared, Base: lm.base})
		}
		x.Lowers.Volumes = append(x.Lowers.Volumes, v)
		todo = append(todo, pending{y.lower, Lower{ID: a.o.vol, Dir: a.o.lower}})
	}
	slices.SortFunc(shs, func(a, b *shared) int { return strings.Compare(a.dir, b.dir) })
	for _, sh := range shs {
		k := SharedKey{sh.key.tree, sh.key.time, sh.key.uid, sh.key.gid}
		todo = append(todo, pending{sh.lower, Lower{ID: filepath.Base(sh.dir), Dir: sh.dir, Shared: &k}})
	}
	for _, p := range todo {
		e, err := p.l.export(ctx)
		if err == nil {
			x.exps = append(x.exps, e)
			p.to.Dev, p.to.Log, err = e.files()
			p.to.State = e.state()
			x.Lowers.Lowers = append(x.Lowers.Lowers, p.to)
		}
		if err != nil {
			return nil, errors.Join(fmt.Errorf("export %s: %w", p.to.ID, err), x.rollback())
		}
	}
	return x, nil
}

func (x *Export) rollback() error {
	x.closeFiles()
	var first error
	for _, e := range slices.Backward(x.exps) {
		if err := e.rollback(); err != nil && first == nil {
			first = err
		}
	}
	return first
}

func (x *Export) closeFiles() {
	for _, l := range x.Lowers.Lowers {
		if l.Dev != nil {
			_ = l.Dev.Close()
		}
		if l.Log != nil {
			_ = l.Log.Close()
		}
	}
}

func (x *Export) end() bool {
	x.mu.Lock()
	defer x.mu.Unlock()
	if x.ended {
		return false
	}
	x.ended = true
	return true
}

// Rollback closes the descriptors of the export, makes this process serve every lower again and lets Attach and Detach
// run.
func (x *Export) Rollback() error {
	if !x.end() {
		return ErrExportEnded
	}
	err := x.rollback()
	x.t.unfreeze()
	return err
}

// Done ends this process's service of the lowers after the new process serves them: it stops the pack service of each
// volume, which releases its handle on the overlay, and ends each lower, which releases the file handles of its bridge.
// It unmounts nothing and removes no node log or socket, because the new process uses them. The Transport keeps
// refusing Attach, Detach, Release and Remove.
func (x *Export) Done() error {
	if !x.end() {
		return ErrExportEnded
	}
	x.closeFiles()
	var first error
	for _, e := range x.exps {
		if err := e.done(); err != nil && first == nil {
			first = err
		}
	}
	for _, a := range x.atts {
		a.mu.Lock()
		a.lay.endPacks()
		a.done = true
		a.mu.Unlock()
		x.t.unregister(a)
	}
	x.t.shared.mu.Lock()
	clear(x.t.shared.m)
	x.t.shared.mu.Unlock()
	return first
}

const (
	attLive int32 = iota
	attPending
	attDead
)

// Adopted is a set of volumes that AdoptLowers rebuilt. Until Start their attachments answer ErrUnavailable to Detach
// and ExportLowers refuses them; after Abandon they are invalid for good.
type Adopted struct {
	// Attachments holds the attachment of each volume by its ID.
	Attachments map[string]transport.Attachment

	t      *Transport
	mu     sync.Mutex
	over   bool
	held   []heldLower
	lowers []lowerLayer
	shared []*shared
	atts   []*attachment
	packs  []func()
	// unbring unmounts the mounts that the adoption brought from the namespace of the old process.
	unbring func() error
}

type adoptVolume struct {
	v    Volume
	w    transport.Workspace
	o    overlayPaths
	cfg  lower.Config
	refs []*storeRef
}

// sharedConfig is the configuration of a shared lower of the volume with cfg: its store is the references of the
// holders, and it follows the node cache that the workspace follows.
func sharedConfig(cfg lower.Config, refs *refStore) lower.Config {
	cfg.CacheScratch = ""
	if cfg.Cache != nil {
		cfg.CacheScratch = cfg.Cache.FollowScratch()
	}
	cfg.Store, cfg.Cache, cfg.Trees, cfg.Layer = refs, nil, store.TreesOfLayers(), true
	return cfg
}

func validate(set Lowers) (map[string]Lower, error) {
	byID := map[string]Lower{}
	for _, l := range set.Lowers {
		if _, dup := byID[l.ID]; dup || l.ID == "" || l.Dev == nil || l.Log == nil {
			return nil, fmt.Errorf("the lower %q is repeated, unnamed or has no descriptor", l.ID)
		}
		byID[l.ID] = l
	}
	used := map[string]int{}
	for _, v := range set.Volumes {
		if b, ok := byID[v.ID]; !ok || b.Shared != nil || used[v.ID] > 0 {
			return nil, fmt.Errorf("the volume %q has no base lower, or is repeated", v.ID)
		}
		used[v.ID]++
		for _, ly := range v.Layers {
			if sl, ok := byID[ly.Lower]; !ok || sl.Shared == nil || sl.ID != sl.Shared.String() {
				return nil, fmt.Errorf("the layer %q of the volume %q names no shared lower", ly.Lower, v.ID)
			}
			used[ly.Lower]++
		}
	}
	for id := range byID {
		if used[id] == 0 {
			return nil, fmt.Errorf("the lower %q belongs to no volume", id)
		}
	}
	return byID, nil
}

// AdoptLowers rebuilds the volumes of set from the descriptors, the node logs and the states that ExportLowers of
// another process returned. The file systems and their FUSE connections stay, and no new one is made; with a Predecessor
// it attaches a copy of each private mount of the old process here, and an adoption that ends without its volumes
// removes the copies again. resolve names the workspace of each volume. It
// refuses a set that is not whole before it opens anything, and it adopts every lower or none: on a failure it returns
// an *AdoptError with nothing started and nothing registered. The caller keeps Dev and Log of set and closes them after
// the call. It calls no method of a Host; the caller binds the host, and Start restarts the layer pack service of a
// volume whose workspace has a host. The lowers serve under a context that ctx does not end. The receiver must run no
// Release or Remove that reclaims shared mounts before AdoptLowers registers the volumes.
func (t *Transport) AdoptLowers(ctx context.Context, set Lowers, resolve func(volumeID string) (transport.Workspace, error)) (*Adopted, error) {
	if err := t.beginAdopt(); err != nil {
		return nil, &AdoptError{Err: err}
	}
	ad := &Adopted{Attachments: map[string]transport.Attachment{}, t: t}
	fail := func(vol, low string, byID map[string]Lower, err error) (*Adopted, error) {
		e := &AdoptError{Volume: vol, Lower: low, Err: err}
		if sl := byID[low]; sl.Shared != nil {
			e.Shared = sl.Shared.String()
		}
		return nil, errors.Join(e, ad.abandon())
	}
	byID, err := validate(set)
	if err != nil {
		return fail("", "", nil, err)
	}
	m := t.mountOps()
	ents, err := m.ownMounts()
	if err != nil {
		return fail("", "", byID, fmt.Errorf("read mountinfo: %w", err))
	}
	shs := map[string]*shared{}
	vols := make([]adoptVolume, 0, len(set.Volumes))
	for _, v := range set.Volumes {
		w, err := resolve(v.ID)
		if err != nil {
			return fail(v.ID, v.ID, byID, err)
		}
		o, err := pathsOf(w.StateDir)
		if err != nil {
			return fail(v.ID, v.ID, byID, err)
		}
		if byID[v.ID].Dir != o.lower || o.vol != v.ID {
			return fail(v.ID, v.ID, byID, errors.New("the base lower names another directory than the workspace"))
		}
		if have, err := os.ReadFile(o.base); err != nil || string(have) != w.Base.String() {
			return fail(v.ID, v.ID, byID, errors.New("the base commit of the workspace is not the one that the state directory holds"))
		}
		if !slices.ContainsFunc(ents, func(e mountEntry) bool {
			return e.Mountpoint == w.Target && e.FSType == "overlay" && e.upperdir() == o.upper && e.Opts["workdir"] == o.work
		}) {
			return fail(v.ID, v.ID, byID, fmt.Errorf("the overlay of the volume is not mounted at %s with its upper and work directories", w.Target))
		}
		rec, err := readKeys(o.layers)
		if err != nil || len(rec) != len(v.Layers) {
			return fail(v.ID, v.ID, byID, fmt.Errorf("the layers of the volume do not match its record: %v", err))
		}
		for i, ly := range v.Layers {
			if rec[i].key != ly.Declared || rec[i].base != ly.Base || rec[i].id != ly.Tree {
				return fail(v.ID, ly.Lower, byID, errors.New("the layers of the volume do not match its record"))
			}
		}
		av := adoptVolume{v: v, w: w, o: o, cfg: t.lowerConfig(w)}
		for i, ly := range v.Layers {
			sl := byID[ly.Lower]
			if ly.Dir != o.layerDir(i) || sl.Dir != filepath.Join(sharedRoot(o), sl.ID) || sl.Shared.UID != av.cfg.UID || sl.Shared.GID != av.cfg.GID || sl.Shared.Tree != ly.Tree {
				return fail(v.ID, ly.Lower, byID, errors.New("the shared lower does not match the volume"))
			}
			sh := shs[sl.ID]
			if sh == nil {
				sh = &shared{key: sharedKey{sl.Shared.Tree, sl.Shared.Time, sl.Shared.UID, sl.Shared.GID}, dir: sl.Dir, refs: &refStore{}, ready: make(chan struct{}), mounted: true}
				close(sh.ready)
				shs[sl.ID] = sh
				ad.shared = append(ad.shared, sh)
			}
		}
		vols = append(vols, av)
	}
	if ad.unbring, err = t.bringMounts(m, lowerDirs(set, byID)); err != nil {
		return fail("", "", byID, err)
	}
	for i := range vols {
		for _, ly := range vols[i].v.Layers {
			sh := shs[ly.Lower]
			sh.n++
			vols[i].refs = append(vols[i].refs, sh.refs.add(vols[i].o.vol, vols[i].cfg.Store))
		}
	}
	for _, av := range vols {
		base := av.cfg
		base.UpperDir, base.Base = av.o.upper, av.w.Base
		bl, err := ad.open(ctx, m, base, byID[av.v.ID])
		if err != nil {
			return fail(av.v.ID, av.v.ID, byID, err)
		}
		y := &layer{lower: bl, dir: av.o.lower, host: av.w.Host, mounted: true, tel: av.w.Telemetry}
		for i, ly := range av.v.Layers {
			sh, sl := shs[ly.Lower], byID[ly.Lower]
			ref := &sharedRef{sh: sh, r: av.refs[i]}
			y.extra = append(y.extra, &layerMount{ref: ref, dir: ly.Dir, tree: ly.Tree, mounted: true, declared: ly.Declared, base: ly.Base})
			if sh.lower != nil {
				continue
			}
			tree, err := gitpack.ParseSHA(sl.Shared.Tree)
			if err != nil {
				return fail(av.v.ID, sl.ID, byID, err)
			}
			sc := sharedConfig(av.cfg, sh.refs)
			sc.Tree, sc.TreeTime, sc.Prefetch = tree, time.Unix(0, sl.Shared.Time), true
			if sh.lower, err = ad.open(ctx, m, sc, sl); err != nil {
				return fail(av.v.ID, sl.ID, byID, err)
			}
		}
		a := &attachment{Workspace: bl.workspace(), t: t, o: av.o, target: av.w.Target, lay: y, lowers: y.lowers()}
		a.state.Store(attPending)
		ad.atts = append(ad.atts, a)
		ad.Attachments[av.v.ID] = a
		if av.w.Host != nil {
			env := layerEnv{cfg: av.cfg, base: bl, env: av.w.LayerEnv, o: av.o, tel: av.w.Telemetry, packs: av.w.Host.SetLayers, set: &t.shared, by: cleanupLimit()}
			ad.packs = append(ad.packs, func() { startPacks(env, av.w.Target, y) })
		}
	}
	if err := ad.register(); err != nil {
		return fail("", "", byID, err)
	}
	return ad, nil
}

func (ad *Adopted) open(ctx context.Context, m mounter, cfg lower.Config, l Lower) (lowerLayer, error) {
	if err := ctx.Err(); err != nil {
		return nil, context.Cause(ctx)
	}
	ll, err := m.openLower(ctx, cfg)
	if err != nil {
		return nil, err
	}
	h, err := ll.adopt(ctx, l)
	if err != nil {
		ll.close()
		return nil, err
	}
	ad.lowers, ad.held = append(ad.lowers, ll), append(ad.held, h)
	return ll, nil
}

func (ad *Adopted) register() error {
	s := &ad.t.shared
	s.mu.Lock()
	defer s.mu.Unlock()
	ad.t.mu.Lock()
	defer ad.t.mu.Unlock()
	for _, sh := range ad.shared {
		if s.m[sh.key] != nil {
			return errors.New("a shared layer mount of the same key is open")
		}
	}
	for _, a := range ad.atts {
		if ad.t.vols[a.o.vol] != nil {
			return fmt.Errorf("the volume %s is already attached", a.o.vol)
		}
	}
	if s.m == nil {
		s.m = map[sharedKey]*shared{}
	}
	if ad.t.vols == nil {
		ad.t.vols = map[string]*attachment{}
	}
	for _, sh := range ad.shared {
		s.m[sh.key] = sh
	}
	for _, a := range ad.atts {
		ad.t.vols[a.o.vol] = a
	}
	return nil
}

// Start makes every adopted lower read requests, restarts the layer pack services, and only then makes the attachments
// live and the transport usable again. Requests that the kernel parked while the old process drained complete now. It
// does nothing after Abandon.
func (ad *Adopted) Start() {
	ad.mu.Lock()
	defer ad.mu.Unlock()
	if ad.over {
		return
	}
	ad.over = true
	for _, h := range ad.held {
		h.start()
	}
	for _, f := range ad.packs {
		f()
	}
	for _, a := range ad.atts {
		a.state.Store(attLive)
	}
	ad.t.endAdopt()
}

// Abandon gives up the adoption before Start: the old process serves again after its Rollback. It leaves the node logs
// and every kernel mount, and the attachments are invalid for good. It does nothing after Start.
func (ad *Adopted) Abandon() error {
	ad.mu.Lock()
	defer ad.mu.Unlock()
	if ad.over {
		return nil
	}
	ad.over = true
	return ad.abandon()
}

func (ad *Adopted) abandon() error {
	var first error
	for _, h := range slices.Backward(ad.held) {
		if err := h.abandon(); err != nil && first == nil {
			first = err
		}
	}
	for _, ll := range slices.Backward(ad.lowers) {
		ll.close()
	}
	s := &ad.t.shared
	s.mu.Lock()
	for _, sh := range ad.shared {
		if s.m[sh.key] == sh {
			delete(s.m, sh.key)
		}
	}
	s.mu.Unlock()
	for _, a := range ad.atts {
		a.state.Store(attDead)
		ad.t.unregister(a)
	}
	if ad.unbring != nil {
		if err := ad.unbring(); err != nil && first == nil {
			first = err
		}
	}
	ad.held, ad.lowers, ad.unbring = nil, nil, nil
	ad.t.endAdopt()
	return first
}
