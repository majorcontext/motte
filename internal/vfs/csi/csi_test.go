//go:build linux

package csi

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/internal/vfs/ctl"
	"go.majorcontext.com/motte/internal/vfs/ctlhost"
	"go.majorcontext.com/motte/internal/vfs/store"
	"go.majorcontext.com/motte/internal/vfs/transport"
	"go.majorcontext.com/motte/signing"
	volattr "go.majorcontext.com/motte/volume"
)

const testCommit = "0123456789abcdef0123456789abcdef01234567"

type fakeToken struct{}

func (fakeToken) String(boot string) string { return boot + ":1" }

type fakeAtt struct {
	ctl.Workspace
	path   string
	detach error
	host   transport.Host
	tree   string
	served ctl.Workspace
}

func (a *fakeAtt) BaseTree() string {
	if a.tree != "" {
		return a.tree
	}
	return "treehex"
}
func (a *fakeAtt) Token(_ []string) (ctl.Token, error) { return fakeToken{}, nil }
func (a *fakeAtt) Served() ctl.Workspace {
	if a.served != nil {
		return a.served
	}
	return a
}

func (a *fakeAtt) Path() string                  { return a.path }
func (a *fakeAtt) Barrier(context.Context) error { return nil }
func (a *fakeAtt) Detach(context.Context) error {
	if a.detach != nil {
		return a.detach
	}
	if a.host != nil {
		a.host.Stop()
		a.host.Close()
		a.host = nil
	}
	return nil
}

type fakeTransport struct {
	mu      sync.Mutex
	attach  []transport.Workspace
	fail    error
	detach  error
	removed []string
	held    bool
}

func (f *fakeTransport) Attach(_ context.Context, w transport.Workspace) (transport.Attachment, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.attach = append(f.attach, w)
	if f.fail != nil {
		return nil, f.fail
	}
	a := &fakeAtt{path: w.Target, detach: f.detach, host: w.Host}
	if w.Host != nil {
		if err := w.Host.Prepare(); err != nil {
			return nil, err
		}
		if err := w.Host.Open(); err != nil {
			w.Host.Close()
			return nil, err
		}
		if err := w.Host.Listen(); err != nil {
			w.Host.Close()
			return nil, err
		}
		w.Host.Serve(a)
	}
	return a, nil
}

func (f *fakeTransport) Release(context.Context, transport.Workspace) (bool, error) {
	return f.held, nil
}

func (f *fakeTransport) Remove(_ context.Context, w transport.Workspace) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.removed = append(f.removed, w.StateDir)
	return os.RemoveAll(w.StateDir)
}

func newPlugin(t *testing.T) (*NodePlugin, *fakeTransport, string) {
	t.Helper()
	state, err := os.MkdirTemp("", "cs")
	must(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(state) })
	f := &fakeTransport{}
	p := &NodePlugin{StateDir: state, UID: uint32(os.Getuid()), GID: uint32(os.Getgid()), Transport: f,
		Grant: func(pub volattr.Publication) (string, error) { return fmt.Sprint(pub.Epoch), nil }, vols: map[string]*volume{}, AllowedNamespaces: []string{"ws"}}
	return p, f, filepath.Join(state, "target")
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func exists(path string) bool { _, err := os.Lstat(path); return err == nil }

func wantCode(t *testing.T, err error, c codes.Code) {
	t.Helper()
	if status.Code(err) != c {
		t.Fatalf("code = %v (%v), want %v", status.Code(err), err, c)
	}
}

func publishVol(p *NodePlugin, id, workspace, target, namespace string) error {
	attrs := volattr.Publication{Workspace: workspace, Epoch: 1, Repo: "gh:o/r", Commit: testCommit}.Attributes()
	attrs[volattr.PodUIDAttr] = "abc-123"
	if namespace != "" {
		attrs[volattr.PodNamespaceAttr] = namespace
	}
	_, err := p.NodePublishVolume(context.Background(), &csi.NodePublishVolumeRequest{VolumeId: id, TargetPath: target, VolumeContext: attrs})
	return err
}

func unpublishVol(p *NodePlugin, id, target string) error {
	_, err := p.NodeUnpublishVolume(context.Background(), &csi.NodeUnpublishVolumeRequest{VolumeId: id, TargetPath: target})
	return err
}

func TestPublishAttachesOnceAndUnpublishDetachesAndRemoves(t *testing.T) {
	t.Parallel()
	p, f, tgt := newPlugin(t)
	must(t, publishVol(p, "v1", "b", tgt, "ws"))
	must(t, publishVol(p, "v1", "b", tgt, "ws"))
	if len(f.attach) != 1 || f.attach[0].StateDir != p.volDir("v1") || f.attach[0].Target != tgt || f.attach[0].Base.String() != testCommit {
		t.Fatalf("attach calls = %+v", f.attach)
	}
	sock := filepath.Join(p.ctlPath("abc-123", "b"), volattr.CtlSocket)
	c, err := net.Dial("unix", sock)
	must(t, err)
	_, err = c.Write([]byte("{\"op\":\"token\"}\n"))
	must(t, err)
	if line, err := bufio.NewReader(c).ReadString('\n'); err != nil || !strings.Contains(line, "treehex") {
		t.Fatalf("the control socket answers %q, %v: it does not serve the attachment", line, err)
	}
	_ = c.Close()
	must(t, os.WriteFile(filepath.Join(p.ctlPath("abc-123", "b"), "pod-file"), []byte("x"), 0o600))
	must(t, unpublishVol(p, "v1", tgt))
	if exists(p.ctlPath("abc-123", "b")) || exists(p.volDir("v1")) || len(f.removed) != 1 {
		t.Fatal("unpublish left the control directory or the volume")
	}
	if _, err := net.Dial("unix", sock); err == nil {
		t.Fatal("the control socket still answers after the unpublish")
	}
}

func TestAttachFailureMapsItsKindAndKeepsTheControlDirectory(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		err  error
		code codes.Code
	}{
		{transport.Wrap(transport.ErrInvalid, "boom"), codes.InvalidArgument},
		{transport.Wrap(transport.ErrPrecondition, "boom"), codes.FailedPrecondition},
		{transport.Wrap(transport.ErrUnavailable, "boom"), codes.Unavailable},
		{transport.Wrap(transport.ErrDenied, "boom"), codes.PermissionDenied},
		{errors.New("boom"), codes.Internal},
	} {
		p, f, tgt := newPlugin(t)
		f.fail = c.err
		must(t, os.MkdirAll(p.volDir("v1"), 0o700))
		must(t, os.WriteFile(filepath.Join(p.volDir("v1"), ctlDirFile), []byte("recovery"), 0o600))
		wantCode(t, publishVol(p, "v1", "b", tgt, "ws"), c.code)
		if b, _ := os.ReadFile(filepath.Join(p.volDir("v1"), ctlDirFile)); string(b) != "recovery" {
			t.Fatalf("%v: a refused publish rewrote the recovery file: %q", c.code, b)
		}
		if !exists(p.ctlPath("abc-123", "b")) || p.Mounts() != 0 {
			t.Fatalf("%v: the control directory went or the volume counts as mounted", c.code)
		}
	}
}

func TestUnpublishFailureKeepsTheControlSocketServed(t *testing.T) {
	t.Parallel()
	p, f, tgt := newPlugin(t)
	f.detach = transport.Wrap(transport.ErrUnavailable, "an overlay still references the volume")
	must(t, publishVol(p, "v1", "b", tgt, "ws"))
	wantCode(t, unpublishVol(p, "v1", tgt), codes.Unavailable)
	c, err := net.Dial("unix", filepath.Join(p.ctlPath("abc-123", "b"), volattr.CtlSocket))
	if err != nil || p.Mounts() != 1 || !exists(p.volDir("v1")) {
		t.Fatalf("the volume went while the detach failed: %v", err)
	}
	_ = c.Close()
	p.vols["v1"].lay.att.(*fakeAtt).detach = nil
	must(t, unpublishVol(p, "v1", tgt))
	if p.Mounts() != 0 || exists(p.volDir("v1")) {
		t.Fatal("the retry left the volume")
	}
}

func TestPublishRefusesAPodOutsideTheAllowedNamespaces(t *testing.T) {
	t.Parallel()
	p, f, tgt := newPlugin(t)
	wantCode(t, publishVol(p, "v1", "b", tgt, "other"), codes.PermissionDenied)
	wantCode(t, publishVol(p, "v1", "b", tgt, ""), codes.InvalidArgument)
	ctlAttrs := volattr.CtlAttributes("b")
	ctlAttrs[volattr.PodUIDAttr], ctlAttrs[volattr.PodNamespaceAttr] = "abc-123", "other"
	_, err := p.NodePublishVolume(context.Background(), &csi.NodePublishVolumeRequest{VolumeId: "c1", TargetPath: tgt, VolumeContext: ctlAttrs})
	wantCode(t, err, codes.PermissionDenied)
	p.AllowedNamespaces = nil
	wantCode(t, publishVol(p, "v1", "b", tgt, "ws"), codes.PermissionDenied)
	if len(f.attach) != 0 {
		t.Fatal("a refused pod attached a workspace")
	}
	p.AllowedNamespaces = []string{"ws"}
	must(t, publishVol(p, "v1", "b", tgt, "ws"))
}

func TestAPublishRefusesAnAttributeThatTheBuildDoesNotKnowAndNamesIt(t *testing.T) {
	t.Parallel()
	p, f, tgt := newPlugin(t)
	p.Attach = &AttachConfig{}
	pub := volattr.Publication{Workspace: "w1", Epoch: 1, Repo: "gh:o/r", Commit: testCommit}
	for kind, attrs := range map[string]map[string]string{
		"workspace": pub.Attributes(),
		"ctl":       volattr.CtlAttributes("w1"),
		"repos":     volattr.Repos{Workspace: "w1", AttachURL: "https://cp.example/attach"}.Attributes(),
	} {
		attrs[volattr.PodUIDAttr], attrs[volattr.PodNamespaceAttr], attrs["new-option"] = "abc-123", "ws", "secret-value"
		_, err := p.NodePublishVolume(t.Context(), &csi.NodePublishVolumeRequest{VolumeId: "v1", TargetPath: tgt, VolumeContext: attrs})
		wantCode(t, err, codes.FailedPrecondition)
		if !strings.Contains(err.Error(), `"new-option"`) || strings.Contains(err.Error(), "secret-value") {
			t.Errorf("%s: the refusal must name the attribute and not its value: %v", kind, err)
		}
	}
	if len(f.attach) != 0 || len(p.vols) != 0 || len(p.reposPods) != 0 {
		t.Fatal("a refused volume left state")
	}
}

func TestEveryFailedPublishLogsOneErrorWithTheAttributeNamesAndNoValue(t *testing.T) {
	t.Parallel()
	const secret = "secret-value"
	workspace := volattr.Publication{Workspace: "w1", Epoch: 1, Repo: "gh:o/r", Commit: testCommit}.Attributes
	ctlVol := func() map[string]string { return volattr.CtlAttributes("w1") }
	reposVol := volattr.Repos{Workspace: "w1", AttachURL: "https://cp.example/attach"}.Attributes
	set := func(k, v string) func(map[string]string) { return func(a map[string]string) { a[k] = v } }
	for name, c := range map[string]struct {
		attrs      func() map[string]string
		mod        func(map[string]string)
		mode, id   string
		noPod, noW bool
	}{
		"unknown, workspace": {attrs: workspace, mod: set("new-option", secret), mode: "mount", id: "v1"},
		"unknown, ctl":       {attrs: ctlVol, mod: set("new-option", secret), mode: "ctl", id: "v1"},
		"unknown, repos":     {attrs: reposVol, mod: set("new-option", secret), mode: "repos", id: "v1"},
		"namespace":          {attrs: workspace, mod: set(volattr.PodNamespaceAttr, ""), mode: "mount", id: "v1"},
		"other namespace":    {attrs: workspace, mod: set(volattr.PodNamespaceAttr, secret), mode: "mount", id: "v1"},
		"no volume id":       {attrs: workspace, mod: set("runtime", secret), mode: "mount"},
		"epoch":              {attrs: workspace, mod: set("epoch", secret), mode: "mount", id: "v1"},
		"commit":             {attrs: workspace, mod: set("commit", secret+strings.Repeat("x", 40-len(secret))), mode: "mount", id: "v1"},
		"layer-env, repeat":  {attrs: workspace, mod: set("layer-env", `{"tools":{"secret-value":"a","secret-value":"b"}}`), mode: "mount", id: "v1"},
		"layer-env, type":    {attrs: workspace, mod: set("layer-env", `{"tools":{"secret-value":1}}`), mode: "mount", id: "v1"},
		"layer-env, unknown": {attrs: workspace, mod: set("layer-env", `{"secret-value":"a"}`), mode: "mount", id: "v1"},
		"workspace name":     {attrs: workspace, mod: set("workspace", secret+"/"), mode: "mount", id: "v1", noW: true},
		"ctl without a pod":  {attrs: ctlVol, mod: set(volattr.PodUIDAttr, ""), mode: "ctl", id: "v1", noPod: true},
		"attach url":         {attrs: reposVol, mod: set("attach-url", secret), mode: "repos", id: "v1"},
		"attach":             {attrs: workspace, mod: set("runtime", "r"), mode: "mount", id: "v1"},
	} {
		p, f, tgt := newPlugin(t)
		var log bytes.Buffer
		p.Logger, p.NodeID, p.Attach = slog.New(slog.NewJSONHandler(&log, nil)), "n1", &AttachConfig{}
		f.fail = errors.New("no attach")
		attrs := c.attrs()
		attrs[volattr.PodUIDAttr], attrs[volattr.PodNamespaceAttr] = "abc-123", "ws"
		c.mod(attrs)
		if _, err := p.NodePublishVolume(t.Context(), &csi.NodePublishVolumeRequest{VolumeId: c.id, TargetPath: tgt, VolumeContext: attrs}); err == nil {
			t.Fatalf("%s: the publish did not fail", name)
		}
		var rec struct {
			Level, Msg, Mode, Node, Error string
			Mount                         string `json:"mount_id"`
			Workspace                     string `json:"workspace_id"`
			Pod                           string `json:"pod_uid"`
			Attributes                    []string
		}
		if err := json.Unmarshal(log.Bytes(), &rec); err != nil {
			t.Errorf("%s: want one record: %v in %q", name, err, log.String())
			continue
		}
		pod, ws := "abc-123", "w1"
		if c.noPod {
			pod = ""
		}
		if c.noW {
			ws = ""
		}
		if rec.Level != "ERROR" || rec.Msg != "NodePublishVolume failed" || rec.Mode != c.mode || rec.Node != "n1" || rec.Error == "" ||
			rec.Mount != c.id || rec.Workspace != ws || rec.Pod != pod || !slices.Equal(rec.Attributes, slices.Sorted(maps.Keys(attrs))) {
			t.Errorf("%s: record %s", name, log.String())
		}
		if strings.Contains(log.String(), secret) {
			t.Errorf("%s: the record holds an attribute value: %s", name, log.String())
		}
	}
}

func TestWorkspaceVolumesOfOnePodKeepSeparateControlDirectories(t *testing.T) {
	t.Parallel()
	p, _, tgt := newPlugin(t)
	t1, t2 := tgt+"1", tgt+"2"
	must(t, publishVol(p, "v1", "b", t1, "ws"))
	must(t, publishVol(p, "v2", "c", t2, "ws"))
	wantCode(t, publishVol(p, "v3", "b", tgt+"3", "ws"), codes.FailedPrecondition)
	ctlB, ctlC := p.ctlPath("abc-123", "b"), p.ctlPath("abc-123", "c")
	if !exists(ctlB) || !exists(ctlC) {
		t.Fatal("a workspace volume has no control directory of its own")
	}
	must(t, unpublishVol(p, "v1", t1))
	if exists(ctlB) || !exists(ctlC) {
		t.Fatalf("after the unpublish of v1: control directory of b exists = %v, of c = %v", exists(ctlB), exists(ctlC))
	}
}

func TestVolumeIDMustBeOnePathElement(t *testing.T) {
	t.Parallel()
	p, f, tgt := newPlugin(t)
	for _, id := range []string{".", "..", "a/b", "", "a\x00b", strings.Repeat("x", 256)} {
		wantCode(t, publishRepos(p, id, tgt, nil), codes.InvalidArgument)
		wantCode(t, unpublishVol(p, id, tgt), codes.InvalidArgument)
		wantCode(t, publishVol(p, id, "b", tgt, "ws"), codes.InvalidArgument)
	}
	if len(f.attach) != 0 {
		t.Fatal("an invalid volume id attached a workspace")
	}
}

// An unmount that hangs holds only its own volume. A failure hangs here until the test deadline.
func TestUnpublishOfOneVolumeDoesNotBlockAnother(t *testing.T) {
	t.Parallel()
	p, _, tgt := newPlugin(t)
	t1, t2 := tgt+"1", tgt+"2"
	must(t, publishVol(p, "v1", "b", t1, "ws"))
	must(t, publishVol(p, "v2", "c", t2, "ws"))
	entered, release := make(chan struct{}), make(chan struct{})
	p.vols["v2"].lay.att = &blockingAtt{fakeAtt: p.vols["v2"].lay.att.(*fakeAtt), entered: entered, release: release}
	slow := make(chan error, 1)
	go func() { slow <- unpublishVol(p, "v2", t2) }()
	<-entered
	fast := make(chan error, 1)
	go func() { fast <- unpublishVol(p, "v1", t1) }()
	must(t, <-fast)
	close(release)
	must(t, <-slow)
}

type blockingAtt struct {
	*fakeAtt
	entered, release chan struct{}
}

func (a *blockingAtt) Detach(ctx context.Context) error {
	close(a.entered)
	<-a.release
	return a.fakeAtt.Detach(ctx)
}

// A unix socket path holds at most 107 bytes, and a 36-byte pod UID with a 64-byte workspace would pass it under any
// layout that names them. A state directory that is too long fails the publish with a message that names the path.
func TestControlSocketPathStaysUnderTheLimit(t *testing.T) {
	t.Parallel()
	p, _, tgt := newPlugin(t)
	uid, ws := "01234567-89ab-cdef-0123-456789abcdef", strings.Repeat("w", 64)
	pub := func(id string) error {
		attrs := volattr.Publication{Workspace: ws, Epoch: 1, Repo: "gh:o/r", Commit: testCommit}.Attributes()
		attrs[volattr.PodUIDAttr], attrs[volattr.PodNamespaceAttr] = uid, "ws"
		_, err := p.NodePublishVolume(context.Background(), &csi.NodePublishVolumeRequest{VolumeId: id, TargetPath: tgt, VolumeContext: attrs})
		return err
	}
	must(t, pub("v1"))
	long := filepath.Join(p.StateDir, strings.Repeat("d", 100))
	must(t, os.MkdirAll(long, 0o755))
	p.StateDir = long
	err := pub("v2")
	wantCode(t, err, codes.InvalidArgument)
	if !strings.Contains(err.Error(), "socket path") {
		t.Errorf("err = %v, want it to name the socket path", err)
	}
}

func TestServeAnswersWhileTheCacheSweepRuns(t *testing.T) {
	t.Parallel()
	p, _, _ := newPlugin(t)
	started, release := make(chan struct{}), make(chan struct{})
	p.SweepCache = func(string) { close(started); <-release }
	sock := filepath.Join(p.StateDir, "s.sock")
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- p.Serve(ctx, sock) }()
	<-started
	conn, err := grpc.NewClient("unix://"+sock, grpc.WithTransportCredentials(insecure.NewCredentials()))
	must(t, err)
	defer conn.Close()
	if _, err := csi.NewIdentityClient(conn).Probe(ctx, &csi.ProbeRequest{}); err != nil {
		t.Fatal(err)
	}
	close(release)
	cancel()
	<-done
}

// TestAServerThatDoesNotOwnTheCacheLeavesTheSocketOfTheOwner: a second plugin on the same state must fail before it
// replaces the socket, or the running plugin loses its endpoint.
func TestAServerThatDoesNotOwnTheCacheLeavesTheSocketOfTheOwner(t *testing.T) {
	t.Parallel()
	p, _, _ := newPlugin(t)
	seg := filepath.Join(p.StateDir, "cache", "seg")
	must(t, os.MkdirAll(seg, 0o755))
	held, err := os.Open(seg)
	must(t, err)
	defer held.Close()
	must(t, syscall.Flock(int(held.Fd()), syscall.LOCK_EX))
	sock := filepath.Join(p.StateDir, "owner.sock")
	must(t, os.WriteFile(sock, []byte("owner"), 0o600))
	if err := p.Serve(t.Context(), sock); err == nil {
		t.Fatal("a plugin served on a cache that another process owns")
	}
	if b, _ := os.ReadFile(sock); string(b) != "owner" {
		t.Error("a refused plugin replaced the socket of the owner")
	}
}

func TestRebindMovesTheEpochOfTheGrantsOfOneMount(t *testing.T) {
	t.Parallel()
	p, f, tgt := newPlugin(t)
	must(t, publishVol(p, "v1", "b", tgt, "ws"))
	grant := func() string {
		g, err := f.attach[0].Cache.Store.(*store.HTTPStore).Grant(context.Background())
		must(t, err)
		return g
	}
	if g := grant(); g != "1" {
		t.Fatalf("grant epoch = %s, want the epoch of the volume attributes", g)
	}
	p.vols["v1"].lay.epoch.Raise(3)
	if g := grant(); g != "3" {
		t.Fatalf("grant epoch = %s after a rebind to 3", g)
	}
}

func TestARebindNeedsAGrantForTheMountThatItMoves(t *testing.T) {
	t.Parallel()
	key, err := signing.Generate()
	must(t, err)
	now := time.Now().Unix()
	good := grant.Claims{Scope: grant.ScopeRebind, WS: "b", Epoch: 3, Repo: "gh:o/r", PodUID: "abc-123", Exp: now + 60}
	with := func(f func(*grant.Claims)) string {
		c := good
		f(&c)
		tok, err := grant.Signer{Kid: "cp", Key: key}.Mint(c)
		must(t, err)
		return tok
	}
	verifier := &AttachConfig{Verifier: grant.NewVerifier(grant.Key{Kid: "cp", Public: key.Public(), Scopes: []grant.Scope{grant.ScopeRebind, grant.ScopeAttach}})}
	for _, c := range []struct {
		name    string
		token   string
		attach  *AttachConfig
		require bool
		ok      bool
	}{
		{"its grant", with(func(*grant.Claims) {}), verifier, true, true},
		{"another workspace", with(func(c *grant.Claims) { c.WS = "c" }), verifier, false, false},
		{"another epoch", with(func(c *grant.Claims) { c.Epoch = 4 }), verifier, false, false},
		{"another repository", with(func(c *grant.Claims) { c.Repo = "gh:o/s" }), verifier, false, false},
		{"another pod", with(func(c *grant.Claims) { c.PodUID = "abc-124" }), verifier, false, false},
		{"an expired grant", with(func(c *grant.Claims) { c.Exp = now - 1 }), verifier, false, false},
		{"an attach grant", with(func(c *grant.Claims) {
			c.Scope, c.Commit, c.VolumeID, c.Name = grant.ScopeAttach, testCommit, "v1", "o/r"
		}), verifier, false, false},
		{"no grant", "", verifier, false, true},
		{"no grant where one is needed", "", verifier, true, false},
		{"a grant that no key can check", "mg1.x.y", nil, false, true},
	} {
		p, _, tgt := newPlugin(t)
		p.Attach, p.RequireRebindGrant = c.attach, c.require
		must(t, publishVol(p, "v1", "b", tgt, "ws"))
		if err := p.vols["v1"].lay.host.Srv.AllowRebind(c.token, 3); (err == nil) != c.ok {
			t.Errorf("%s: %v, want ok %v", c.name, err, c.ok)
		}
	}
}

func TestADamagedNodeCacheFailsInsideAttachNotBefore(t *testing.T) {
	t.Parallel()
	p, f, tgt := newPlugin(t)
	must(t, os.WriteFile(filepath.Join(p.StateDir, "cache"), []byte("not a directory"), 0o600))
	wantCode(t, publishVol(p, "v1", "b", tgt, "ws"), codes.Internal)
	if len(f.attach) != 1 {
		t.Fatalf("attach calls = %d: the cache was opened before the transport released stale mounts", len(f.attach))
	}
}

type validatingTransport struct{ fakeTransport }

func (v *validatingTransport) Validate(transport.Workspace) error {
	return transport.Wrap(transport.ErrInvalid, "a character that the transport cannot carry")
}

func TestARequestTheTransportRefusesByNameTouchesNothing(t *testing.T) {
	t.Parallel()
	p, _, tgt := newPlugin(t)
	v := &validatingTransport{}
	p.Transport = v
	wantCode(t, publishVol(p, "v1", "b", tgt, "ws"), codes.InvalidArgument)
	if exists(p.ctlPath("abc-123", "b")) || exists(filepath.Join(p.StateDir, "ctl")) || len(v.attach) != 0 {
		t.Fatal("a refused request created or claimed the control directory, or reached Attach")
	}
}

func TestAServeWhoseServerAFinishedTakeoverStoppedBeforeGRPCServedEndsWithoutAnErrorAndWithALiveContext(t *testing.T) {
	t.Parallel()
	p, _, _ := newPlugin(t)
	p.Bound = func() error {
		p.completed.Store(true)
		p.mu.Lock()
		s := p.srv
		p.mu.Unlock()
		s.Stop()
		return nil
	}
	if err := p.Serve(t.Context(), filepath.Join(p.StateDir, "s.sock")); err != nil {
		t.Fatalf("a takeover that stopped the server before gRPC served made Serve fail: %v", err)
	}
}

// Catches a readiness probe that passes for a cold start that then fails and never serves.
func TestAColdStartIsReadyOnlyWhenItsBoundStepsRan(t *testing.T) {
	t.Parallel()
	for _, want := range []error{nil, errors.New("no record")} {
		p, _, _ := newPlugin(t)
		var steps []string
		p.OnReady = func() { steps = append(steps, "ready") }
		p.Bound = func() error {
			steps = append(steps, "bound")
			p.completed.Store(true)
			p.srv.Stop()
			return want
		}
		if err := p.Serve(t.Context(), filepath.Join(p.StateDir, "s.sock")); !errors.Is(err, want) {
			t.Fatalf("Serve gave %v, want %v", err, want)
		}
		if got := strings.Join(steps, " "); got != map[bool]string{true: "bound ready", false: "bound"}[want == nil] {
			t.Fatalf("the steps with the error %v were %q", want, got)
		}
	}
}

type lostAtt struct {
	fakeAtt
	lost bool
}

func (a *lostAtt) Lost() bool { return a.lost }

// Catches a publish that has only begun, or a volume whose server ended, that counts as a volume that is served.
func TestTargetsTellsAServedVolumeFromOneThatIsNot(t *testing.T) {
	t.Parallel()
	p, _, _ := newPlugin(t)
	if _, err := p.reservePublish("begun", "/begun"); err != nil {
		t.Fatal(err)
	}
	for id, lost := range map[string]bool{"good": false, "broken": true} {
		p.vols[id] = &volume{lay: &attached{att: &lostAtt{lost: lost}}, rec: &volumeRecord{target: "/" + id}}
	}
	p.vols["ctl"] = &volume{ready: true, rec: &volumeRecord{target: "/ctl"}}
	p.vols["ending"] = &volume{}
	want := map[string]Service{"/begun": Unsettled, "/good": Served, "/broken": Broken, "/ctl": Served}
	if got := p.Targets(); !maps.Equal(got, want) {
		t.Fatalf("the targets are %v, want %v", got, want)
	}
}

// Catches a plugin that closes the host of a publish that failed: the transport can still need it for its teardown.
func TestAFailedAttachLeavesTheHostToTheTransport(t *testing.T) {
	t.Parallel()
	p, f, target := newPlugin(t)
	f.fail = transport.ErrUnavailable
	wantCode(t, publishVol(p, "v1", "w1", target, "ws"), codes.Unavailable)
	h := f.attach[0].Host.(*ctlhost.Host)
	if h.Closed() {
		t.Error("the plugin closed the host")
	}
	h.Close()
}

func TestPublishAndUnpublishThroughAStateLink(t *testing.T) {
	t.Parallel()
	p, _, tgt := newPlugin(t)
	link := p.StateDir + "-link"
	must(t, os.Symlink(p.StateDir, link))
	defer os.Remove(link)
	var err error
	p.StateDir, err = ResolveStateDir(link)
	must(t, err)
	must(t, publishVol(p, "v1", "b", tgt, "ws"))
	must(t, unpublishVol(p, "v1", tgt))
}
