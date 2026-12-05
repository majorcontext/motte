//go:build linux

package csi

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"

	"github.com/majorcontext/motte/grant"
	"github.com/majorcontext/motte/internal/gitpack"
	telemetry "github.com/majorcontext/motte/internal/vfs/tel"
	"github.com/majorcontext/motte/internal/vfs/transport/transporttest"
	volattr "github.com/majorcontext/motte/volume"
)

func publishRepos(p *NodePlugin, id, target string, mod func(map[string]string)) error {
	attrs := volattr.Repos{Workspace: "w1", AttachURL: "https://cp.example/attach", Budget: 10 * time.Second}.Attributes()
	attrs[volattr.PodUIDAttr] = "pod-1"
	attrs[volattr.PodNamespaceAttr] = "ws"
	if mod != nil {
		mod(attrs)
	}
	_, err := p.NodePublishVolume(context.Background(), &csi.NodePublishVolumeRequest{VolumeId: id, TargetPath: target, VolumeContext: attrs})
	return err
}

func TestAReposVolumeNeedsTheAttachKey(t *testing.T) {
	t.Parallel()
	p, _, tgt := newPlugin(t)
	wantCode(t, publishRepos(p, "r1", tgt, nil), codes.FailedPrecondition)
	if len(p.vols) != 0 {
		t.Fatalf("a refused volume stays in the table: %v", p.vols)
	}
}

func TestAReposVolumeIsRefusedForABadRequest(t *testing.T) {
	t.Parallel()
	p, _, tgt := newPlugin(t)
	p.Attach = &AttachConfig{}
	for name, c := range map[string]struct {
		mod  func(map[string]string)
		code codes.Code
	}{
		"no attach url":     {func(a map[string]string) { delete(a, "attach-url") }, codes.InvalidArgument},
		"a file url":        {func(a map[string]string) { a["attach-url"] = "file:///x" }, codes.InvalidArgument},
		"no pod uid":        {func(a map[string]string) { delete(a, volattr.PodUIDAttr) }, codes.InvalidArgument},
		"another namespace": {func(a map[string]string) { a[volattr.PodNamespaceAttr] = "other" }, codes.PermissionDenied},
	} {
		wantCode(t, publishRepos(p, "r1", tgt, c.mod), c.code)
		if len(p.vols) != 0 || len(p.reposPods) != 0 {
			t.Fatalf("%s: a refused volume left state: %v %v", name, p.vols, p.reposPods)
		}
	}
}

func TestAPodGetsOneReposVolume(t *testing.T) {
	t.Parallel()
	p, _, tgt := newPlugin(t)
	p.Attach = &AttachConfig{}
	p.reposPods = map[string]string{"pod-1": "r0"}
	wantCode(t, publishRepos(p, "r1", tgt, nil), codes.FailedPrecondition)
	if len(p.vols) != 0 {
		t.Fatalf("the refused second volume stays in the table: %v", p.vols)
	}
}

func TestTheConfigOfAnAttachmentNamesATreeAndLeavesTheCacheToTheLowerLayer(t *testing.T) {
	t.Parallel()
	p, _, _ := newPlugin(t)
	w := transporttest.NewWorkspace(t, map[string]string{"README": "hello"})
	c := grant.Claims{Scope: grant.ScopeAttach, WS: "att", Epoch: 1, Repo: "n:o/r", Commit: w.Base.String(), PodUID: "p", VolumeID: "v", Name: "o/r", Exp: 1}
	cfg, err := p.reposConfig(t.Context(), w.Cache.Store, c, telemetry.Telemetry{})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Base != (gitpack.SHA{}) || cfg.Tree == (gitpack.SHA{}) {
		t.Errorf("base %v and tree %v: a mount serves a commit or a tree, not both, and an attachment serves a tree", cfg.Base, cfg.Tree)
	}
	if cfg.Cache != nil || cfg.CacheDir != filepath.Join(p.StateDir, "cache") {
		t.Errorf("cache %v dir %q: the lower layer must open and close the shared node cache with its segments", cfg.Cache, cfg.CacheDir)
	}
}
