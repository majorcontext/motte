//go:build linux

package linux_test

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc"

	"go.majorcontext.com/motte/attach"
	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/internal/vfs/transport/transporttest"
	"go.majorcontext.com/motte/signing"
	"go.majorcontext.com/motte/volume"
	"go.majorcontext.com/tools/testcount"
)

// reposDirFiles entries do not fit in one answer of the kernel to a small read of the directory.
const reposDirFiles = 300

// attachPlane is the control plane of the repos volumes of a test: it answers every name with the commit and counts the
// requests for each name. The control plane of a caller may make a new attachment for each request.
type attachPlane struct {
	url, keyFile string
	mu           sync.Mutex
	asked        map[string]int
}

func (a *attachPlane) count(name string) int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.asked[name]
}

func (r *csiRig) attachPlane(t *testing.T, commit string) *attachPlane {
	t.Helper()
	raw, err := os.ReadFile(r.key)
	mustf(t, err, "read the node key")
	var k struct{ Key string }
	mustf(t, json.Unmarshal(raw, &k), "node key")
	node, err := signing.ParsePrivate(k.Key)
	mustf(t, err, "node key")
	cp, err := signing.Generate()
	mustf(t, err, "attach key")
	a := &attachPlane{keyFile: filepath.Join(r.dir, "attach.json"), asked: map[string]int{}}
	body, _ := json.Marshal(map[string]string{"kid": "cp", "key": cp.Public().String()})
	mustf(t, os.WriteFile(a.keyFile, body, 0o600), "write the attach key")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		body, _ := io.ReadAll(req.Body)
		sig, _ := base64.RawURLEncoding.DecodeString(req.Header.Get(attach.SignatureHeader))
		ask, err := attach.VerifyRequest(node.Public(), body, sig, time.Now())
		if err != nil {
			http.Error(w, "refused", http.StatusForbidden)
			return
		}
		a.mu.Lock()
		a.asked[ask.Name]++
		a.mu.Unlock()
		tok, err := grant.Signer{Kid: "cp", Key: cp}.Mint(grant.Claims{Scope: grant.ScopeAttach, WS: "w1", Epoch: 1, Repo: volRepo, Commit: commit,
			PodUID: ask.PodUID, VolumeID: ask.VolumeID, Name: ask.Name, Exp: time.Now().Add(attach.GrantLife).Unix()})
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		_ = json.NewEncoder(w).Encode(attach.Response{Status: attach.Ready, Grant: tok})
	}))
	t.Cleanup(srv.Close)
	a.url = srv.URL
	return a
}

func publishRepos(t *testing.T, node csi.NodeClient, a *attachPlane, id, target, pod string) error {
	t.Helper()
	attrs := podAttrs(volume.Repos{Workspace: "w1", AttachURL: a.url}.Attributes())
	attrs[volume.PodUIDAttr] = pod
	_, err := node.NodePublishVolume(rpcCtx(t), &csi.NodePublishVolumeRequest{VolumeId: id, TargetPath: target, VolumeContext: attrs})
	return err
}

// reposHold is what the workload holds in a repos volume: an open file, a large open file, a directory that it read in
// part, and its current directory.
type reposHold struct {
	small, big, dir *os.File
	names           []string
}

func (h *reposHold) open(repo string) (err error) {
	if h.small, err = os.Open(repo + "/hello.txt"); err != nil {
		return err
	}
	if h.big, err = os.Open(repo + "/big.bin"); err != nil {
		return err
	}
	if h.dir, err = os.Open(repo + "/sub"); err != nil {
		return err
	}
	if h.names, err = transporttest.ReadSomeNames(h.dir); err != nil {
		return err
	}
	return os.Chdir(repo + "/sub")
}

// check reads through everything that open left, and a file of the current directory that no step read before.
func (h *reposHold) check(fresh string) error {
	more, err := transporttest.ReadSomeNames(h.dir)
	if err != nil || len(more) == 0 || len(h.names)+len(more) >= reposDirFiles {
		return fmt.Errorf("the open directory gave %d names after %d of %d: %v", len(more), len(h.names), reposDirFiles, err)
	}
	h.names = append(h.names, more...)
	b, err := readAtFrom(h.small, 0, 64)
	if err != nil || string(b) != "base\n" {
		return fmt.Errorf("the open file reads %q, %v", b, err)
	}
	if b, err = os.ReadFile(fresh); err != nil || string(b) != fresh {
		return fmt.Errorf("the file %s of the current directory reads %q, %v", fresh, b, err)
	}
	return nil
}

func (h *reposHold) close() error {
	names := h.names
	for {
		more, err := transporttest.ReadSomeNames(h.dir)
		if err != nil {
			return err
		}
		if len(more) == 0 {
			break
		}
		names = append(names, more...)
	}
	slices.Sort(names)
	if n := len(slices.Compact(names)); n != reposDirFiles || n != len(names) {
		return fmt.Errorf("the open directory listed %d names, %d of them distinct, want %d", len(names), n, reposDirFiles)
	}
	return errors.Join(h.small.Close(), h.big.Close(), h.dir.Close(), os.Chdir("/"))
}

// privateCopy starts a process whose mount namespace has a private copy of every mount of the node, as an agent on a node
// can have, so an unmount on the node does not reach it. It ends with end or with the test.
func (r *csiRig) privateCopy(t *testing.T, mounted string) (end func()) {
	t.Helper()
	holder := testcount.Command(t, "nsenter", "--mount=/proc/"+r.ns+"/ns/mnt", "unshare", "--mount", "--propagation", "private",
		"sh", "-ec", `grep -q " $1 " /proc/self/mountinfo; echo ready; exec sleep 3600`, "copy", mounted)
	out, err := holder.StdoutPipe()
	mustf(t, err, "the output of the copy")
	mustf(t, holder.Start(), "start the copy")
	end = sync.OnceFunc(func() { _ = holder.Process.Kill(); _ = holder.Wait() })
	t.Cleanup(end)
	line, err := bufio.NewReader(out).ReadString('\n')
	mustf(t, err, "the copy has no mount at %s: %q", mounted, line)
	return end
}

// Catches an unpublish of a repos volume that waits without a limit for a mount namespace that keeps a copy of the mount,
// that says nothing about it, or that forgets the server that runs on.
func TestAnUnpublishOfAReposVolumeEndsWhileAnotherNamespaceHasItsMount(t *testing.T) {
	t.Parallel()
	for name, args := range map[string][]string{"in-tree": {"-fuse-intree", "-takeover"}, "go-fuse": nil} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r, bin := newCSIRig(t), newVFSD(t)
			plane := r.attachPlane(t, r.controlPlane(t))
			d := r.start(t, "the plugin", bin, append(args, "-attach-key-file", plane.keyFile)...)
			node, target := r.node(t), filepath.Join(r.dir, "pod", "repos")
			_, err := node.NodeGetInfo(rpcCtx(t), &csi.NodeGetInfoRequest{}, grpc.WaitForReady(true))
			mustf(t, err, "the plugin does not answer\n%s", d.dump())
			mustf(t, os.MkdirAll(filepath.Dir(target), 0o700), "pod dir")
			mustf(t, publishRepos(t, node, plane, "vr", target, podUID), "publish\n%s", d.dump())
			end := r.privateCopy(t, target)
			ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
			defer cancel()
			_, err = node.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: "vr", TargetPath: target})
			mustf(t, err, "the unpublish\n%s", d.dump())
			if line := d.mustLog(t, "something else kept the file system of a repos volume after its unmount"); !strings.Contains(line, target+" (pid ") {
				t.Fatalf("the log names no holder: %s", line)
			}
			end()
			if args == nil {
				d.mustLog(t, "a FUSE server ended late after the unmount of its volume")
			}
		})
	}
}
