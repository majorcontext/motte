//go:build linux

package linux_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"go.majorcontext.com/tools/testcount"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/store"
	"go.majorcontext.com/motte/internal/vfs/transport/transporttest"
	"go.majorcontext.com/motte/signing"
	"go.majorcontext.com/motte/testserver"
	"go.majorcontext.com/motte/volume"
)

const (
	volRepo = "gh:acme/widgets"
	podUID  = "0a1b2c3d-0000-4000-8000-000000000001"
)

// nodeNamespace starts a process that owns a mount namespace for the whole test. In a cluster every plugin of a node and
// every pod share the namespace of the host, so a mount of one plugin is the mount of the next.
func (r *csiRig) nodeNamespace(t *testing.T) {
	t.Helper()
	if _, err := exec.LookPath("nsenter"); err != nil {
		transporttest.SkipOrFail(t, requireEnv, "the test needs nsenter to join the mount namespace of the node")
	}
	holder := testcount.Command(t, "unshare", "--mount", "sleep", "3600")
	mustf(t, holder.Start(), "start the namespace holder")
	t.Cleanup(func() { _ = holder.Process.Kill(); _ = holder.Wait() })
	pid := strconv.Itoa(holder.Process.Pid)
	mine, err := os.Readlink("/proc/self/ns/mnt")
	mustf(t, err, "read our mount namespace")
	for deadline := time.Now().Add(30 * time.Second); ; { //lint:allow wallclock unshare has no event for the switch of the namespace
		theirs, err := os.Readlink("/proc/" + pid + "/ns/mnt")
		mustf(t, err, "read the mount namespace of the holder")
		if theirs != mine {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the namespace holder did not leave our mount namespace in 30 s")
		}
		time.Sleep(10 * time.Millisecond) //lint:allow wallclock unshare has no event for the switch of the namespace
	}
	r.ns = pid
}

// controlPlane starts a server with the workspace w1 at epoch 1 and one commit, and points the plugin at it. It returns the commit.
// The commit holds a small lower file, a lower file of four chunks that no step reads whole, one more small file for each takeover
// that is first read after it, and names that only the reader of the workload looks up.
func (r *csiRig) controlPlane(t *testing.T) string {
	t.Helper()
	srv := testserver.Start(t)
	op := client.New(srv.URL, client.StaticGrant(srv.OperatorGrant(t)))
	_, err := op.Claim(t.Context(), "w1", api.ClaimRequest{Epoch: 1, Owner: "o", Repo: volRepo})
	mustf(t, err, "claim the workspace")
	var objs []gitpack.Object
	var entries []store.Entry
	file := func(name string, body []byte) {
		entries = append(entries, store.Entry{Name: name, Mode: 0o100644, SHA: put(t, &objs, gitpack.Blob, body)})
	}
	file("hello.txt", []byte("base\n"))
	file("big.bin", bigBytes())
	for _, n := range []string{"h1.txt", "h2.txt"} {
		file(n, []byte(n+"\n"))
	}
	for i := range lookupNames {
		file(fmt.Sprintf("r%03d", i), []byte("x"))
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Name < entries[j].Name })
	root := put(t, &objs, gitpack.Tree, store.EncodeTree(entries))
	commit := put(t, &objs, gitpack.Commit, []byte(fmt.Sprintf("tree %s\nauthor a <a@x> 1700000000 +0000\ncommitter a <a@x> 1700000000 +0000\n\nm\n", root)))
	st := &store.HTTPStore{BaseURL: srv.URL, Grant: client.StaticGrant(srv.NodeGrant(t, "w1", 1, volRepo))}
	mustf(t, st.PutObjects(t.Context(), objs), "put the commit")
	pem, err := srv.Node.Key.(*signing.Private).PEM()
	mustf(t, err, "node key")
	body, _ := json.Marshal(map[string]string{"kid": srv.Node.Kid, "key": string(pem)})
	mustf(t, os.WriteFile(r.key, body, 0o600), "write the grant key")
	r.api = srv.URL
	return commit.String()
}

func (r *csiRig) node(t *testing.T) csi.NodeClient {
	t.Helper()
	conn, err := grpc.NewClient("unix:"+r.sock, grpc.WithTransportCredentials(insecure.NewCredentials()))
	mustf(t, err, "dial the plugin")
	t.Cleanup(func() { _ = conn.Close() })
	return csi.NewNodeClient(conn)
}

func podAttrs(attrs map[string]string) map[string]string {
	attrs[volume.PodUIDAttr], attrs[volume.PodNamespaceAttr] = podUID, "ns"
	return attrs
}

// Gate item 3, the published volume: a workspace volume and its control volume are taken over twice while a workload holds
// descriptors on lower files, drops its page cache before every read of a lower file, reads a range and a file that it
// never read before, looks up lower names it has not seen, and appends to an upper file, all without a pause. The loops
// stress both takeovers and make FUSE requests likely to be in flight during GO and the exit of the old plugin; the test
// does not prove that a request is pending at the exact moment of GO, and the gaps it prints are observations. The test
// fails when a descriptor is lost, an operation errs, the lower content is wrong, a write is lost, the control instance
// changes, a loop makes no progress in the window of a takeover, or the unpublish of the last plugin leaves a mount or a
// state directory of the first one.
func TestAPublishedVolumeSurvivesTwoTakeoversWithItsOpenDescriptorItsWritesAndItsControlInstance(t *testing.T) {
	t.Parallel()
	r, bin := newCSIRig(t), newVFSD(t)
	r.nodeNamespace(t)
	commit := r.controlPlane(t)
	ws, ctl := filepath.Join(r.dir, "pod", "ws"), filepath.Join(r.dir, "pod", "ctl")
	mustf(t, os.MkdirAll(filepath.Dir(ws), 0o700), "pod dir")

	first := r.start(t, "the first plugin", bin, "-fuse-intree", "-takeover")
	first.mustLog(t, answers)
	node := r.node(t)
	_, err := node.NodePublishVolume(rpcCtx(t), &csi.NodePublishVolumeRequest{VolumeId: "vc", TargetPath: ctl, VolumeContext: podAttrs(volume.CtlAttributes("w1"))})
	mustf(t, err, "publish the control volume\n%s", first.dump())
	pub := volume.Publication{Workspace: "w1", Epoch: 1, Repo: volRepo, Commit: commit, Runtime: "e2e"}
	_, err = node.NodePublishVolume(rpcCtx(t), &csi.NodePublishVolumeRequest{VolumeId: "vw", TargetPath: ws, VolumeContext: podAttrs(pub.Attributes())})
	mustf(t, err, "publish the workspace volume\n%s", first.dump())
	for _, id := range []string{"vw"} {
		if _, err := os.Stat(filepath.Join(r.state, "vol", id)); err != nil {
			t.Fatalf("the state directory of %s is missing after the publish: %v", id, err)
		}
	}

	pod := startWorkload(t, r.ns, ws, ctl)
	pod.call("open")
	if got := pod.call("lower").Data; got != "base\n" {
		t.Fatalf("the lower file reads %q before any takeover", got)
	}
	pod.call("big 0")
	instance := pod.call("instance").Instance
	if instance == "" {
		t.Fatal("the control socket answered no instance")
	}
	if m := pod.call("mounts " + r.dir + "/").Mounts; !slices.Contains(m, ws) || !slices.Contains(m, ctl) {
		t.Fatalf("the node namespace shows the mounts %v, want %s and %s", m, ws, ctl)
	}

	pod.call("mark")
	reportGap(t, fmt.Sprintf("baseline, no takeover, window of %d ms", baselineWindow.Milliseconds()), pod.call("window "+strconv.FormatInt(baselineWindow.Milliseconds(), 10)))

	prev := first
	for hop := 1; hop <= 2; hop++ {
		name := []string{"", "the second plugin", "the third plugin"}[hop]
		pod.call("mark")
		next := r.start(t, name, bin, "-fuse-intree", "-takeover")
		prev.mustEnd(t)
		prev.mustExitWith(t, 0)
		next.mustLog(t, answers)
		next.mustLog(t, "the node cache is promoted")
		pod.call("progress")
		m := pod.call("mark")
		reportGap(t, fmt.Sprintf("hop %d", hop), m)
		if m.WriteErr != "" || m.ReadErr != "" {
			t.Fatalf("takeover %d: an operation of the workload failed: write %q, read %q", hop, m.WriteErr, m.ReadErr)
		}
		if got := pod.call("lower").Data; got != "base\n" {
			t.Fatalf("takeover %d: the open descriptor on the lower file reads %q", hop, got)
		}
		pod.call("big " + strconv.Itoa(hop+1))
		pod.call("big 0")
		second := fmt.Sprintf("h%d.txt", hop)
		if got := pod.call("second " + second).Data; got != second+"\n" {
			t.Fatalf("takeover %d: the lower file %s, read first after the takeover, reads %q", hop, second, got)
		}
		if got := pod.call("instance").Instance; got != instance {
			t.Fatalf("takeover %d: the control instance is %q, was %q", hop, got, instance)
		}
		r.answers(t)
		prev = next
	}

	end := pod.call("stop")
	if end.WriteErr != "" || end.ReadErr != "" || end.Writes == 0 || end.Reads == 0 {
		t.Fatalf("the workload made %d writes and %d reads and failed with %q and %q", end.Writes, end.Reads, end.WriteErr, end.ReadErr)
	}
	if v := pod.call("verify"); v.Bad != "" || v.Lines != end.Writes {
		t.Fatalf("the file of the writer holds %d lines for %d writes, first bad: %q", v.Lines, end.Writes, v.Bad)
	}
	pod.call("close")

	node = r.node(t)
	for _, u := range []struct{ id, target string }{{"vw", ws}, {"vc", ctl}} {
		_, err = node.NodeUnpublishVolume(rpcCtx(t), &csi.NodeUnpublishVolumeRequest{VolumeId: u.id, TargetPath: u.target})
		mustf(t, err, "unpublish %s in the plugin that took over\n%s", u.id, prev.dump())
	}
	if m := pod.call("mounts " + r.dir + "/").Mounts; len(m) != 0 {
		t.Fatalf("the node namespace still shows the mounts %v after both unpublishes", m)
	}
	for _, id := range []string{"vw", "vc"} {
		if _, err := os.Lstat(filepath.Join(r.state, "vol", id)); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("the state directory of %s after the unpublish: %v, want it gone", id, err)
		}
	}
	r.answers(t)
	select {
	case <-prev.exited:
		t.Fatalf("the last plugin ended: %s", prev.dump())
	default:
	}
}

func rpcCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second) //lint:allow wallclock a plugin that does not answer an RPC has no event
	t.Cleanup(cancel)
	return ctx
}

const baselineWindow = 3 * time.Second

func reportGap(t *testing.T, what string, m workloadReply) {
	t.Helper()
	row := fmt.Sprintf("%s: %s: the longest gap between two completed writes was %d ms and between two completed read loops %d ms (a loop that is still in flight counts), over %d writes and %d reads so far", t.Name(), what, m.GapMs, m.ReadGapMs, m.Writes, m.Reads)
	t.Log(row)
	path := os.Getenv(promotionLogEnv)
	if path == "" {
		return
	}
	promotionMu.Lock()
	defer promotionMu.Unlock()
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY|os.O_CREATE, 0o644)
	mustf(t, err, "open %s", path)
	defer f.Close()
	_, err = f.WriteString(row + "\n")
	mustf(t, err, "write %s", path)
}
