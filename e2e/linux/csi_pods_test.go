//go:build linux

package linux_test

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.majorcontext.com/tools/testcount"

	"go.majorcontext.com/motte/volume"
)

const (
	quickChecks = "MOTTE_E2E_CHECK_EVERY=50ms"
	// slowChecks keeps a standby from serving for as long as a test runs.
	slowChecks  = "MOTTE_E2E_CHECK_EVERY=1h"
	standsBy    = "another plugin serves this node, which the pod of this process served before, so this process stands by"
	servesAgain = "no plugin serves this node any more, so the pod that stood by serves it again, cold"

	statusStandby = "v1 role=standby takeover=none served=0 lost=unknown"
)

func statusServing(served, lost int) string {
	return fmt.Sprintf("v1 role=serving takeover=ready served=%d lost=%d", served, lost)
}

// pluginPod is one plugin pod: the container runs the command of the chart, and readiness is the probe of the chart.
type pluginPod struct {
	*daemon
	r        *csiRig
	bin, uid string
	env      []string
}

func (r *csiRig) pod(t *testing.T, bin, uid string, env ...string) *pluginPod {
	t.Helper()
	p := &pluginPod{r: r, bin: bin, uid: uid, env: env}
	p.container(t)
	return p
}

const readyFile = "/run/motte-vfsd.ready"

// container starts a container of the pod.
func (p *pluginPod) container(t *testing.T) {
	t.Helper()
	p.daemon = p.r.startEnv(t, p.uid, p.bin, p.env, "-fuse-intree", "-takeover", "-ready-file", readyFile)
}

func (p *pluginPod) ready(t *testing.T) bool {
	t.Helper()
	_, err := p.probe(t, `ready`)
	return err == nil
}

func (p *pluginPod) mustBecomeReady(t *testing.T) {
	t.Helper()
	if out, err := p.probe(t, `n=0; until out=$(ready 2>&1); do n=$((n+1)); [ $n -lt 300 ] || { echo "$out"; exit 1; }; sleep 0.1; done`); err != nil {
		t.Fatalf("the pod did not become ready: %v: %s\n%s", err, out, p.dump())
	}
}

// probe runs a script in the cgroup of the container. Its commands "ready" and "status" are the commands that the kubelet
// and the program outside run; each enters the mount namespace of the container, because the container that starts has none yet.
func (p *pluginPod) probe(t *testing.T, script string) (string, error) {
	t.Helper()
	cmd := testcount.Command(t, "sh", "-c", `echo $$ > "$1/cgroup.procs" || exit 2
ns=$2 bin=$3 state=$4 sock=$5
ready() { nsenter --mount="$ns" "$bin" csi-ready -handoff-socket "$state/csi-handoff.sock" -state "$state" -ready-file `+readyFile+`; }
status() { nsenter --mount="$ns" "$bin" csi-status -endpoint "$sock"; }
`+script, "probe", p.cgroup, fmt.Sprintf("/proc/%d/ns/mnt", p.cmd.Process.Pid), p.bin, p.r.state, p.r.sock)
	out, err := cmd.CombinedOutput()
	return string(out), err
}

// mustHaveStatus waits, because the plugin is ready before its takeover server has its name.
func (p *pluginPod) mustHaveStatus(t *testing.T, want string) {
	t.Helper()
	if out, err := p.probe(t, `n=0; until out=$(status 2>&1) && [ "$out" = "`+want+`" ]; do n=$((n+1)); [ $n -lt 100 ] || { echo "$out"; exit 1; }; sleep 0.1; done`); err != nil {
		t.Fatalf("the status is %q, %v, want %q\n%s", out, err, want, p.dump())
	}
}

type podRig struct {
	*csiRig
	commit   string
	old, new *pluginPod
}

func (r *podRig) target(id string) string { return filepath.Join(r.dir, "pod-"+id, "ws") }

// crash ends the plugin with its container, as the kernel does when the memory is short.
func (p *pluginPod) crash(t *testing.T) {
	t.Helper()
	mustf(t, p.cmd.Process.Kill(), "SIGKILL to the plugin")
	p.mustEnd(t)
}

// terminate ends the container with the SIGTERM of the runtime.
func (p *pluginPod) terminate(t *testing.T) {
	t.Helper()
	mustf(t, p.cmd.Process.Signal(syscall.SIGTERM), "SIGTERM to the pod")
	p.mustEnd(t)
	p.mustExitWith(t, 0)
}

// layered makes the state of a volume that had the given trees as its layers, which the next publish mounts again.
func (r *podRig) layered(t *testing.T, id string, trees ...int) {
	t.Helper()
	var rec []string
	for _, n := range trees {
		rec = append(rec, strings.Repeat("0", 64)+" tree "+r.layers[n])
	}
	r.seed(t, id, strings.Join(rec, "\n"))
}

// seed makes the state of a volume with an edit whose record of its layers is rec.
func (r *podRig) seed(t *testing.T, id, rec string) {
	t.Helper()
	dir := filepath.Join(r.state, "vol", id)
	mustf(t, errors.Join(os.MkdirAll(filepath.Join(dir, "upper"), 0o755), os.WriteFile(filepath.Join(dir, "upper", "seed"), nil, 0o600),
		os.WriteFile(filepath.Join(dir, "base"), []byte(r.commit), 0o600), os.WriteFile(filepath.Join(dir, "layers"), []byte(rec), 0o600)), "the state of %s", id)
}

func (r *podRig) mustShowLayers(t *testing.T, id string, trees ...int) {
	t.Helper()
	for _, n := range trees {
		if out := r.nodeSh(t, "cat "+filepath.Join(r.target(id), layerFile(n))); out != layerFile(n) {
			t.Fatalf("the layer %d of the volume %s reads %q", n, id, out)
		}
	}
}

func (r *podRig) publish(t *testing.T, id string) {
	t.Helper()
	mustf(t, os.MkdirAll(filepath.Dir(r.target(id)), 0o700), "pod dir")
	attrs := volume.Publication{Workspace: "w1", Epoch: 1, Repo: volRepo, Commit: r.commit, Runtime: "e2e"}.Attributes()
	attrs[volume.PodUIDAttr], attrs[volume.PodNamespaceAttr] = podUID[:len(podUID)-2]+fmt.Sprintf("%02s", strings.TrimPrefix(id, "v")), "ns"
	_, err := r.node(t).NodePublishVolume(rpcCtx(t), &csi.NodePublishVolumeRequest{VolumeId: id, TargetPath: r.target(id), VolumeContext: attrs}, grpc.WaitForReady(true))
	mustf(t, err, "publish %s\n%s\n%s", id, r.old.dump(), r.new.dumpIfAny())
	if out := r.nodeSh(t, "cat "+filepath.Join(r.target(id), "hello.txt")); out != "base\n" {
		t.Fatalf("the volume %s reads %q", id, out)
	}
}

func (r *podRig) unpublish(t *testing.T, id string) {
	t.Helper()
	_, err := r.node(t).NodeUnpublishVolume(rpcCtx(t), &csi.NodeUnpublishVolumeRequest{VolumeId: id, TargetPath: r.target(id)}, grpc.WaitForReady(true))
	mustf(t, err, "unpublish %s\n%s", id, r.new.dumpIfAny())
}

// unpublishAfterRollback repeats the call as the kubelet does: the old plugin logs its rollback before it ends the freeze,
// and answers Aborted until then.
func (r *podRig) unpublishAfterRollback(t *testing.T, id string) {
	t.Helper()
	ctx, node := rpcCtx(t), r.node(t)
	for {
		_, err := node.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{VolumeId: id, TargetPath: r.target(id)}, grpc.WaitForReady(true))
		if status.Code(err) == codes.Aborted {
			time.Sleep(5 * time.Millisecond) //lint:allow wallclock the end of the freeze in another process has no event
			continue
		}
		mustf(t, err, "unpublish %s\n%s", id, r.old.dump())
		return
	}
}

func (p *pluginPod) dumpIfAny() string {
	if p == nil {
		return ""
	}
	return p.dump()
}

func (r *podRig) nodeSh(t *testing.T, script string) string {
	t.Helper()
	out, err := testcount.Command(t, "nsenter", "--mount=/proc/"+r.ns+"/ns/mnt", "sh", "-c", script).CombinedOutput()
	mustf(t, err, "%s: %s", script, out)
	return string(out)
}

// newPodRig has an old pod that serves the volume v1.
func newPodRig(t *testing.T, env ...string) *podRig {
	t.Helper()
	return newPodRigFrom(t, newHookVFSD(t), env...)
}

func newPodRigFrom(t *testing.T, bin string, env ...string) *podRig {
	t.Helper()
	r := &podRig{csiRig: newCSIRig(t)}
	r.commit = r.controlPlane(t)
	r.old = r.pod(t, bin, "old", env...)
	r.old.mustBecomeReady(t)
	r.publish(t, "v1")
	return r
}

// Catches an old pod that takes the node back, a pod that hides the volumes that ended with its plugin, a node that stays
// without a plugin, and two plugins that take the node from each other in turns.
func TestAPodThatServedTheNodeStandsByWhileAnotherServesAndServesOnlyWhenNoneDoes(t *testing.T) {
	t.Parallel()
	r := newPodRig(t, slowChecks)
	r.old.mustHaveStatus(t, statusServing(1, 0))
	r.new = r.pod(t, r.old.bin, "new", quickChecks)
	r.old.mustEnd(t)
	r.old.mustExitWith(t, 0)
	r.new.mustBecomeReady(t)
	r.new.mustHaveStatus(t, statusServing(1, 0))
	r.old.container(t)
	r.old.mustLog(t, standsBy)
	r.old.mustBecomeReady(t)
	r.old.mustHaveStatus(t, statusStandby)
	r.new.mustHaveStatus(t, statusServing(1, 0))

	r.new.crash(t)
	r.new.container(t)
	r.new.mustBecomeReady(t)
	r.new.mustHaveStatus(t, statusServing(0, 1))
	r.publish(t, "v2")
	r.new.mustHaveStatus(t, statusServing(1, 1))
	r.old.mustHaveStatus(t, statusStandby)

	r.old.terminate(t)
	r.old.env = []string{quickChecks}
	r.old.container(t)
	r.old.mustLog(t, standsBy)
	r.new.crash(t)
	r.old.mustLog(t, servesAgain)
	r.old.mustBecomeReady(t)
	r.publish(t, "v3")
	r.new.container(t)
	r.new.mustLog(t, standsBy)
	r.new.mustBecomeReady(t)
	r.new.mustHaveStatus(t, statusStandby)
	r.old.mustHaveStatus(t, statusServing(1, 2))
	for _, id := range []string{"v1", "v2", "v3"} {
		r.unpublish(t, id)
	}
	r.old.mustHaveStatus(t, statusServing(0, 0))
}

// settle starts a container of each pod at the same time, and again when it ends, as the kubelet does, until one pod
// stands by. It returns the other one first.
func settle(t *testing.T, a, b *pluginPod) (serving, standby *pluginPod) {
	t.Helper()
	a.container(t)
	b.container(t)
	for {
		for _, p := range [][2]*pluginPod{{a, b}, {b, a}} {
			select {
			case <-p[0].exited:
				p[0].container(t)
			case <-time.After(20 * time.Millisecond): //lint:allow wallclock the end of either container or a line of its log comes first
			}
			if strings.Contains(p[0].dump(), standsBy) {
				p[1].mustBecomeReady(t)
				p[0].mustBecomeReady(t)
				p[0].mustHaveStatus(t, statusStandby)
				return p[1], p[0]
			}
		}
	}
}

// Catches a node that two plugins serve or that none does, when both start on it at the same moment: on a new node, and
// after both ended when both had served the node.
func TestOfTwoPodsThatStartColdTogetherOneServesAndTheOtherStandsBy(t *testing.T) {
	t.Parallel()
	r := &podRig{csiRig: newCSIRig(t)}
	r.commit = r.controlPlane(t)
	bin := newHookVFSD(t)
	pod := func(uid string) *pluginPod {
		return &pluginPod{r: r.csiRig, bin: bin, uid: uid, env: []string{slowChecks}}
	}
	r.new, r.old = settle(t, pod("blue"), pod("green"))
	r.publish(t, "v1")
	r.new.mustHaveStatus(t, statusServing(1, 0))
	r.new.crash(t)
	r.old.crash(t)
	r.new, r.old = settle(t, r.new, r.old)
	r.publish(t, "v2")
	r.new.mustHaveStatus(t, statusServing(1, 1))
	r.old.mustHaveStatus(t, statusStandby)
}

// Catches a rollback, or an image that is too old, that takes a node live: the pod of a release that does not know that a
// pod serves a node once, and that does not copy the private mounts, asks this build for the node, and the other way round.
func TestThePluginOfV0761AndThisBuildRefuseEachOtherAndTheOldOneServesOn(t *testing.T) {
	t.Parallel()
	v0761 := binary(t, "MOTTE_TEST_VFSD_V0761", "")
	for name, bins := range map[string][2]string{"back": {newHookVFSD(t), v0761}, "forward": {v0761, newHookVFSD(t)}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := newPodRigFrom(t, bins[0])
			r.new = r.pod(t, bins[1], "new")
			r.new.mustEnd(t)
			if out := r.new.dump(); !strings.Contains(out, "refused the takeover") || r.new.cmd.ProcessState.ExitCode() == 0 {
				t.Fatalf("the new plugin was not refused: %s", out)
			}
			if name == "back" {
				r.old.mustHaveStatus(t, statusServing(1, 0))
			}
			r.old.mustNotHaveLogged(t, "serving again")
			if out := r.nodeSh(t, "cat "+filepath.Join(r.target("v1"), "big.bin")+" | wc -c"); strings.TrimSpace(out) != strconv.Itoa(len(bigBytes())) {
				t.Fatalf("a file that was read first after the refusal has %s bytes: %s", out, r.old.dump())
			}
			r.publish(t, "v2")
			r.unpublish(t, "v1")
		})
	}
}

// Catches a pod that takes the node over twice because it died in the takeover before it could say that it serves.
func TestAPodWhosePluginDiesInItsTakeoverStandsByAndTheNextPodTakesOver(t *testing.T) {
	t.Parallel()
	hold := filepath.Join(t.TempDir(), "hold")
	mustf(t, os.WriteFile(hold, nil, 0o600), "hold file")
	r := newPodRig(t)
	r.new = r.pod(t, r.old.bin, "new", slowChecks, "MOTTE_E2E_HOLD_STEP=copied", "MOTTE_E2E_HOLD_FILE="+hold)
	if _, ok := r.new.waitMatch(t, heldAt, 90*time.Second); !ok {
		t.Fatalf("the new plugin never reached the step: %s", r.new.dump())
	}
	r.new.crash(t)
	if _, ok := r.old.waitMatch(t, "serving again", 90*time.Second); !ok {
		t.Fatalf("the old plugin did not roll back: %s", r.old.dump())
	}
	r.new.container(t)
	r.new.mustLog(t, standsBy)
	r.new.mustHaveStatus(t, statusStandby)
	next := r.pod(t, r.old.bin, "next", slowChecks)
	r.old.mustEnd(t)
	next.mustBecomeReady(t)
	next.mustHaveStatus(t, statusServing(1, 0))
	r.new.mustHaveStatus(t, statusStandby)
}

// Catches a volume that only the plugin that mounted it can hand over: the third plugin takes the volumes from the second
// one, long after the first one and its mounts are gone, and gives them back at the unpublish.
func TestThreeTakeoversInARowKeepEveryVolumeAndTheLastPluginEndsThem(t *testing.T) {
	t.Parallel()
	r := newPodRig(t)
	r.layered(t, "v2", 0, 1)
	r.publish(t, "v2")
	first := r.old
	for _, uid := range []string{"second", "third", "fourth"} {
		r.new = r.pod(t, first.bin, uid, quickChecks)
		r.new.mustBecomeReady(t)
		r.old.mustEnd(t)
		r.nodeSh(t, "echo "+uid+" >> "+filepath.Join(r.target("v2"), "hops"))
		r.mustShowLayers(t, "v2", 0, 1)
		r.old = r.new
	}
	if out := r.nodeSh(t, "cat "+filepath.Join(r.target("v2"), "hops")); out != "second\nthird\nfourth\n" {
		t.Fatalf("the volume holds %q", out)
	}
	r.layered(t, "v3", 1)
	r.publish(t, "v3")
	r.mustShowLayers(t, "v3", 1)
	for _, id := range []string{"v1", "v2", "v3"} {
		r.unpublish(t, id)
	}
	if left := r.pluginMounts(t, r.new); len(left) != 0 {
		t.Fatalf("the last plugin keeps the mounts %q after the last unpublish", left)
	}
}

// pluginMounts lists the mounts that the plugin of p has in the state directory.
func (r *podRig) pluginMounts(t *testing.T, p *pluginPod) []string {
	t.Helper()
	return r.mountsOf(t, p.cmd.Process.Pid)
}

func (r *podRig) mountsOf(t *testing.T, pid int) []string {
	t.Helper()
	raw, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/mountinfo")
	mustf(t, err, "the mounts of the process %d", pid)
	var out []string
	for _, l := range strings.Split(string(raw), "\n") {
		if f := strings.Fields(l); len(f) > 4 && strings.HasPrefix(f[4], r.state+"/") {
			out = append(out, f[4])
		}
	}
	return out
}

// Catches a takeover that goes on without the mount of a shared layer: a volume that is published later with that layer
// would show an empty one and no error.
func TestATakeoverRefusesWhenTheOldPluginHasNoMountOfASharedLayer(t *testing.T) {
	t.Parallel()
	r := newPodRig(t)
	r.layered(t, "v2", 0)
	r.publish(t, "v2")
	plugin := strconv.Itoa(r.old.cmd.Process.Pid)
	hidden := 0
	for _, m := range r.pluginMounts(t, r.old) {
		if strings.HasPrefix(m, filepath.Join(r.state, "shared")+"/") {
			r.nodeSh(t, "nsenter --mount=/proc/"+plugin+"/ns/mnt umount -l "+m)
			hidden++
		}
	}
	if hidden != 1 {
		t.Fatalf("the old plugin had %d mounts of shared layers, want 1", hidden)
	}
	r.new = r.pod(t, r.old.bin, "new", quickChecks)
	r.new.mustEnd(t)
	if out := r.new.dump(); !strings.Contains(out, "the old process has no mount of the lower") || r.new.cmd.ProcessState.ExitCode() == 0 {
		t.Fatalf("the new plugin did not refuse: %s", out)
	}
	if !r.old.ready(t) {
		t.Fatalf("the old pod is not ready after the refusal: %s", r.old.dump())
	}
	r.publish(t, "v3")
	r.mustShowLayers(t, "v2", 0)
}

// Catches an old plugin that a paused new one harms after the takeover timed out: the old plugin serves again and changes
// its mounts while the new one has still to copy them, or holds the copies.
func TestAPausedNewPluginDoesNotHarmTheOldOneThatWentOn(t *testing.T) {
	t.Parallel()
	for _, step := range []string{"copy", "copied"} {
		t.Run(step, func(t *testing.T) {
			t.Parallel()
			hold := filepath.Join(t.TempDir(), "hold")
			mustf(t, os.WriteFile(hold, nil, 0o600), "hold file")
			r := newPodRig(t, "MOTTE_E2E_GROUP_DEADLINE=1s")
			r.layered(t, "v2", 0)
			r.publish(t, "v2")
			r.layered(t, "v3", 0)
			r.publish(t, "v3")
			r.new = r.pod(t, r.old.bin, "new", quickChecks, "MOTTE_E2E_HOLD_STEP="+step, "MOTTE_E2E_HOLD_FILE="+hold)
			if _, ok := r.new.waitMatch(t, heldAt, 90*time.Second); !ok {
				t.Fatalf("the new plugin never reached the step: %s", r.new.dump())
			}
			if _, ok := r.old.waitMatch(t, "serving again", 90*time.Second); !ok {
				t.Fatalf("the old plugin did not roll back: %s", r.old.dump())
			}
			r.unpublishAfterRollback(t, "v2")
			r.layered(t, "v4", 1)
			r.publish(t, "v4")
			mustf(t, os.Remove(hold), "end the hold")
			r.new.mustEnd(t)
			if r.new.cmd.ProcessState.ExitCode() == 0 || strings.Contains(r.new.dump(), "the node cache is promoted") {
				t.Fatalf("the late plugin took the node over: %s", r.new.dump())
			}
			r.mustShowLayers(t, "v3", 0)
			r.mustShowLayers(t, "v4", 1)
			if !r.old.ready(t) {
				t.Fatalf("the old pod is not ready: %s", r.old.dump())
			}
			for _, id := range []string{"v1", "v3", "v4"} {
				r.unpublish(t, id)
			}
			r.old.mustHaveStatus(t, statusServing(0, 0))
		})
	}
}

// The pause of a node with many mounts: the new plugin copies the mount of each lower, each shared layer and each bind of
// a layer while the old plugin is frozen.
func TestATakeoverOfTenVolumesWithThirtySharedLayersPausesTheWorkloadForAMoment(t *testing.T) {
	t.Parallel()
	r := newPodRig(t)
	ctl := filepath.Join(r.dir, "pod-ctl", "ctl")
	mustf(t, os.MkdirAll(filepath.Dir(ctl), 0o700), "pod dir")
	_, err := r.node(t).NodePublishVolume(rpcCtx(t), &csi.NodePublishVolumeRequest{VolumeId: "vc", TargetPath: ctl, VolumeContext: podAttrs(volume.CtlAttributes("w1"))})
	mustf(t, err, "publish the control volume")
	const volumes, each = 10, 3
	for i := range volumes {
		id := "v" + strconv.Itoa(i+2)
		r.layered(t, id, i*each, i*each+1, i*each+2)
		r.publish(t, id)
	}
	if n := len(r.pluginMounts(t, r.old)); n != 1+volumes+2*volumes*each {
		t.Fatalf("the old plugin has %d mounts in the state directory", n)
	}
	pod := startWorkload(t, r.ns, r.target("v2"), ctl)
	pod.call("open")
	pod.call("progress")
	pod.call("mark")
	r.new = r.pod(t, r.old.bin, "new", quickChecks)
	r.new.mustBecomeReady(t)
	pod.call("progress")
	m := pod.call("mark")
	reportGap(t, "a takeover of 11 volumes and 30 shared layers", m)
	if m.WriteErr != "" || m.ReadErr != "" {
		t.Fatalf("an operation of the workload failed: write %q, read %q", m.WriteErr, m.ReadErr)
	}
	for i := range volumes {
		r.mustShowLayers(t, "v"+strconv.Itoa(i+2), i*each, i*each+1, i*each+2)
	}
	pod.call("stop")
}

// Catches an unpublish that waits for an old plugin that never ends: that process keeps the FUSE file systems in its own
// namespace, so their connections do not end with the mounts of the new plugin.
func TestAnUnpublishEndsWhileTheOldPluginHangsAfterGO(t *testing.T) {
	t.Parallel()
	hold := filepath.Join(t.TempDir(), "hold")
	mustf(t, os.WriteFile(hold, nil, 0o600), "hold file")
	r := newPodRig(t, "MOTTE_E2E_HOLD_STEP=taken", "MOTTE_E2E_HOLD_FILE="+hold)
	r.new = r.pod(t, r.old.bin, "new", quickChecks)
	if _, ok := r.old.waitMatch(t, heldAt, 90*time.Second); !ok {
		t.Fatalf("the old plugin never reached the step: %s", r.old.dump())
	}
	r.new.mustLog(t, "waiting for the old plugin to exit before publishing the handoff socket")
	r.unpublish(t, "v1")
	if _, ok := r.new.waitMatch(t, "another mount namespace keeps the file system of a mount that is gone here, so its FUSE server was ended", 30*time.Second); !ok {
		t.Fatalf("the unpublish did not end the server itself: %s", r.new.dump())
	}
	r.publish(t, "v2")
	if r.new.ready(t) {
		t.Fatalf("the new pod is ready before the old plugin ended: %s", r.new.dump())
	}
	mustf(t, os.Remove(hold), "end the hold")
	r.new.mustBecomeReady(t)
}
