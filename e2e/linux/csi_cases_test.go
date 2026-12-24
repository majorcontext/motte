//go:build linux

package linux_test

import (
	"fmt"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"
)

const heldAt = "the old plugin is held at a step of the takeover"

func (r *csiRig) hold(t *testing.T, step string) (env []string, release func()) {
	t.Helper()
	file := filepath.Join(r.dir, "hold")
	mustf(t, os.WriteFile(file, nil, 0o600), "hold file")
	release = func() { _ = os.Remove(file) }
	t.Cleanup(release)
	return []string{"MOTTE_E2E_HOLD_STEP=" + step, "MOTTE_E2E_HOLD_FILE=" + file}, release
}

func (d *daemon) mustExitWith(t *testing.T, code int) {
	t.Helper()
	if got := d.cmd.ProcessState.ExitCode(); got != code {
		t.Fatalf("%s ended with %v, want exit status %d: %s", d.name, d.cmd.ProcessState, code, d.dump())
	}
}

func (d *daemon) mustNotHaveLogged(t *testing.T, sub string) {
	t.Helper()
	if strings.Contains(d.dump(), sub) {
		t.Fatalf("%s logged %q: %s", d.name, sub, d.dump())
	}
}

func (d *daemon) mustHaveLogged(t *testing.T, sub string) {
	t.Helper()
	if !strings.Contains(d.dump(), sub) {
		t.Fatalf("%s did not log %q: %s", d.name, sub, d.dump())
	}
}

const noServer = "no takeover server"

func mustLstat(t *testing.T, name string) os.FileInfo {
	t.Helper()
	fi, err := os.Lstat(name)
	mustf(t, err, "lstat "+name)
	return fi
}

func (r *csiRig) cacheTree(t *testing.T) map[string]string {
	t.Helper()
	root := filepath.Join(r.state, "cache")
	tree := map[string]string{}
	mustf(t, filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		fi, err := d.Info()
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(root, path)
		tree[rel] = fi.Mode().String()
		if fi.Mode().IsRegular() {
			tree[rel] += fmt.Sprintf(" %d", fi.Size())
		}
		return nil
	}), "walk the node cache")
	return tree
}

func (r *csiRig) refusedStarter(t *testing.T, bin string, serving *daemon) {
	t.Helper()
	third := r.start(t, "the third starter", bin, "-fuse-intree", "-takeover")
	third.mustEnd(t)
	if third.cmd.ProcessState.ExitCode() == 0 || !strings.Contains(third.dump(), noServer) {
		t.Fatalf("a third starter in the window must end with a non-zero status and %q: %s", noServer, third.dump())
	}
	select {
	case <-serving.exited:
		t.Fatalf("%s ended when a third starter was refused: %s", serving.name, serving.dump())
	default:
	}
	r.answers(t)
}

func (d *daemon) mustNotBeKilled(t *testing.T) {
	t.Helper()
	if ws, ok := d.cmd.ProcessState.Sys().(syscall.WaitStatus); !ok || ws.Signaled() {
		t.Fatalf("%s was killed: %v", d.name, d.cmd.ProcessState)
	}
}

func (r *csiRig) coldAfter(t *testing.T, bin string) {
	t.Helper()
	cold := r.start(t, "the cold plugin", bin, "-fuse-intree", "-takeover")
	cold.mustLog(t, "-takeover is set and no plugin serves this node; starting cold")
	cold.mustLog(t, "serving")
	r.answers(t)
}

// Gate item 3, SIGTERM in the middle of a conversation: the old plugin is held after READY, gets SIGTERM and proves with
// a log line that it saw the cancellation, and only then the hold ends. The conversation then ends in the park step with
// ABORT, the old plugin exits with 0 (a plugin that ignores SIGTERM never logs the line and fails here), the follower
// never serves, and the node recovers cold.
func TestACSIPluginThatGetsSIGTERMInTheMiddleOfTheConversationEndsAndTheNodeKeepsOnePlugin(t *testing.T) {
	t.Parallel()
	r, bin := newCSIRig(t), newHookVFSD(t)
	env, release := r.hold(t, "ready")
	defer release()
	old := r.startEnv(t, "the old plugin", bin, env, "-fuse-intree", "-takeover")
	old.mustLog(t, answers)
	next := r.start(t, "the follower", bin, "-fuse-intree", "-takeover")
	if _, ok := old.waitMatch(t, heldAt, 90*time.Second); !ok {
		t.Fatalf("the old plugin never reached the step: %s", old.dump())
	}
	mustf(t, old.cmd.Process.Signal(syscall.SIGTERM), "SIGTERM")
	if _, ok := old.waitMatch(t, "the old plugin saw the cancellation while held", 30*time.Second); !ok {
		t.Fatalf("the old plugin did not see SIGTERM: %s", old.dump())
	}
	release()
	old.mustEnd(t)
	old.mustNotBeKilled(t)
	old.mustExitWith(t, 0)
	old.mustHaveLogged(t, "group takeover failed at park")
	next.mustEnd(t)
	next.mustNotBeKilled(t)
	if next.cmd.ProcessState.ExitCode() == 0 {
		t.Fatalf("the follower ended with status 0 after the old plugin aborted: %s", next.dump())
	}
	next.mustHaveLogged(t, "no GO (")
	next.mustHaveLogged(t, "ABORT")
	next.mustNotHaveLogged(t, `"msg":"serving"`)
	r.coldAfter(t, bin)
}

// Gate item 3, a real third starter in the window: it ends with the refusal, and the follower, which did not end, still
// answers on csi.sock and publishes its handoff name after the old plugin ended.
func TestACSIPluginHeldAfterTheHandoffRefusesAThirdStarterAndTheFollowerKeepsServing(t *testing.T) {
	t.Parallel()
	r, bin := newCSIRig(t), newHookVFSD(t)
	env, release := r.hold(t, "taken")
	defer release()
	old := r.startEnv(t, "the old plugin", bin, env, "-fuse-intree", "-takeover")
	old.mustLog(t, answers)
	next := r.start(t, "the follower", bin, "-fuse-intree", "-takeover")
	if _, ok := old.waitMatch(t, heldAt, 90*time.Second); !ok {
		t.Fatalf("the old plugin never reached the step: %s", old.dump())
	}
	next.mustLog(t, "waiting for the old plugin to exit before publishing the handoff socket")
	r.answers(t)
	r.refusedStarter(t, bin, next)
	r.answers(t)
	release()
	old.mustEnd(t)
	old.mustNotBeKilled(t)
	next.mustLog(t, answers)
	r.answers(t)
}

// Gate item 3, SIGKILL to the follower between GO and the exit of the old plugin: the old plugin has stopped serving and
// released the node when the conversation ended, so a start in the window is the cold recovery and serves; after the old
// plugin ended it is the only plugin and keeps serving.
func TestACSIPluginWhoseFollowerIsKilledBetweenGOAndTheExitOfTheOldOneStartsColdAfterwards(t *testing.T) {
	t.Parallel()
	r, bin := newCSIRig(t), newHookVFSD(t)
	env, release := r.hold(t, "taken")
	defer release()
	old := r.startEnv(t, "the old plugin", bin, env, "-fuse-intree", "-takeover")
	old.mustLog(t, answers)
	next := r.start(t, "the follower", bin, "-fuse-intree", "-takeover")
	if _, ok := old.waitMatch(t, heldAt, 90*time.Second); !ok {
		t.Fatalf("the old plugin never reached the step: %s", old.dump())
	}
	next.mustLog(t, "waiting for the old plugin to exit before publishing the handoff socket")
	mustf(t, next.cmd.Process.Kill(), "SIGKILL")
	next.mustEnd(t)
	cold := r.start(t, "the cold plugin", bin, "-fuse-intree", "-takeover")
	cold.mustLog(t, "-takeover is set and no plugin serves this node; starting cold")
	cold.mustLog(t, "serving")
	r.answers(t)
	sock, cache := mustLstat(t, r.sock), r.cacheTree(t)
	release()
	old.mustEnd(t)
	old.mustNotBeKilled(t)
	if now := mustLstat(t, r.sock); !os.SameFile(sock, now) {
		t.Fatalf("the old plugin replaced or removed the socket that the cold plugin serves")
	}
	if now := r.cacheTree(t); !reflect.DeepEqual(cache, now) {
		t.Fatalf("the old plugin changed the node cache of the cold plugin: before %v, after %v", cache, now)
	}
	select {
	case <-cold.exited:
		t.Fatalf("the cold plugin ended when the old plugin ended: %s", cold.dump())
	default:
	}
	r.answers(t)
}

func TestACSIPluginRefusesToPublishOverAHandoffNameOfAnotherUser(t *testing.T) {
	t.Parallel()
	r, bin := newCSIRig(t), newVFSD(t)
	name := filepath.Join(r.state, "csi-handoff.sock")
	l, err := net.ListenUnix("unixpacket", &net.UnixAddr{Name: name, Net: "unixpacket"})
	mustf(t, err, "foreign socket")
	l.SetUnlinkOnClose(false)
	_ = l.Close()
	mustf(t, os.Chown(name, 65534, 65534), "chown")
	before, err := os.Lstat(name)
	mustf(t, err, "stat")
	p := r.start(t, "the plugin", bin, "-fuse-intree", "-takeover")
	p.mustEnd(t)
	if p.cmd.ProcessState.ExitCode() == 0 || !strings.Contains(p.dump(), "refuse to replace the handoff socket") {
		t.Fatalf("the plugin beside a handoff name of another user: %s", p.dump())
	}
	if now, err := os.Lstat(name); err != nil || !os.SameFile(before, now) {
		t.Fatalf("the plugin changed the name of the other user: %v", err)
	}
}

const regSock = "vfs.motte.dev-reg.sock"

func registrationRig(t *testing.T, r *csiRig) (string, *regWatch) {
	t.Helper()
	registrarBinary(t)
	dir := filepath.Join(r.dir, "reg")
	mustf(t, os.Mkdir(dir, 0o700), "registration dir")
	return dir, watchRegistration(t, dir)
}

func (r *csiRig) mustRegister(t *testing.T, dir string) {
	t.Helper()
	got := kubeletRegisters(t, filepath.Join(dir, regSock))
	if want := (pluginInfo{"CSIPlugin", "vfs.motte.dev", r.sock}); got != want {
		t.Fatalf("the registrar says %+v, want %+v", got, want)
	}
}

func (w *regWatch) marker(t *testing.T, dir string, after int) []string {
	t.Helper()
	mustf(t, os.WriteFile(filepath.Join(dir, "marker"), nil, 0o600), "marker")
	w.await(t, "+marker", after)
	return w.events()
}

func TestACSIPluginTakenOverBesideOneRegistrarNeverRemovesTheRegistration(t *testing.T) {
	t.Parallel()
	r, bin := newCSIRig(t), newVFSD(t)
	dir, w := registrationRig(t, r)
	first := r.start(t, "the first plugin", bin, "-fuse-intree", "-takeover")
	first.mustLog(t, answers)
	reg := r.standalone(t, bin, "the registrar", dir)
	n := w.await(t, "+"+regSock, 0)
	r.mustRegister(t, dir)
	next := r.start(t, "the second plugin", bin, "-fuse-intree", "-takeover")
	first.mustEnd(t)
	next.mustLog(t, "the node cache is promoted")
	r.answers(t)
	if got := w.marker(t, dir, n); len(got) != 2 || got[0] != "+"+regSock {
		t.Fatalf("registration events across a takeover with one registrar: %v", got)
	}
	select {
	case <-reg.exited:
		t.Fatalf("the registrar ended: %s", reg.dump())
	default:
	}
	if _, err := os.Lstat(filepath.Join(dir, regSock)); err != nil {
		t.Fatalf("the registration is gone: %v", err)
	}
	r.mustRegister(t, dir)
}

func TestACSIPluginTakenOverBesideARegistrarForEachPluginLosesTheRegistrationWhenTheOldRegistrarEnds(t *testing.T) {
	t.Parallel()
	r, bin := newCSIRig(t), newVFSD(t)
	dir, w := registrationRig(t, r)
	first := r.start(t, "the first plugin", bin, "-fuse-intree", "-takeover")
	first.mustLog(t, answers)
	old := r.registrar(t, "the first registrar", dir)
	n := w.await(t, "+"+regSock, 0)
	r.mustRegister(t, dir)
	next := r.start(t, "the second plugin", bin, "-fuse-intree", "-takeover")
	first.mustEnd(t)
	next.mustLog(t, "the node cache is promoted")
	second := r.registrar(t, "the second registrar", dir)
	n = w.await(t, "+"+regSock, n)
	r.mustRegister(t, dir)
	mustf(t, old.cmd.Process.Signal(syscall.SIGTERM), "SIGTERM")
	old.mustEnd(t)
	got := w.marker(t, dir, n)
	if len(got) < 2 || got[len(got)-2] != "-"+regSock {
		t.Fatalf("registration events with a registrar for each plugin: %v", got)
	}
	if _, err := os.Lstat(filepath.Join(dir, regSock)); err == nil {
		t.Fatal("the registration of the second registrar survived the end of the first")
	}
	select {
	case <-second.exited:
		t.Fatalf("the second registrar ended: %s", second.dump())
	default:
	}
	r.answers(t)
}

func TestACSIPluginRestartedInThePodThatWasTakenOverIdlesAndAnotherPodStillTakesOver(t *testing.T) {
	t.Parallel()
	r, bin := newCSIRig(t), newVFSD(t)
	uid := []string{"MOTTE_POD_UID=pod-old"}
	old := r.startEnv(t, "the old plugin", bin, uid, "-fuse-intree", "-takeover")
	old.mustLog(t, answers)
	next := r.start(t, "the plugin of the new pod", bin, "-fuse-intree", "-takeover")
	old.mustEnd(t)
	next.mustLog(t, "the node cache is promoted")
	r.answers(t)
	again := r.startEnv(t, "the restarted container", bin, uid, "-fuse-intree", "-takeover")
	again.mustLog(t, "the plugin of this pod was taken over, so this restart holds nothing and waits for SIGTERM")
	r.answers(t)
	select {
	case <-again.exited:
		t.Fatalf("the restarted container ended: %s", again.dump())
	default:
	}
	mustf(t, again.cmd.Process.Signal(syscall.SIGTERM), "SIGTERM")
	again.mustEnd(t)
	if again.cmd.ProcessState.ExitCode() != 0 {
		t.Fatalf("the idle restart ended with %v", again.cmd.ProcessState)
	}
	third := r.start(t, "the plugin of a third pod", bin, "-fuse-intree", "-takeover")
	next.mustEnd(t)
	third.mustLog(t, "the node cache is promoted")
	r.answers(t)
}
