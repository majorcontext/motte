//go:build linux

package linux_test

import (
	"net"
	"os"
	"path/filepath"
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
	return []string{"MOTTE_E2E_HOLD_STEP=" + step, "MOTTE_E2E_HOLD_FILE=" + file}, func() { _ = os.Remove(file) }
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

func TestACSIPluginThatGetsSIGTERMInTheMiddleOfTheConversationEndsAndTheNodeKeepsOnePlugin(t *testing.T) {
	t.Parallel()
	r, bin := newCSIRig(t), newHookVFSD(t)
	env, release := r.hold(t, "ready")
	old := r.startEnv(t, "the old plugin", bin, env, "-fuse-intree", "-takeover")
	old.mustLog(t, answers)
	next := r.start(t, "the follower", bin, "-fuse-intree", "-takeover")
	if _, ok := old.waitMatch(t, heldAt, 90*time.Second); !ok {
		t.Fatalf("the old plugin never reached the step: %s", old.dump())
	}
	mustf(t, old.cmd.Process.Signal(syscall.SIGTERM), "SIGTERM")
	release()
	old.mustEnd(t)
	old.mustNotBeKilled(t)
	if _, ok := next.waitLine(t, "serving", 90*time.Second); ok {
		r.answers(t)
		return
	}
	next.mustEnd(t)
	r.coldAfter(t, bin)
}

func TestACSIPluginHeldAfterTheHandoffRefusesAThirdStarterAndTheFollowerKeepsServing(t *testing.T) {
	t.Parallel()
	r, bin := newCSIRig(t), newHookVFSD(t)
	env, release := r.hold(t, "taken")
	old := r.startEnv(t, "the old plugin", bin, env, "-fuse-intree", "-takeover")
	old.mustLog(t, answers)
	next := r.start(t, "the follower", bin, "-fuse-intree", "-takeover")
	if _, ok := old.waitMatch(t, heldAt, 90*time.Second); !ok {
		t.Fatalf("the old plugin never reached the step: %s", old.dump())
	}
	next.mustLog(t, "waiting for the old plugin to exit before publishing the handoff socket")
	r.answers(t)
	third := r.start(t, "the third starter", bin, "-fuse-intree", "-takeover")
	third.mustEnd(t)
	if third.cmd.ProcessState.ExitCode() == 0 {
		t.Fatalf("a third starter in the window ended with 0: %s", third.dump())
	}
	r.answers(t)
	release()
	old.mustEnd(t)
	old.mustNotBeKilled(t)
	next.mustLog(t, answers)
	r.answers(t)
}

func TestACSIPluginWhoseFollowerIsKilledBetweenGOAndTheExitOfTheOldOneStartsColdAfterwards(t *testing.T) {
	t.Parallel()
	r, bin := newCSIRig(t), newHookVFSD(t)
	env, release := r.hold(t, "taken")
	old := r.startEnv(t, "the old plugin", bin, env, "-fuse-intree", "-takeover")
	old.mustLog(t, answers)
	next := r.start(t, "the follower", bin, "-fuse-intree", "-takeover")
	if _, ok := old.waitMatch(t, heldAt, 90*time.Second); !ok {
		t.Fatalf("the old plugin never reached the step: %s", old.dump())
	}
	next.mustLog(t, "waiting for the old plugin to exit before publishing the handoff socket")
	mustf(t, next.cmd.Process.Kill(), "SIGKILL")
	next.mustEnd(t)
	release()
	old.mustEnd(t)
	r.coldAfter(t, bin)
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
	reg := r.registrar(t, "the registrar", dir)
	n := w.await(t, "+"+regSock, 0)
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
}

func TestACSIPluginTakenOverBesideARegistrarForEachPluginLosesTheRegistrationWhenTheOldRegistrarEnds(t *testing.T) {
	t.Parallel()
	r, bin := newCSIRig(t), newVFSD(t)
	dir, w := registrationRig(t, r)
	first := r.start(t, "the first plugin", bin, "-fuse-intree", "-takeover")
	first.mustLog(t, answers)
	old := r.registrar(t, "the first registrar", dir)
	n := w.await(t, "+"+regSock, 0)
	next := r.start(t, "the second plugin", bin, "-fuse-intree", "-takeover")
	first.mustEnd(t)
	next.mustLog(t, "the node cache is promoted")
	second := r.registrar(t, "the second registrar", dir)
	n = w.await(t, "+"+regSock, n)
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
