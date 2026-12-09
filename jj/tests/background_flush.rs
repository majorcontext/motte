mod common;

use std::collections::BTreeMap;
use std::process::Stdio;
use std::time::{Duration, Instant};

use std::os::unix::fs::PermissionsExt as _;

use common::{FakeDaemon, Fixture, Workspace};

fn files() -> BTreeMap<&'static str, &'static str> {
    [("a", "1"), ("b", "2")].into()
}

fn started() -> (Fixture, Workspace) {
    let f = Fixture::with(FakeDaemon::full());
    let ws = f.workspace(&files(), &[]);
    std::fs::write(ws.mount.join("a"), "edited").unwrap();
    std::thread::sleep(Duration::from_millis(120));
    let mut st = f.daemon.state.lock().unwrap();
    st.entries = vec![serde_json::json!({"path": "a", "kind": "file"})];
    st.log.clear();
    drop(st);
    (f, ws)
}

fn until(f: &Fixture, what: &str, done: impl Fn(&common::State) -> bool) {
    let give_up = Instant::now() + Duration::from_secs(15);
    while !done(&f.daemon.state.lock().unwrap()) {
        assert!(Instant::now() < give_up, "never: {what}");
        std::thread::sleep(Duration::from_millis(2));
    }
}

fn describe(f: &Fixture, ws: &Workspace, extra: &[&str]) -> std::process::Child {
    let mut args = extra.to_vec();
    args.extend(["describe", "-m", "x"]);
    let mut cmd = f.command(&ws.mount, &args, &[]);
    cmd.stdout(Stdio::null()).stderr(Stdio::null());
    cmd.spawn().unwrap()
}

/// Catches a command that stores its objects before it starts to store its operations, which adds
/// the time of one to the time of the other, and a swap of the op heads that does not wait for the
/// objects that its operation names. The daemon holds the answers of the objects and of the op puts
/// until both have arrived, then lets the op puts go and keeps the objects.
#[test]
fn the_objects_go_up_with_the_operations_and_the_swap_waits_for_them() {
    let (f, ws) = started();
    let puts = {
        let mut st = f.daemon.state.lock().unwrap();
        st.hold_putbatch = true;
        st.pass_putbatches = 1;
        st.hold_putop = true;
        st.ops.get("putop").copied().unwrap_or(0)
    };
    let mut child = f.command(
        &ws.mount,
        &["describe", "-m", "x"],
        &[("MOTTE_JJ_DEFER_BOUND_MS", "600000")],
    );
    child.stdout(Stdio::null()).stderr(Stdio::null());
    let mut child = child.spawn().unwrap();
    until(
        &f,
        "a new op put and the objects of the command at the daemon",
        |st| st.putbatches_waiting >= 1 && st.ops.get("putop").copied().unwrap_or(0) > puts,
    );
    f.daemon.state.lock().unwrap().hold_putop = false;
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(
        f.daemon.state.lock().unwrap().swaps_during_putbatch,
        0,
        "a swap named objects that were not stored"
    );
    f.daemon.state.lock().unwrap().hold_putbatch = false;
    assert!(child.wait().unwrap().success());
}

/// Catches a command that ends while its objects are still on their way: a command that swaps no
/// op heads has no swap to wait in.
#[test]
fn a_command_that_swaps_no_heads_still_waits_for_its_objects() {
    let (f, ws) = started();
    f.daemon.state.lock().unwrap().hold_putbatch = true;
    let mut child = describe(&f, &ws, &["--no-integrate-operation"]);
    until(&f, "the objects at the daemon", |st| {
        st.putbatches_waiting >= 1
    });
    let soak = Instant::now() + Duration::from_millis(500);
    while Instant::now() < soak {
        assert!(
            child.try_wait().unwrap().is_none(),
            "the command ended while its objects were held"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    f.daemon.state.lock().unwrap().hold_putbatch = false;
    assert!(child.wait().unwrap().success());
}

fn marked_op(ws: &Workspace) -> String {
    let pending = ws.jj_root.join(".jj/repo/motte_pending");
    let give_up = Instant::now() + Duration::from_secs(15);
    loop {
        let found = std::fs::read_dir(&pending)
            .ok()
            .and_then(|mut d| d.find_map(|e| e.ok()))
            .map(|e| e.file_name().into_string().unwrap())
            .filter(|n| !n.ends_with(".tmp"));
        if let Some(op) = found.filter(|op| {
            ws.jj_root
                .join(".jj/repo/op_store/operations")
                .join(op)
                .exists()
        }) {
            return op;
        }
        assert!(Instant::now() < give_up, "no marker");
        std::thread::sleep(Duration::from_millis(2));
    }
}

fn operations(ws: &Workspace) -> usize {
    std::fs::read_dir(ws.jj_root.join(".jj/repo/op_store/operations"))
        .unwrap()
        .count()
}

/// Catches a command that exits with success, and leaves its operation in the op log, after the
/// daemon refused its objects: an `op integrate` of that operation would publish a head whose
/// objects the store lacks.
#[test]
fn a_refused_flush_fails_the_command_and_leaves_no_operation() {
    let (f, ws) = started();
    f.daemon
        .state
        .lock()
        .unwrap()
        .failing
        .insert("putbatch".into(), "internal".into());
    let before = operations(&ws);
    let (ok, text) = f.jj_try(
        &ws.mount,
        &["--no-integrate-operation", "describe", "-m", "x"],
        &[],
    );
    assert!(!ok, "{text}");
    assert!(text.contains("cannot store the objects"), "{text}");
    assert_eq!(operations(&ws), before, "the operation stayed");
}

/// Catches a command that writes two operations and reads the remote op heads again for the second,
/// although its own swap answered them.
#[test]
fn a_command_that_writes_two_operations_reads_the_remote_heads_once_and_swaps_once() {
    let (f, ws) = started();
    f.jj_env(
        &ws.mount,
        &["describe", "-m", "x"],
        &[("MOTTE_JJ_DEFER_BOUND_MS", "600000")],
    );
    let log = f.daemon.state.lock().unwrap().log.clone();
    let reads = log.iter().filter(|o| *o == "opheads").count();
    assert_eq!(reads, 2, "one read, then one swap for the two operations");
}

/// Catches a command that dies while its objects are on their way and leaves an operation that a
/// later `op integrate` publishes: the swap would name commits that the store never received.
#[test]
fn an_operation_of_a_killed_command_is_not_published() {
    let (f, ws) = started();
    f.daemon.state.lock().unwrap().hold_putbatch = true;
    let mut child = describe(&f, &ws, &["--no-integrate-operation"]);
    until(&f, "the objects at the daemon", |st| {
        st.putbatches_waiting >= 1
    });
    let op = marked_op(&ws);
    child.kill().unwrap();
    child.wait().unwrap();
    f.daemon.state.lock().unwrap().hold_putbatch = false;
    let (ok, text) = f.jj_try(&ws.mount, &["op", "integrate", &op], &[]);
    assert!(!ok, "{text}");
    assert!(
        text.contains("ended before its objects were stored"),
        "{text}"
    );
    f.jj(&ws.mount, &["describe", "-m", "y"]);
}

/// Catches an `op integrate` in a second process that swaps the remote op heads while the process
/// that wrote the operation still sends its objects: the second process has no flush to wait for.
#[test]
fn an_operation_whose_writer_still_sends_its_objects_is_not_published() {
    let (f, ws) = started();
    f.daemon.state.lock().unwrap().hold_putbatch = true;
    let mut child = describe(&f, &ws, &["--no-integrate-operation"]);
    let op = marked_op(&ws);
    let (ok, text) = f.jj_try(&ws.mount, &["op", "integrate", &op], &[]);
    assert!(!ok, "{text}");
    assert!(text.contains("has not stored its objects yet"), "{text}");
    f.daemon.state.lock().unwrap().hold_putbatch = false;
    assert!(child.wait().unwrap().success());
}

/// Catches a command that publishes its snapshot operation before it has written its own
/// operation: the second block of uploads waits behind the first swap, and the command swaps twice.
#[test]
fn both_operations_of_a_command_go_up_before_their_one_swap() {
    let (f, ws) = started();
    let (ok, text) = f.jj_try(
        &ws.mount,
        &["describe", "-m", "x"],
        &[("MOTTE_JJ_DEFER_BOUND_MS", "600000")],
    );
    assert!(ok, "{text}");
    let log = f.daemon.state.lock().unwrap().log.clone();
    let last_put = log.iter().rposition(|o| o == "putop").unwrap();
    let first_swap = log.iter().rposition(|o| o == "opheads").unwrap();
    let all = log.iter().filter(|o| *o == "opheads").count();
    assert!(
        last_put < first_swap && all == 2,
        "one read and one swap after every operation was stored: {log:?}"
    );
}

fn editor(f: &Fixture, gate: &std::path::Path, exit: i32) -> std::path::PathBuf {
    let script = f.dir.path().join("editor.sh");
    std::fs::write(
        &script,
        format!(
            "#!/bin/sh\nwhile [ ! -e '{}' ]; do sleep 0.01; done\necho edited > \"$1\"\nexit {exit}\n",
            gate.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    script
}

fn swaps(f: &Fixture) -> usize {
    f.daemon
        .state
        .lock()
        .unwrap()
        .log
        .iter()
        .filter(|o| *o == "opheads")
        .count()
}

/// Catches a command that keeps its snapshot operation unpublished while it waits for something
/// other than its own next operation, such as an editor: after the bound the snapshot is
/// published by its own swap, and the command operation swaps on top of it.
#[test]
fn a_snapshot_is_published_when_the_next_operation_is_late() {
    let (f, ws) = started();
    let gate = f.dir.path().join("go");
    let script = editor(&f, &gate, 0);
    let mut cmd = f.command(
        &ws.mount,
        &["describe"],
        &[("JJ_EDITOR", script.to_str().unwrap())],
    );
    cmd.stdout(Stdio::null()).stderr(Stdio::null());
    let mut child = cmd.spawn().unwrap();
    until(
        &f,
        "the swap of the snapshot while the editor waits",
        |st| st.log.iter().filter(|o| *o == "opheads").count() >= 2,
    );
    assert_eq!(swaps(&f), 2, "the read and one swap");
    std::fs::write(&gate, "").unwrap();
    assert!(child.wait().unwrap().success());
    assert_eq!(swaps(&f), 3, "the command operation swapped on top");
}

/// Catches a command that fails after its snapshot and leaves the snapshot unpublished.
#[test]
fn a_command_that_fails_after_its_snapshot_still_publishes_it() {
    let (f, ws) = started();
    let gate = f.dir.path().join("go");
    std::fs::write(&gate, "").unwrap();
    let script = editor(&f, &gate, 1);
    let (ok, text) = f.jj_try(
        &ws.mount,
        &["describe"],
        &[("JJ_EDITOR", script.to_str().unwrap())],
    );
    assert!(!ok, "{text}");
    assert_eq!(swaps(&f), 2, "the read and the swap of the snapshot");
}

fn held_at_editor(
    f: &Fixture,
    ws: &Workspace,
    gate: &std::path::Path,
    before: u64,
) -> std::process::Child {
    let script = editor(f, gate, 0);
    let mut cmd = f.command(
        &ws.mount,
        &["describe"],
        &[("JJ_EDITOR", script.to_str().unwrap())],
    );
    cmd.stdout(Stdio::null()).stderr(Stdio::null());
    let child = cmd.spawn().unwrap();
    until(f, "the swap of the snapshot while the editor waits", |st| {
        st.swaps > before
    });
    child
}

/// Catches a retry after a swap whose answer was lost that writes the command operation twice or
/// fails the command, which would leave a remote head that a second swap names twice.
#[test]
fn a_lost_answer_of_the_second_swap_leaves_one_head_and_a_command_that_succeeds() {
    let (f, ws) = started();
    let gate = f.dir.path().join("go");
    let before = f.daemon.state.lock().unwrap().swaps;
    let mut child = held_at_editor(&f, &ws, &gate, before);
    f.daemon.state.lock().unwrap().lose_answer_of = Some("opheads".into());
    std::fs::write(&gate, "").unwrap();
    assert!(child.wait().unwrap().success());
    let st = f.daemon.state.lock().unwrap();
    assert_eq!(st.opheads.as_ref().unwrap().1.len(), 1, "{:?}", st.opheads);
    assert!(st.swapped_unstored.is_empty(), "{:?}", st.swapped_unstored);
    assert_eq!(
        st.swaps - before,
        2,
        "the snapshot and the command, once each"
    );
}

/// Catches a command whose second swap fails, or names the generation that it read before the
/// first swap, when the remote generation moved between the two operations.
#[test]
fn a_generation_that_moves_between_the_two_operations_costs_a_read_not_the_command() {
    let (f, ws) = started();
    let gate = f.dir.path().join("go");
    let before = f.daemon.state.lock().unwrap().swaps;
    let mut child = held_at_editor(&f, &ws, &gate, before);
    {
        let mut st = f.daemon.state.lock().unwrap();
        let (generation, heads) = st.opheads.clone().unwrap();
        st.opheads = Some((generation + 1, heads));
    }
    std::fs::write(&gate, "").unwrap();
    assert!(child.wait().unwrap().success());
    let st = f.daemon.state.lock().unwrap();
    assert_eq!(st.opheads.as_ref().unwrap().1.len(), 1, "{:?}", st.opheads);
}

/// Catches a recovery that a snapshot operation, which a killed command left unpublished with its
/// marker and with the working copy state that names it, blocks: the next commands must keep the
/// edit and must publish no operation whose objects the store lacks.
#[test]
fn a_command_killed_before_its_snapshot_is_published_leaves_a_repo_that_works() {
    let (f, ws) = started();
    let gate = f.dir.path().join("never");
    let script = editor(&f, &gate, 0);
    let (puts, swaps_before) = {
        let mut st = f.daemon.state.lock().unwrap();
        st.hold_putop = true;
        (st.ops.get("putop").copied().unwrap_or(0), st.swaps)
    };
    let mut cmd = f.command(
        &ws.mount,
        &["describe"],
        &[("JJ_EDITOR", script.to_str().unwrap())],
    );
    cmd.stdout(Stdio::null()).stderr(Stdio::null());
    let mut child = cmd.spawn().unwrap();
    until(&f, "the op put of the snapshot at the daemon", |st| {
        st.ops.get("putop").copied().unwrap_or(0) > puts
    });
    assert_eq!(f.daemon.state.lock().unwrap().swaps, swaps_before);
    child.kill().unwrap();
    child.wait().unwrap();
    f.daemon.state.lock().unwrap().hold_putop = false;
    let (ok, text) = f.jj_try(&ws.mount, &["status"], &[]);
    assert!(ok, "{text}");
    assert!(text.contains("M a"), "the edit is gone: {text}");
    let (ok, text) = f.jj_try(&ws.mount, &["describe", "-m", "y"], &[]);
    assert!(ok, "{text}");
    assert_eq!(
        std::fs::read_to_string(ws.mount.join("a")).unwrap(),
        "edited"
    );
    let st = f.daemon.state.lock().unwrap();
    assert!(st.swapped_unstored.is_empty(), "{:?}", st.swapped_unstored);
}

/// Catches a `jj motte snapshot` that skips its workspace report because the local head is still
/// the one before its deferred snapshot operation.
#[test]
fn a_snapshot_command_reports_the_workspace_although_its_swap_was_deferred() {
    let (f, ws) = started();
    let out = f.jj_env(
        &ws.mount,
        &["motte", "snapshot"],
        &[("MOTTE_JJ_DEFER_BOUND_MS", "600000")],
    );
    let report: serde_json::Value = serde_json::from_str(out.lines().last().unwrap()).unwrap();
    assert_eq!(report["reported"], true, "{out}");
}

/// Catches a command that exits with success after the timer failed to publish its snapshot
/// operation while the command waited for an editor.
#[test]
fn a_publication_that_the_timer_failed_fails_the_command() {
    let (f, ws) = started();
    let gate = f.dir.path().join("go");
    let (before, requests) = {
        let mut st = f.daemon.state.lock().unwrap();
        st.fail_swap = Some("internal".into());
        (st.swaps, st.ops.get("opheads").copied().unwrap_or(0))
    };
    let script = editor(&f, &gate, 0);
    let mut cmd = f.command(
        &ws.mount,
        &["describe"],
        &[("JJ_EDITOR", script.to_str().unwrap())],
    );
    cmd.stdout(Stdio::null()).stderr(Stdio::null());
    let mut child = cmd.spawn().unwrap();
    until(&f, "the failed swap of the timer", |st| {
        st.ops.get("opheads").copied().unwrap_or(0) >= requests + 2
    });
    std::fs::write(&gate, "").unwrap();
    assert!(!child.wait().unwrap().success());
    assert_eq!(f.daemon.state.lock().unwrap().swaps, before);
}

fn held_chain(f: &Fixture, ws: &Workspace) -> std::process::Child {
    let puts = {
        let mut st = f.daemon.state.lock().unwrap();
        st.hold_putop = true;
        st.ops.get("putop").copied().unwrap_or(0)
    };
    let mut cmd = f.command(
        &ws.mount,
        &["describe", "-m", "x"],
        &[("MOTTE_JJ_DEFER_BOUND_MS", "600000")],
    );
    cmd.stdout(Stdio::null()).stderr(Stdio::null());
    let child = cmd.spawn().unwrap();
    until(f, "the operations at the daemon before the swap", |st| {
        st.ops.get("putop").copied().unwrap_or(0) > puts
    });
    child
}

/// Catches a single swap that names the generation of the read at the start of the command and
/// fails the command when the claim moved while the operations were going up.
#[test]
fn the_one_swap_of_a_command_survives_a_claim_that_moved_before_it() {
    let (f, ws) = started();
    let before = f.daemon.state.lock().unwrap().swaps;
    let mut child = held_chain(&f, &ws);
    {
        let mut st = f.daemon.state.lock().unwrap();
        let (generation, heads) = st.opheads.clone().unwrap();
        st.opheads = Some((generation + 1, heads));
        st.hold_putop = false;
    }
    assert!(child.wait().unwrap().success());
    let st = f.daemon.state.lock().unwrap();
    assert_eq!(st.opheads.as_ref().unwrap().1.len(), 1, "{:?}", st.opheads);
    assert_eq!(st.swaps - before, 1);
}

/// Catches a retry after the one swap whose answer was lost that swaps again or fails the command.
#[test]
fn a_lost_answer_of_the_one_swap_leaves_one_head_and_a_command_that_succeeds() {
    let (f, ws) = started();
    let before = f.daemon.state.lock().unwrap().swaps;
    let mut child = held_chain(&f, &ws);
    {
        let mut st = f.daemon.state.lock().unwrap();
        st.lose_answer_of = Some("opheads".into());
        st.hold_putop = false;
    }
    assert!(child.wait().unwrap().success());
    let st = f.daemon.state.lock().unwrap();
    assert_eq!(st.opheads.as_ref().unwrap().1.len(), 1, "{:?}", st.opheads);
    assert!(st.swapped_unstored.is_empty(), "{:?}", st.swapped_unstored);
    assert_eq!(st.swaps - before, 1);
}
