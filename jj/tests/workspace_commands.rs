//! `jj motte` init, flush, sync, restore and attach, driven through the built binary against the
//! fake daemon that `tests/fixtures.rs` checks against the contract. Each test names the failure
//! it catches.

mod common;

use std::collections::BTreeMap;
use std::path::PathBuf;

use common::{FakeDaemon, Fixture, Workspace, write_tree};
use motte_jj::head_index;
use motte_jj::stores::{MIRROR_FILE, read_mirror};
use serde_json::Value;

fn files() -> BTreeMap<&'static str, &'static str> {
    [("a", "1"), ("b", "2")].into()
}

fn flush(f: &Fixture, ws: &Workspace) -> Value {
    parse_flush(&f.jj_env(&ws.mount, &["motte", "flush"], &[]))
}

fn parse_flush(out: &str) -> Value {
    serde_json::from_str(out.lines().rfind(|l| l.starts_with('{')).unwrap())
        .unwrap_or_else(|e| panic!("{e}: {out}"))
}

fn sock(f: &Fixture) -> String {
    f.daemon.path().to_str().unwrap().to_owned()
}

/// A second mount of the files, as a new box would have.
fn mount_of(f: &Fixture, name: &str) -> PathBuf {
    let mount = f.dir.path().join(name);
    std::fs::create_dir(&mount).unwrap();
    write_tree(&mount, &files());
    mount
}

#[test]
fn a_flush_uploads_the_op_log_swaps_the_heads_and_reports_the_workspace() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = f.workspace(&files(), &[]);
    let out = flush(&f, &ws);
    let op = out["op"].as_str().unwrap();
    let st = f.daemon.state.lock().unwrap();
    let (generation, heads) = st.opheads.clone().unwrap();
    assert_eq!(heads, [op], "the remote heads are the local head");
    assert_eq!(
        out["generation"], generation,
        "the report carries the swap generation"
    );
    assert!(
        st.op_objects
            .contains_key(&("operations".into(), op.into())),
        "the op was uploaded"
    );
    assert_eq!(st.reports.len(), 1, "one report");
    assert_eq!(st.reports[0].0, op);
    assert_eq!(out["reported"], true);
}

#[derive(Clone, Copy)]
enum Head {
    Published,
    OnlyAdvanced,
    None,
}

fn lose_jj_dir(f: &Fixture, head: Head) -> Workspace {
    let ws = f.workspace(&files(), &[]);
    flush(f, &ws);
    if let Head::OnlyAdvanced = head {
        f.jj(&ws.mount, &["describe", "-m", "advanced by a command"]);
        let remote = f.daemon.state.lock().unwrap().opheads.clone().unwrap().1;
        let has_record = |st: &common::State| {
            st.op_objects
                .contains_key(&("views".to_owned(), head_index::record_name(&remote[0])))
        };
        assert!(!has_record(&f.daemon.state.lock().unwrap()), "no record");
    }
    std::fs::write(ws.mount.join("a"), "edited").unwrap();
    f.daemon.state.lock().unwrap().entries = vec![serde_json::json!({"path": "a", "kind": "file"})];
    std::fs::remove_dir_all(&ws.jj_root).unwrap();
    if let Head::None = head {
        f.daemon.state.lock().unwrap().opheads = Some((0, vec![]));
    }
    ws
}

/// A new mount of the commit that `out` names shows the edit, and the store has one op head.
fn assert_stored_with_edit(f: &Fixture, ws: &Workspace, out: &Value, name: &str) {
    let raw = f.daemon.state.lock().unwrap().objects[out["commit"].as_str().unwrap()]
        .1
        .clone();
    let tree = String::from_utf8(raw[5..45].to_vec()).unwrap();
    {
        let mut st = f.daemon.state.lock().unwrap();
        assert_eq!(st.opheads.clone().unwrap().1, [out["op"].as_str().unwrap()]);
        st.base_tree = tree;
        st.entries = vec![];
    }
    let (mount, root) = (mount_of(f, name), f.dir.path().join(format!("root-{name}")));
    std::fs::write(mount.join("a"), "edited").unwrap();
    let args = restore_args(f, ws, out, &mount, &root);
    f.jj_env(
        &mount,
        &args.iter().map(String::as_str).collect::<Vec<_>>(),
        &[],
    );
    assert_eq!(f.jj(&mount, &["file", "show", "a"]), "edited");
    assert_eq!(f.jj(&mount, &["file", "show", "b"]), "2");
    let st = f.jj(&mount, &["st"]);
    assert!(!st.contains("M b"), "{st}");
}

/// Catches a flush that needs the `.jj` of the mount: it fails with "There is no jj repo", the
/// caller cannot stop the workspace, and the edits of the mount die with the pod.
#[test]
fn a_flush_rebuilds_a_lost_jj_dir_and_stores_every_edit_of_the_mount() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = lose_jj_dir(&f, Head::Published);
    let first = f.daemon.state.lock().unwrap().opheads.clone().unwrap().1;
    let (ok, text) = f.jj_try(&ws.mount, &["st"], &[]);
    assert!(!ok, "the lost repo must make jj fail: {text}");
    std::fs::create_dir(ws.mount.join("sub")).unwrap();
    let out = parse_flush(&f.jj_env(&ws.mount.join("sub"), &["motte", "flush"], &[]));
    assert_ne!(
        [out["op"].as_str().unwrap()],
        first.as_slice(),
        "no snapshot"
    );
    assert_stored_with_edit(&f, &ws, &out, "mount2");
}

#[test]
fn a_flush_rebuilds_from_a_head_that_a_command_advanced_and_from_no_head() {
    for head in [Head::OnlyAdvanced, Head::None] {
        let f = Fixture::with(FakeDaemon::full());
        let ws = lose_jj_dir(&f, head);
        let out = flush(&f, &ws);
        assert_stored_with_edit(&f, &ws, &out, "mount2");
    }
}

/// Kills the flush and then its copy, which it starts, as soon as the daemon has answered `n` more
/// requests, as a crash of the pod does.
fn crash_after(f: &Fixture, ws: &Workspace, args: &[&str], n: usize) -> bool {
    let start = f.daemon.state.lock().unwrap().log.len();
    let mut cmd = f.command(&ws.mount, args, &[]);
    std::os::unix::process::CommandExt::process_group(&mut cmd, 0);
    cmd.stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null());
    let mut child = cmd.spawn().unwrap();
    let killed = loop {
        if child.try_wait().unwrap().is_some() {
            break false;
        }
        if f.daemon.state.lock().unwrap().log.len() >= start + n {
            break unsafe { libc::kill(-(child.id() as i32), libc::SIGKILL) } == 0;
        }
    };
    let status = child.wait().unwrap();
    killed && std::os::unix::process::ExitStatusExt::signal(&status) == Some(libc::SIGKILL)
}

/// Catches a recovery that leaves a state that the next flush cannot use: a crash at any request
/// of the rebuild, the snapshot or the publish must leave the edits for the next flush.
fn crash_sweep(head: Head) {
    let stride = if std::env::var_os("MOTTE_CRASH_SWEEP_FULL").is_some() {
        1
    } else {
        3
    };
    let mut n = 1;
    loop {
        let f = Fixture::with(FakeDaemon::full());
        let ws = lose_jj_dir(&f, head);
        if !crash_after(&f, &ws, &["motte", "flush"], n) {
            break;
        }
        let log = f.daemon.state.lock().unwrap().log.clone();
        let unstored = f.daemon.state.lock().unwrap().swapped_unstored.clone();
        assert!(
            unstored.is_empty(),
            "n={n} swapped to {unstored:?}: {log:?}"
        );
        let out = parse_flush(&f.jj_env(&ws.mount, &["motte", "flush"], &[]));
        assert_stored_with_edit(&f, &ws, &out, "mount2");
        n += stride;
    }
    assert!(n > 10, "the flush ended before {n} requests");
}

#[test]
fn a_flush_after_a_crash_at_any_request_of_a_rebuild_from_a_published_head_stores_every_edit() {
    crash_sweep(Head::Published);
}

#[test]
fn a_flush_after_a_crash_at_any_request_of_a_rebuild_from_an_advanced_head_stores_every_edit() {
    crash_sweep(Head::OnlyAdvanced);
}

#[test]
fn a_flush_after_a_crash_at_any_request_of_a_rebuild_from_no_head_stores_every_edit() {
    crash_sweep(Head::None);
}

struct Cleanup(u32, std::sync::Arc<std::sync::Mutex<common::State>>);

impl Drop for Cleanup {
    fn drop(&mut self) {
        unsafe { libc::kill(-(self.0 as i32), libc::SIGKILL) };
        self.1.lock().unwrap().stall = None;
    }
}

/// Catches a rebuild whose copy runs without the lock once its parent died: a second flush then
/// rebuilds under it and scrubs its staged link.
#[test]
fn a_rebuild_stays_locked_by_its_copy_after_the_flush_died() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = lose_jj_dir(&f, Head::Published);
    f.daemon.state.lock().unwrap().stall = Some("workspace".into());
    let mut cmd = f.command(&ws.mount, &["motte", "flush"], &[]);
    std::os::unix::process::CommandExt::process_group(&mut cmd, 0);
    let mut flush = cmd.spawn().unwrap();
    let _cleanup = Cleanup(flush.id(), f.daemon.state.clone());
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    while !f.daemon.state.lock().unwrap().stalled {
        assert!(
            std::time::Instant::now() < deadline,
            "the copy never published"
        );
        assert!(flush.try_wait().unwrap().is_none(), "the flush ended first");
    }
    flush.kill().unwrap();
    flush.wait().unwrap();
    let staged = ws.mount.join(".jj.link-1-1");
    std::os::unix::fs::symlink(ws.jj_root.join(".jj"), &staged).unwrap();
    let (ok, text) = f.jj_try(&ws.mount, &["motte", "flush"], &[]);
    assert!(!ok && text.contains("another rebuild"), "{text}");
    assert!(staged.exists(), "scrubbed under a running rebuild");
}

/// Catches a timer that publishes the half-built repo of a rebuild that is running.
#[test]
fn a_snapshot_does_nothing_while_a_rebuild_is_marked() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = f.workspace(&files(), &[]);
    std::fs::write(ws.jj_root.join(".jj.rebuilding"), b"").unwrap();
    let before = f.daemon.ops("opheads");
    let out = f.jj(&ws.mount, &["motte", "snapshot"]);
    assert!(out.contains("\"skipped\":\"rebuilding\""), "{out}");
    assert_eq!(f.daemon.ops("opheads"), before);
}

/// Catches a remote op head that names an operation the store lacks: no rebuild can start from it,
/// and the operations of the window are lost with the node.
#[test]
fn a_command_stores_its_operation_and_view_before_the_remote_op_head_names_them() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = f.workspace(&files(), &[]);
    let first = flush(&f, &ws)["op"].as_str().unwrap().to_owned();
    f.jj(&ws.mount, &["describe", "-m", "y"]);
    let st = f.daemon.state.lock().unwrap();
    assert_ne!(st.opheads.clone().unwrap().1, [first]);
    assert!(st.swapped_unstored.is_empty(), "{:?}", st.swapped_unstored);
}

/// Catches an op head swap that goes ahead when the operation could not be stored.
#[test]
fn a_command_whose_operation_cannot_be_stored_leaves_the_remote_op_head_and_marks_it() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = f.workspace(&files(), &[]);
    let first = flush(&f, &ws)["op"].as_str().unwrap().to_owned();
    f.daemon
        .state
        .lock()
        .unwrap()
        .failing
        .insert("putop".into(), "store_unavailable".into());
    let (ok, text) = f.jj_try(&ws.mount, &["describe", "-m", "y"], &[]);
    assert!(ok, "a store failure must not fail the command: {text}");
    let heads = f.daemon.state.lock().unwrap().opheads.clone().unwrap().1;
    assert_eq!(
        heads,
        [first],
        "the remote head moved to an operation that is not stored"
    );
    assert_eq!(read_mirror(&ws.mount).map(|m| m.len()), Some(1));
}

/// Catches a rebuild that drops operations that never reached the remote op heads without a word:
/// the mark lived in the lost `.jj`, so the flush passed and the work was gone.
#[test]
fn a_rebuild_refuses_unsynced_operations_unless_it_may_lose_them() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = f.workspace(&files(), &[]);
    flush(&f, &ws);
    f.daemon
        .state
        .lock()
        .unwrap()
        .failing
        .insert("opheads".into(), "store_unavailable".into());
    f.jj(&ws.mount, &["describe", "-m", "never synced"]);
    f.daemon.state.lock().unwrap().failing.clear();
    std::fs::write(ws.mount.join("a"), "edited").unwrap();
    f.daemon.state.lock().unwrap().entries = vec![serde_json::json!({"path": "a", "kind": "file"})];
    std::fs::remove_dir_all(&ws.jj_root).unwrap();
    let (ok, text) = f.jj_try(&ws.mount, &["motte", "flush"], &[]);
    assert!(!ok && text.contains("unsynced_ops_lost"), "{text}");
    let (ok, text) = f.jj_try(&ws.mount, &["motte", "flush", "--accept-lost-ops"], &[]);
    assert!(ok && text.contains("motte: lost-ops"), "{text}");
    assert_eq!(read_mirror(&ws.mount), Some(vec![]));
    assert_stored_with_edit(&f, &ws, &parse_flush(&text), "mount2");
}

/// Catches a rebuild that reads a mount with no marker as proof that there are no
/// unsynced operations: a shim of an older release never writes one.
#[test]
fn a_rebuild_of_a_mount_with_no_marker_of_the_current_format_needs_the_flag() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = lose_jj_dir(&f, Head::Published);
    std::fs::remove_file(ws.mount.join(MIRROR_FILE)).unwrap();
    let (ok, text) = f.jj_try(&ws.mount, &["motte", "flush"], &[]);
    assert!(!ok && text.contains("unsynced_ops_unknown"), "{text}");
    let (ok, text) = f.jj_try(&ws.mount, &["motte", "flush", "--accept-lost-ops"], &[]);
    assert!(ok, "{text}");
}

/// Catches an unsynced head that no file names: a command that dies after it wrote its local op
/// head and before the remote op heads name it must leave the head in the marker, because the
/// marker is what a rebuild reads when the repo dir is lost.
#[test]
fn a_command_that_dies_at_any_request_leaves_every_unreported_local_head_in_the_marker() {
    for n in 1..8 {
        let f = Fixture::with(FakeDaemon::full());
        let ws = f.workspace(&files(), &[]);
        flush(&f, &ws);
        crash_after(&f, &ws, &["describe", "-m", "y"], n);
        let local = f.jj(&ws.mount, &["op", "log", "-n1", "--no-graph", "-T", "id"]);
        let remote = f.daemon.state.lock().unwrap().opheads.clone().unwrap().1;
        let marked = read_mirror(&ws.mount).unwrap_or_default();
        assert!(
            remote == [local.trim()] || marked.contains(&local.trim().to_owned()),
            "n={n}"
        );
    }
}

/// Catches a command that runs on the repo of a rebuild that did not finish: its operation would
/// be dropped by the resumed rebuild without a word.
#[test]
fn a_command_other_than_the_flush_is_refused_while_a_rebuild_is_unfinished() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = f.workspace(&files(), &[]);
    std::fs::write(ws.jj_root.join(".jj.rebuilding"), b"").unwrap();
    let sub = ws.mount.join("sub");
    std::fs::create_dir(&sub).unwrap();
    for (cwd, args) in [
        (&ws.mount, vec!["describe", "-m", "y"]),
        (
            &ws.mount,
            vec!["--ignore-working-copy", "describe", "-m", "y"],
        ),
        (&sub, vec!["describe", "-m", "y"]),
    ] {
        let (ok, text) = f.jj_try(cwd, &args, &[]);
        assert!(
            !ok && text.contains("rebuild of the .jj did not finish"),
            "{args:?}: {text}"
        );
    }
}

/// Catches a migration of the marker that a crash cut short: the plain heads must still count
/// after the next command, and a rebuild must refuse to drop them.
#[test]
fn a_command_after_a_cut_migration_keeps_the_plain_heads_for_a_later_rebuild() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = f.workspace(&files(), &[]);
    flush(&f, &ws);
    std::fs::remove_file(ws.mount.join(MIRROR_FILE)).unwrap();
    std::fs::write(ws.jj_root.join(".jj/repo/motte_unsynced"), "ab12\n").unwrap();
    f.daemon
        .state
        .lock()
        .unwrap()
        .failing
        .insert("opheads".into(), "store_unavailable".into());
    f.jj(&ws.mount, &["describe", "-m", "after the crash"]);
    f.daemon.state.lock().unwrap().failing.clear();
    std::fs::remove_dir_all(&ws.jj_root).unwrap();
    let (ok, text) = f.jj_try(&ws.mount, &["motte", "flush"], &[]);
    assert!(
        !ok && text.contains("unsynced_ops_lost") && text.contains("ab12"),
        "{text}"
    );
}

/// Catches a local op head that advances when the marker cannot record it: with the marker valid
/// and empty, a lost `.jj` then rebuilds without the flag and drops the operation unreported.
/// Catches a local op head that advances when the marker cannot record it, or cannot be locked:
/// with the marker valid and empty, a lost `.jj` then rebuilds without the flag and drops the
/// operation unreported.
#[test]
fn a_command_whose_marker_cannot_be_written_or_locked_fails_and_leaves_the_local_op_head() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = f.workspace(&files(), &[]);
    flush(&f, &ws);
    let log = ["op", "log", "-n1", "--no-graph", "-T", "id"];
    let before = f.jj(&ws.mount, &log);
    for blocked in [
        ws.mount.join(".jj-unsynced.new"),
        ws.jj_root.join(".jj/repo/motte_unsynced.lock"),
    ] {
        let had = std::fs::remove_file(&blocked).is_ok();
        std::fs::create_dir(&blocked).unwrap();
        let (ok, text) = f.jj_try(&ws.mount, &["describe", "-m", "y"], &[]);
        std::fs::remove_dir(&blocked).unwrap();
        assert!(
            !ok && text.contains("cannot record the head in the unsynced mark"),
            "{blocked:?}: {text}"
        );
        assert_eq!(
            f.jj(&ws.mount, &log),
            before,
            "the head advanced: {blocked:?} {had}"
        );
    }
}

/// Catches a marker that cannot be read and is replaced as if it were empty: the heads that it
/// held would then be unreported.
/// Catches a marker that cannot be read, or a pointer to it that cannot be read, and is replaced
/// or bypassed as if it were absent: the heads that the marker held would then be unreported.
#[test]
fn a_command_whose_marker_or_pointer_cannot_be_read_fails_and_leaves_the_marker() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = f.workspace(&files(), &[]);
    flush(&f, &ws);
    let marker = ws.mount.join(MIRROR_FILE);
    let before = std::fs::read(&marker).unwrap();
    for unreadable in [marker.clone(), ws.jj_root.join(".jj/repo/store/mount")] {
        let mode = |m| std::os::unix::fs::PermissionsExt::from_mode(m);
        std::fs::set_permissions(&unreadable, mode(0o000)).unwrap();
        let (ok, text) = f.jj_try(&ws.mount, &["describe", "-m", "y"], &[]);
        std::fs::set_permissions(&unreadable, mode(0o644)).unwrap();
        assert!(
            !ok && text.contains("cannot record the head in the unsynced mark"),
            "{unreadable:?}: {text}"
        );
        assert_eq!(std::fs::read(&marker).unwrap(), before);
    }
}

#[test]
fn a_sync_drains_an_op_that_a_failed_update_left_behind() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = f.workspace(&files(), &[]);
    let first = flush(&f, &ws)["op"].as_str().unwrap().to_owned();
    f.daemon
        .state
        .lock()
        .unwrap()
        .failing
        .insert("opheads".into(), "store_unavailable".into());
    let (ok, text) = f.jj_try(&ws.mount, &["describe", "-m", "y"], &[]);
    assert!(ok, "a store failure must not fail the command: {text}");
    assert_eq!(read_mirror(&ws.mount).map(|m| m.len()), Some(1));
    f.daemon.state.lock().unwrap().failing.clear();
    let head = f.jj(
        &ws.mount,
        &["op", "log", "-n1", "--no-graph", "-T", "id.short(12)"],
    );
    let at = format!("--at-operation={head}");
    let out = f.jj(&ws.mount, &[&at, "motte", "sync", "--if-unsynced"]);
    assert!(out.contains("\"drained\":true"), "{out}");
    assert_eq!(read_mirror(&ws.mount), Some(vec![]));
    let heads = f.daemon.state.lock().unwrap().opheads.clone().unwrap().1;
    assert_ne!(heads, [first], "the remote heads still lag");
    let before = f.daemon.ops("opheads");
    let out = f.jj(&ws.mount, &[&at, "motte", "sync", "--if-unsynced"]);
    assert!(out.contains("\"drained\":false"), "{out}");
    assert_eq!(
        f.daemon.ops("opheads"),
        before,
        "a clean workspace made a daemon call"
    );
}

/// Also catches a restore that sends the first operation and working-copy commit of the repo that
/// it creates: the op log of the store replaces them at once, and sending them costs a pack write
/// and a swap of the remote op heads at every wake.
#[test]
fn a_restore_rebuilds_the_workspace_from_the_op_log_in_the_store() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = f.workspace(&files(), &[]);
    let out = flush(&f, &ws);
    let (mount, root) = (mount_of(&f, "mount2"), f.dir.path().join("root2"));
    let args = restore_args(&f, &ws, &out, &mount, &root);
    let writes = || ["put", "putbatch", "opheads"].map(|op| f.daemon.ops(op));
    let before = writes();
    let text = f.jj_env(
        &mount,
        &args.iter().map(String::as_str).collect::<Vec<_>>(),
        &[],
    );
    assert!(
        text.contains("Restored motte workspace at operation"),
        "{text}"
    );
    assert_eq!(writes(), before, "the restore sent its init to the daemon");
    let st = f.jj_env(&mount, &["st"], &[]);
    assert!(st.contains("The working copy has no changes."), "{st}");
}

/// Catches a restore that reads the op log and the commits of the index one after another: each
/// object names the next, so without the restore list of the flush a restore costs one daemon
/// round trip for each operation, view and commit.
#[test]
fn a_restore_reads_the_op_log_and_the_commits_at_once() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = f.workspace(&files(), &[]);
    for _ in 0..12 {
        f.jj(&ws.mount, &["new"]);
    }
    let out = flush(&f, &ws);
    let (mount, root) = (mount_of(&f, "mount2"), f.dir.path().join("root2"));
    let args = restore_args(&f, &ws, &out, &mount, &root);
    let mut st = f.daemon.state.lock().unwrap();
    st.op_objects
        .retain(|_, d| !d.starts_with(b"motte head index"));
    st.read_delay_ms = 20;
    drop(st);
    let text = f.jj_env(
        &mount,
        &args.iter().map(String::as_str).collect::<Vec<_>>(),
        &[],
    );
    assert!(
        text.contains("Restored motte workspace at operation"),
        "{text}"
    );
    let peaks = f.daemon.state.lock().unwrap().reads_peak.clone();
    for op in ["get", "getop"] {
        let peak = peaks.get(op).copied().unwrap_or(0);
        assert!(
            peak >= 4,
            "at most {peak} {op} reads were in flight at once"
        );
    }
    f.daemon.state.lock().unwrap().read_delay_ms = 0;
    let log = f.jj_env(
        &mount,
        &["log", "--no-graph", "-T", "commit_id ++ \"\\n\""],
        &[],
    );
    assert_eq!(log.lines().count(), 15, "{log}");
}

/// Catches a restore that reads the record of the head only after the shallow roots: both need only
/// the head, so the wait for one hides the other.
#[test]
fn a_restore_reads_the_shallow_roots_and_the_record_of_the_head_at_once() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = f.workspace(&files(), &[]);
    let (out, mount) = (flush(&f, &ws), mount_of(&f, "mount2"));
    let args = restore_args(&f, &ws, &out, &mount, &f.dir.path().join("root2"));
    let head = out["op"].as_str().unwrap();
    let only = vec![format!("\"{head}\""), head_index::record_name(head)];
    f.daemon.state.lock().unwrap().delay_only = only;
    f.daemon.state.lock().unwrap().read_delay_ms = 100;
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    f.jj_env(&mount, &args, &[]);
    assert_eq!(f.daemon.state.lock().unwrap().reads_peak["getop"], 2);
}

/// Catches a restore that reads the mount commit only in adopt, at its end: the commit is known from
/// the start, so its reads can overlap the reads of the op log.
#[test]
fn a_restore_reads_the_mount_commit_while_it_reads_the_op_log() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = f.workspace(&files(), &[]);
    let (out, mount) = (flush(&f, &ws), mount_of(&f, "mount2"));
    let args = restore_args(&f, &ws, &out, &mount, &f.dir.path().join("root2"));
    let only = [&out["commit"], &out["op"]].map(|v| v.as_str().unwrap().to_owned());
    f.daemon.state.lock().unwrap().delay_only = only.to_vec();
    f.daemon.state.lock().unwrap().read_delay_ms = 100;
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    f.jj_env(&mount, &args, &[]);
    assert_eq!(f.daemon.state.lock().unwrap().reads_peak_all, 2);
    let (mount, root) = (mount_of(&f, "mount3"), f.dir.path().join("root3"));
    let mut args = restore_args(&f, &ws, &out, &mount, &root);
    args.extend(["--prefetch-width".to_owned(), "2".to_owned()]);
    let mut st = f.daemon.state.lock().unwrap();
    (st.delay_only, st.reads_peak_all) = (vec![], 0);
    drop(st);
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    f.jj_env(&mount, &args, &[]);
    assert!(
        f.daemon.state.lock().unwrap().reads_peak_all <= 2,
        "more reads than the width"
    );
}

/// Catches a restore that reads on more connections than the caller allowed: a caller lowers the
/// width when many workspaces wake at once.
#[test]
fn a_restore_reads_on_no_more_connections_than_its_prefetch_width() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = f.workspace(&files(), &[]);
    for _ in 0..6 {
        f.jj(&ws.mount, &["new"]);
    }
    let out = flush(&f, &ws);
    let (mount, root) = (mount_of(&f, "mount2"), f.dir.path().join("root2"));
    let mut args = restore_args(&f, &ws, &out, &mount, &root);
    args.extend(["--prefetch-width".to_owned(), "1".to_owned()]);
    f.daemon.state.lock().unwrap().read_delay_ms = 20;
    f.jj_env(
        &mount,
        &args.iter().map(String::as_str).collect::<Vec<_>>(),
        &[],
    );
    let all = f.daemon.state.lock().unwrap().reads_peak_all;
    assert_eq!(all, 1, "{all} reads were in flight at once");
}

/// Catches a restore whose trace hides where its time went: a phase without a span.
#[test]
fn a_restore_traces_each_phase() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = f.workspace(&files(), &[]);
    let (mount, root) = (mount_of(&f, "mount2"), f.dir.path().join("root2"));
    let args = restore_args(&f, &ws, &flush(&f, &ws), &mount, &root);
    let (url, posts) = common::collector();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    f.jj_env(&mount, &args, &[("OTEL_EXPORTER_OTLP_ENDPOINT", &url)]);
    let body = String::from_utf8_lossy(&posts.recv().unwrap()).into_owned();
    for phase in "init record head view_heads index adopt".split(' ') {
        assert!(body.contains(&format!("jj.restore.{phase}")), "{phase}");
    }
}

/// Catches a restore whose reads grow with the op log, one or more for each operation: a box that
/// wakes after a long life must wake as fast as a new one.
#[test]
fn a_restore_does_not_read_each_operation_of_a_long_op_log() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = f.workspace(&files(), &[]);
    let reads = |name: &str| {
        let (mount, root) = (
            mount_of(&f, name),
            f.dir.path().join(format!("{name}-root")),
        );
        let args = restore_args(&f, &ws, &flush(&f, &ws), &mount, &root);
        let before = f.daemon.ops("get") + f.daemon.ops("getop");
        f.jj_env(
            &mount,
            &args.iter().map(String::as_str).collect::<Vec<_>>(),
            &[],
        );
        (f.daemon.ops("get") + f.daemon.ops("getop") - before, mount)
    };
    let (short, _) = reads("short");
    for _ in 0..24 {
        f.jj(&ws.mount, &["new"]);
    }
    let (long, mount) = reads("long");
    // jj keeps the index as a chain of about log2(commits) segments, read in one parallel round.
    assert!(
        long <= short + 3,
        "{short} reads became {long} after 24 more operations"
    );
    let ops = || {
        f.jj_env(
            &mount,
            &["op", "log", "--no-graph", "-T", "id ++ \"\\n\""],
            &[],
        )
    };
    let log = ops();
    assert!(
        log.lines().count() > 24,
        "the older operations are not readable: {log}"
    );
    let restored = |name: &str| {
        let (m, root) = (
            mount_of(&f, name),
            f.dir.path().join(format!("{name}-root")),
        );
        let args = restore_args(&f, &ws, &flush(&f, &ws), &m, &root);
        f.jj_env(
            &m,
            &args.iter().map(String::as_str).collect::<Vec<_>>(),
            &[],
        );
        m
    };
    let gc = f.jj_try(&restored("gc"), &["util", "gc"], &[]);
    assert!(gc.0, "gc failed after a restore of the head: {}", gc.1);
    let key = (
        "operations".to_owned(),
        log.lines().nth(20).unwrap().to_owned(),
    );
    let good = f
        .daemon
        .state
        .lock()
        .unwrap()
        .op_objects
        .insert(key.clone(), b"junk".to_vec());
    let fresh = restored("fresh");
    let probe = || {
        f.jj_try(&fresh, &["op", "log", "--no-graph", "-T", "id"], &[])
            .0
    };
    assert!(!probe(), "junk bytes were read as an operation");
    f.daemon
        .state
        .lock()
        .unwrap()
        .op_objects
        .insert(key, good.unwrap());
    assert!(probe(), "the read did not retry after junk bytes");
}

/// Catches a first walk of the op log after a wake that reads the older operations one after
/// another, each named by the one before: a box woke twice, so the older half of its op log is
/// behind two restores of the head.
#[test]
fn a_first_op_log_after_two_wakes_reads_the_older_operations_at_once() {
    let f = Fixture::with(FakeDaemon::full());
    let (mut ws, mut out) = (f.workspace(&files(), &[]), Value::Null);
    for wake in ["one", "two"] {
        for _ in 0..12 {
            f.jj(&ws.mount, &["new"]);
        }
        let (mount, root) = (
            mount_of(&f, wake),
            f.dir.path().join(format!("{wake}-root")),
        );
        out = flush(&f, &ws);
        let args = restore_args(&f, &ws, &out, &mount, &root);
        f.jj_env(
            &mount,
            &args.iter().map(String::as_str).collect::<Vec<_>>(),
            &[],
        );
        ws.mount = mount;
    }
    let mut st = f.daemon.state.lock().unwrap();
    let list = motte_jj::stores::restore_list_name(out["op"].as_str().unwrap());
    let listed = String::from_utf8_lossy(&st.op_objects[&("views".into(), list)]);
    let listed = listed.matches("op ").count();
    assert!(
        listed > 24,
        "the list of the head names only {listed} operations"
    );
    (st.read_delay_ms, st.reads_peak) = (20, Default::default());
    drop(st);
    let log = f.jj_env(
        &ws.mount,
        &["op", "log", "--no-graph", "-T", "id ++ \"\\n\""],
        &[("MOTTE_RESTORE_PREFETCH", "4")],
    );
    assert!(log.lines().count() > 24, "{log}");
    let peak = f.daemon.state.lock().unwrap().reads_peak["getop"];
    assert_eq!(peak, 4, "the reads in flight at once are not the width");
}

/// Catches a restore that trusts a record of another head, or a chain that the store does not
/// hold whole: either would load an index that lacks commits of the head, or make jj rebuild it from
/// the whole op log. Both must restore by the walk instead.
#[test]
fn a_restore_walks_the_op_log_when_the_index_record_does_not_fit_the_head() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = f.workspace(&files(), &[]);
    let old = flush(&f, &ws);
    for _ in 0..4 {
        f.jj(&ws.mount, &["new"]);
    }
    let out = flush(&f, &ws);
    let (head, earlier) = (out["op"].as_str().unwrap(), old["op"].as_str().unwrap());
    let key = |op: &str| ("views".to_owned(), head_index::record_name(op));
    let restore = |name: &str| {
        let (mount, root) = (
            mount_of(&f, name),
            f.dir.path().join(format!("{name}-root")),
        );
        let args = restore_args(&f, &ws, &out, &mount, &root);
        let text = f.jj_env(
            &mount,
            &args.iter().map(String::as_str).collect::<Vec<_>>(),
            &[],
        );
        assert!(text.contains("walks the op log"), "{text}");
        let log = f.jj_env(
            &mount,
            &["log", "--no-graph", "-T", "commit_id ++ \"\\n\""],
            &[],
        );
        assert_eq!(log.lines().count(), 7, "{log}");
    };
    let mut st = f.daemon.state.lock().unwrap();
    let theirs = st.op_objects[&key(earlier)].clone();
    let ours = st.op_objects.insert(key(head), theirs).unwrap();
    drop(st);
    restore("other-record");
    let segment = String::from_utf8_lossy(&ours).lines().last().unwrap()[8..].to_owned();
    let mut st = f.daemon.state.lock().unwrap();
    st.op_objects.insert(key(head), ours);
    st.op_objects
        .remove(&("views".to_owned(), head_index::segment_name(&segment)));
    drop(st);
    restore("missing-segment");
}

fn restore_args(
    f: &Fixture,
    ws: &Workspace,
    out: &Value,
    mount: &std::path::Path,
    root: &std::path::Path,
) -> Vec<String> {
    [
        "motte",
        "restore",
        "--sock",
        &sock(f),
        "--mount",
        mount.to_str().unwrap(),
        "--jj-root",
        root.to_str().unwrap(),
        "--commit",
        out["commit"].as_str().unwrap(),
        "--op",
        out["op"].as_str().unwrap(),
        "--base",
        &ws.commit,
    ]
    .map(str::to_owned)
    .to_vec()
}

#[test]
fn a_restore_refuses_op_bytes_that_do_not_hash_to_their_id() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = f.workspace(&files(), &[]);
    let out = flush(&f, &ws);
    let op = out["op"].as_str().unwrap().to_owned();
    {
        let mut st = f.daemon.state.lock().unwrap();
        let other = st
            .op_objects
            .iter()
            .find(|((kind, id), _)| kind == "operations" && *id != op)
            .map(|(_, data)| data.clone())
            .expect("the log holds another operation");
        st.op_objects
            .insert(("operations".into(), op.clone()), other);
    }
    let (mount, root) = (mount_of(&f, "mount2"), f.dir.path().join("root2"));
    let args = restore_args(&f, &ws, &out, &mount, &root);
    let (ok, text) = f.jj_try(
        &mount,
        &args.iter().map(String::as_str).collect::<Vec<_>>(),
        &[],
    );
    assert!(!ok && text.contains("are not operation"), "{text}");
}

#[test]
fn an_attach_links_the_jj_dir_into_a_new_mount_of_the_flushed_commit() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = f.workspace(&files(), &[]);
    let out = flush(&f, &ws);
    let mount = mount_of(&f, "mount3");
    let args = [
        "motte",
        "attach",
        "--sock",
        &sock(&f),
        "--mount",
        mount.to_str().unwrap(),
        "--jj-root",
        ws.jj_root.to_str().unwrap(),
        "--commit",
        out["commit"].as_str().unwrap(),
        "--op",
        out["op"].as_str().unwrap(),
    ];
    let text = f.jj_env(&mount, &args, &[]);
    assert!(
        text.contains("Attached motte workspace at operation"),
        "{text}"
    );
    assert!(
        std::fs::symlink_metadata(mount.join(".jj"))
            .unwrap()
            .is_symlink()
    );
    let st = f.jj_env(&mount, &["st"], &[]);
    assert!(st.contains("The working copy has no changes."), "{st}");
}

#[test]
fn an_attach_of_a_commit_that_no_flush_named_is_refused() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = f.workspace(&files(), &[]);
    let out = flush(&f, &ws);
    let mount = mount_of(&f, "mount3");
    let args = [
        "motte",
        "attach",
        "--sock",
        &sock(&f),
        "--mount",
        mount.to_str().unwrap(),
        "--jj-root",
        ws.jj_root.to_str().unwrap(),
        "--commit",
        &ws.commit,
        "--op",
        out["op"].as_str().unwrap(),
    ];
    let (ok, text) = f.jj_try(&mount, &args, &[]);
    assert!(!ok && text.contains("no flush named"), "{text}");
}

#[test]
fn an_init_on_an_object_that_is_no_commit_fails_with_a_message_and_no_panic() {
    let f = Fixture::with(FakeDaemon::full());
    let blob = common::put(&f.daemon, "blob", b"x");
    let (mount, root) = (mount_of(&f, "mount2"), f.dir.path().join("root2"));
    let args = [
        "motte",
        "init",
        "--sock",
        &sock(&f),
        "--commit",
        &blob,
        "--jj-root",
        root.to_str().unwrap(),
    ];
    let (ok, text) = f.jj_try(&mount, &args, &[]);
    assert!(
        !ok && !text.contains("panicked") && text.contains("tree line"),
        "{text}"
    );
}

#[test]
fn a_snapshot_stores_a_file_over_16_mib_in_chunks_and_names_a_file_over_256_mib() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = f.workspace(&files(), &[]);
    let big = vec![b'x'; (16 << 20) + 1];
    std::fs::write(ws.mount.join("big"), &big).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(120));
    f.daemon.state.lock().unwrap().entries =
        vec![serde_json::json!({"path": "big", "kind": "file"})];
    let args = ["--config", "snapshot.max-new-file-size=400000000", "st"];
    let (ok, text) = f.jj_try(&ws.mount, &args, &[]);
    let id = motte_jj::ctl::hash_object(gix::objs::Kind::Blob, &big).to_string();
    assert!(
        ok && f.daemon.state.lock().unwrap().objects.contains_key(&id),
        "{text}"
    );
    std::fs::File::create(ws.mount.join("huge"))
        .unwrap()
        .set_len((256 << 20) + 1)
        .unwrap();
    f.daemon.state.lock().unwrap().entries =
        vec![serde_json::json!({"path": "huge", "kind": "file"})];
    let (ok, text) = f.jj_try(&ws.mount, &args, &[]);
    assert!(
        !ok && text.contains("huge is 268435457 bytes") && text.contains("256 MiB"),
        "{text}"
    );
}

#[test]
fn a_snapshot_reads_the_remote_op_heads_once_and_swaps_them_once() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = f.workspace(&files(), &[]);
    flush(&f, &ws);
    std::thread::sleep(std::time::Duration::from_millis(120));
    std::fs::write(ws.mount.join("a"), "one\n").unwrap();
    f.daemon.state.lock().unwrap().entries = vec![serde_json::json!({"path": "a", "kind": "file"})];
    let before = f.daemon.ops("opheads");
    let out = f.jj_env(&ws.mount, &["motte", "snapshot"], &[]);
    let report: Value = serde_json::from_str(out.lines().last().unwrap()).unwrap();
    assert_eq!(report["snapshot"], true, "{out}");
    assert_eq!(f.daemon.ops("opheads") - before, 2, "one read, one swap");
}

#[test]
fn a_snapshot_whose_blobs_are_not_stored_saves_no_stamp_for_them() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = f.workspace(&files(), &[]);
    flush(&f, &ws);
    std::thread::sleep(std::time::Duration::from_millis(120));
    std::fs::write(ws.mount.join("a"), "one\n").unwrap();
    {
        let mut st = f.daemon.state.lock().unwrap();
        st.entries = vec![serde_json::json!({"path": "a", "kind": "file"})];
        st.failing.insert("putbatch".into(), "internal".into());
    }
    let (ok, text) = f.jj_try(&ws.mount, &["motte", "snapshot"], &[]);
    let cache = f
        .dir
        .path()
        .join("jjroot/.jj/working_copy/motte_wc_cache.json");
    assert!(!ok && !cache.exists(), "{text}");
}

#[test]
fn a_snapshot_stores_its_blobs_trees_and_commit_in_one_call() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = f.workspace(&files(), &[]);
    flush(&f, &ws);
    std::thread::sleep(std::time::Duration::from_millis(120));
    std::fs::write(ws.mount.join("a"), "one\n").unwrap();
    f.daemon.state.lock().unwrap().entries = vec![serde_json::json!({"path": "a", "kind": "file"})];
    let calls = || f.daemon.ops("put") + f.daemon.ops("putbatch");
    let before = calls();
    let out = f.jj_env(&ws.mount, &["motte", "snapshot"], &[]);
    assert!(out.contains("\"snapshot\":true"), "{out}");
    assert_eq!(calls() - before, 1, "one putbatch for the whole snapshot");
}
