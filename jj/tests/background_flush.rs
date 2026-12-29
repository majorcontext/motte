mod common;

use std::collections::BTreeMap;
use std::process::Stdio;
use std::time::{Duration, Instant};

use common::{FakeDaemon, Fixture, Workspace};

thread_local! {
    static CHILD_STDERR: std::cell::RefCell<Option<std::path::PathBuf>> =
        const { std::cell::RefCell::new(None) };
}

/// What the background command printed, for the message of a wait that gave up.
fn child_said() -> String {
    CHILD_STDERR
        .with(|p| p.borrow().clone())
        .and_then(|p| std::fs::read_to_string(p).ok())
        .unwrap_or_default()
}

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
        assert!(
            Instant::now() < give_up,
            "never: {what}; the command said: {}",
            child_said()
        );
        std::thread::sleep(Duration::from_millis(2));
    }
}

fn describe(f: &Fixture, ws: &Workspace, extra: &[&str]) -> std::process::Child {
    let mut args = extra.to_vec();
    args.extend(["describe", "-m", "x"]);
    let mut cmd = f.command(&ws.mount, &args, &[("MOTTE_JJ_STALL_REPORT_S", "3")]);
    let err = ws.mount.with_extension("describe.err");
    cmd.stdout(Stdio::null())
        .stderr(std::fs::File::create(&err).unwrap());
    CHILD_STDERR.with(|p| *p.borrow_mut() = Some(err));
    cmd.spawn().unwrap()
}

/// Catches a command that stores its objects before it starts to store its operations, which adds
/// the time of one to the time of the other, and a swap of the op heads that does not wait for the
/// objects that its operation names. The daemon holds the answers of the objects and of the op puts
/// until both have arrived, then lets the op puts go and keeps the objects.
#[test]
fn the_objects_go_up_with_the_operations_and_the_swap_waits_for_them() {
    let (f, ws) = started();
    {
        let mut st = f.daemon.state.lock().unwrap();
        st.hold_putbatch = true;
        st.hold_putop = true;
    }
    let mut child = describe(&f, &ws, &[]);
    until(&f, "an op put and the objects at the daemon", |st| {
        st.putbatches_waiting >= 1 && st.ops.get("putop").copied().unwrap_or(0) >= 1
    });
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
        assert!(
            Instant::now() < give_up,
            "no marker; the command said: {}",
            child_said()
        );
        std::thread::sleep(Duration::from_millis(2));
    }
}

fn operations(ws: &Workspace) -> usize {
    std::fs::read_dir(ws.jj_root.join(".jj/repo/op_store/operations"))
        .unwrap()
        .count()
}

/// Catches a command that leaves its operation in the op log after the daemon refused its objects:
/// an `op integrate` of that operation would publish a head whose objects the store lacks. With the
/// small commit on, no flush runs in the background, so the end of the command is the first to
/// send the objects, or the last after an update of the op heads that failed.
#[test]
fn a_refused_flush_fails_the_command_and_leaves_no_operation() {
    let small = [("MOTTE_SMALL_COMMIT", "1")];
    let alone: &[&str] = &["--no-integrate-operation"];
    for (flag, env) in [(alone, &[][..]), (alone, &small), (&[], &small)] {
        let (f, ws) = started();
        {
            let mut st = f.daemon.state.lock().unwrap();
            st.failing.insert("putbatch".into(), "internal".into());
            st.fail_small = Some("vcs_small_full".into());
        }
        let before = operations(&ws);
        let args = [flag, &["describe", "-m", "x"]].concat();
        let (ok, text) = f.jj_try(&ws.mount, &args, env);
        assert!(!ok, "{args:?} {env:?}: {text}");
        assert!(text.contains("cannot store the objects"), "{text}");
        assert_eq!(operations(&ws), before, "{args:?} {env:?}: {text}");
    }
}

/// Catches a local op head that names an operation which the end of the command removed. With a
/// daemon that has no op heads the local head moves alone, so the objects must be stored before it.
#[test]
fn a_refused_flush_leaves_no_local_head_without_its_operation() {
    let (f, ws) = started();
    {
        let mut st = f.daemon.state.lock().unwrap();
        st.failing.insert("opheads".into(), "unknown_op".into());
        st.failing.insert("putbatch".into(), "internal".into());
    }
    let small = [("MOTTE_SMALL_COMMIT", "1")];
    let (ok, text) = f.jj_try(&ws.mount, &["describe", "-m", "x"], &small);
    assert!(!ok, "{text}");
    let repo = ws.jj_root.join(".jj/repo");
    for head in std::fs::read_dir(repo.join("op_heads/heads")).unwrap() {
        let op = head.unwrap().file_name();
        assert!(
            repo.join("op_store/operations").join(&op).exists(),
            "{text}"
        );
    }
    f.daemon.state.lock().unwrap().failing.remove("putbatch");
    let (ok, text) = f.jj_try(&ws.mount, &["describe", "-m", "y"], &small);
    assert!(ok, "{text}");
}

/// Catches a command that writes two operations and reads the remote op heads again for the second,
/// although its own swap answered them.
#[test]
fn the_second_update_of_a_command_reuses_the_answer_of_the_first_swap() {
    let (f, ws) = started();
    f.jj(&ws.mount, &["describe", "-m", "x"]);
    let log = f.daemon.state.lock().unwrap().log.clone();
    let reads = log.iter().filter(|o| *o == "opheads").count();
    assert_eq!(
        reads, 3,
        "one read, then one swap for each of the two operations"
    );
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
