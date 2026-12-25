//! `jj motte push`, `fetch` and `push --delete` of a native repository, driven through the built
//! binary against the fake daemon that `tests/fixtures.rs` checks against the contract. Each test
//! names the failure it catches.

mod common;

use std::collections::BTreeMap;
use std::os::unix::fs::PermissionsExt;

use common::{FakeDaemon, Fixture, UNSET, Workspace, collector};
use gix::objs::Kind;
use jj_lib::backend::Backend as _;
use jj_lib::backend::CommitId;
use jj_lib::object_id::ObjectId as _;
use motte_jj::ctl::hash_object;

const NATIVE: [&str; 5] = [
    "--origin-native",
    "--origin-default-branch",
    "main",
    "--origin-branch",
    "main",
];

/// The body of each OTLP post. The command exports after it exits, so a test waits on the channel.
const OUTCOMES: [&str; 5] = ["refused", "stale", "rejected", "network", "claim_lost"];

/// Runs a push or fetch and returns its text and the one outcome that its span carries: `ok` when
/// it succeeded.
fn run(f: &Fixture, ws: &Workspace, args: &[&str]) -> (bool, String, String) {
    let (url, posts) = collector();
    let env = [("OTEL_EXPORTER_OTLP_ENDPOINT", url.as_str())];
    let (ok, text) = f.jj_try(&ws.mount, args, &env);
    let body = posts.recv().expect("no OTLP request");
    let seen: Vec<&str> = OUTCOMES
        .into_iter()
        .filter(|o| body.windows(o.len()).any(|w| w == o.as_bytes()))
        .collect();
    assert!(seen.len() <= 1, "{args:?}: outcomes {seen:?}");
    let outcome = seen.first().map_or("ok", |o| *o);
    assert_eq!(ok, outcome == "ok", "{args:?}: {outcome}: {text}");
    (ok, text, outcome.to_owned())
}

fn files() -> BTreeMap<&'static str, &'static str> {
    [("a", "1"), ("b", "2")].into()
}

/// A native workspace on a store that holds the start commit as the ref `main`.
fn native(f: &Fixture) -> Workspace {
    let ws = f.workspace(&files(), &NATIVE);
    let mut st = f.daemon.state.lock().unwrap();
    st.ref_counter = 1;
    st.refs.insert("main".into(), (ws.commit.clone(), 1));
    drop(st);
    ws
}

/// Changes the file `a` in the mount and in the dirty set of the daemon, so the next snapshot
/// writes a new blob.
fn edit(f: &Fixture, ws: &Workspace, body: &str) {
    std::fs::write(ws.mount.join("a"), body).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(120));
    f.daemon.state.lock().unwrap().entries = vec![serde_json::json!({"path": "a", "kind": "file"})];
}

/// Makes the bookmark `name` on a new commit with a new blob, and returns the commit.
fn bookmark(f: &Fixture, ws: &Workspace, name: &str, body: &str) -> String {
    edit(f, ws, body);
    f.jj(&ws.mount, &["describe", "-m", name]);
    f.jj(&ws.mount, &["bookmark", "create", name, "-r", "@"]);
    f.jj(
        &ws.mount,
        &["log", "-r", name, "--no-graph", "-T", "commit_id"],
    )
}

fn ops(f: &Fixture) -> Vec<String> {
    f.daemon.state.lock().unwrap().log.clone()
}

fn position(log: &[String], ops: &[&str], last: bool) -> usize {
    let mut found = log
        .iter()
        .enumerate()
        .filter(|(_, o)| ops.contains(&o.as_str()));
    let hit = if last {
        found.next_back()
    } else {
        found.next()
    };
    hit.unwrap_or_else(|| panic!("no {ops:?} in {log:?}")).0
}

#[test]
fn a_native_push_probes_the_claim_once_after_its_checks_and_swaps_last() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = native(&f);
    let commit = bookmark(&f, &ws, "feature", "one");
    f.daemon.state.lock().unwrap().log.clear();
    let (_, text, outcome) = run(&f, &ws, &["motte", "push", "-b", "feature"]);
    assert_eq!(outcome, "ok", "{text}");
    let log = ops(&f);
    let swap = position(&log, &["swapref"], false);
    let before = &log[..swap];
    let read = position(before, &["refs"], false);
    let checked = position(before, &["has", "get", "getbatch"], true);
    let probe = position(before, &["opheads"], true);
    assert!(
        read < checked && checked < probe && probe < swap,
        "a swap that does not come last, after the claim probe and the object checks: {log:?}"
    );
    assert_eq!(
        before.iter().filter(|o| *o == "opheads").count(),
        2,
        "the load read and one claim probe before the swap: {log:?}"
    );
    let st = f.daemon.state.lock().unwrap();
    assert_eq!(st.refs["feature"].0, commit, "the ref is at the bookmark");
    drop(st);
    let listed = f.jj(&ws.mount, &["bookmark", "list", "-a", "feature"]);
    assert!(
        listed.contains("@origin: "),
        "feature@origin is recorded: {listed}"
    );
}

#[test]
fn a_native_push_of_a_file_over_16_mib_swaps_the_ref_with_the_same_bytes_in_the_store() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = native(&f);
    let mut body = String::with_capacity(21 << 20);
    for i in 0.. {
        if body.len() >= 20 << 20 {
            break;
        }
        body.push_str(&format!("{i:08} a line of a file that is over 16 MiB\n"));
    }
    let commit = bookmark(&f, &ws, "feature", &body);
    let (_, text, outcome) = run(&f, &ws, &["motte", "push", "-b", "feature"]);
    assert_eq!(outcome, "ok", "{text}");
    let st = f.daemon.state.lock().unwrap();
    assert_eq!(st.refs["feature"].0, commit, "the ref is at the bookmark");
    let id = hash_object(Kind::Blob, body.as_bytes()).to_string();
    assert_eq!(
        st.objects[&id].1,
        body.as_bytes(),
        "the store holds other bytes"
    );
}

#[test]
fn a_native_push_of_a_ref_that_origin_moved_is_stale_and_sends_no_swap() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = native(&f);
    bookmark(&f, &ws, "feature", "one");
    f.daemon
        .state
        .lock()
        .unwrap()
        .refs
        .insert("feature".into(), (ws.commit.clone(), 5));
    let (_, text, outcome) = run(&f, &ws, &["motte", "push", "-b", "feature"]);
    assert_eq!(outcome, "stale", "{text}");
    assert!(
        text.contains("origin moved feature; run jj motte fetch first"),
        "{text}"
    );
    assert_eq!(f.daemon.ops("swapref"), 0, "a stale push sent a swap");
}

#[test]
fn a_native_push_that_loses_its_claim_before_the_swap_sends_no_swap() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = native(&f);
    bookmark(&f, &ws, "feature", "one");
    f.daemon.state.lock().unwrap().fail_after =
        Some(("has".into(), "opheads".into(), "vcs_claim_lost".into()));
    let (_, text, outcome) = run(&f, &ws, &["motte", "push", "-b", "feature"]);
    assert_eq!(outcome, "claim_lost", "{text}");
    assert!(
        text.contains("lost its claim on the op log; nothing was pushed"),
        "{text}"
    );
    assert_eq!(
        f.daemon.ops("swapref"),
        0,
        "a push without its claim sent a swap"
    );
}

#[test]
fn a_native_push_whose_blob_the_store_lacks_stops_as_network() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = native(&f);
    bookmark(&f, &ws, "feature", "one");
    let blob = hash_object(Kind::Blob, b"one").to_string();
    f.daemon.state.lock().unwrap().objects.remove(&blob);
    let (_, text, outcome) = run(&f, &ws, &["motte", "push", "-b", "feature"]);
    assert_eq!(outcome, "network", "{text}");
    assert_eq!(f.daemon.ops("swapref"), 0);
}

#[test]
fn a_native_push_of_a_missing_bookmark_is_refused() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = native(&f);
    let (_, text, outcome) = run(&f, &ws, &["motte", "push", "-b", "nothing"]);
    assert_eq!(outcome, "refused", "{text}");
}

#[test]
fn a_swap_whose_answer_is_lost_is_read_back_and_never_sent_twice() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = native(&f);
    let commit = bookmark(&f, &ws, "feature", "one");
    f.daemon.state.lock().unwrap().lose_answer_of = Some("swapref".into());
    let (_, text, outcome) = run(&f, &ws, &["motte", "push", "-b", "feature"]);
    assert_eq!(
        outcome, "ok",
        "a swap that landed was reported as stale: {text}"
    );
    assert_eq!(f.daemon.ops("swapref"), 1, "a swap was replayed");
    assert_eq!(f.daemon.state.lock().unwrap().refs["feature"].0, commit);
}

/// A native workspace whose repo has its home at `east`, with the bookmark `topic` and a push of it
/// that the home keeps waiting.
fn push_that_waits(f: &Fixture) -> (Workspace, String, std::process::Child) {
    let ws = native(f);
    let commit = bookmark(f, &ws, "topic", "new");
    let mut st = f.daemon.state.lock().unwrap();
    st.home = Some("east".into());
    st.home_pushing = true;
    drop(st);
    let push = f
        .command(&ws.mount, &["motte", "push", "-b", "topic"], &[])
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let limit = std::time::Duration::from_secs(30);
    assert!(f.daemon.wait_for_op("swapref", 1, limit), "no swap came");
    (ws, commit, push)
}

/// A push of `first` and `topic` whose server is busy for `topic`.
fn push_that_meets_a_hold(f: &Fixture) -> (Workspace, String, std::process::Child) {
    let ws = native(f);
    let commit = bookmark(f, &ws, "topic", "new");
    f.jj(&ws.mount, &["bookmark", "create", "first", "-r", "topic"]);
    f.daemon.state.lock().unwrap().busy_ref = Some("topic".into());
    let push = f
        .command(
            &ws.mount,
            &["motte", "push", "-b", "first", "-b", "topic"],
            &[],
        )
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let limit = std::time::Duration::from_secs(30);
    assert!(
        f.daemon.wait_for_op("swapref", 7, limit),
        "the push gave up"
    );
    (ws, commit, push)
}

fn ended(push: std::process::Child) -> (bool, String) {
    let out = push.wait_with_output().unwrap();
    let text = String::from_utf8_lossy(&out.stderr).into_owned();
    (out.status.success(), text)
}

fn at(f: &Fixture, ws: &Workspace, revset: &str) -> String {
    let args = ["log", "-r", revset, "--no-graph", "-T", "commit_id"];
    f.jj(&ws.mount, &args)
}

#[test]
fn a_push_that_waits_for_the_home_lets_a_snapshot_run_and_records_the_commit_that_it_sent() {
    let f = Fixture::with(FakeDaemon::full());
    let (ws, commit, push) = push_that_waits(&f);
    edit(&f, &ws, "edited during the push");
    f.daemon.state.lock().unwrap().token = "b0:2".into();
    let tick = f.jj(&ws.mount, &["motte", "snapshot"]);
    assert!(tick.contains(r#""snapshot":true"#), "no snapshot: {tick}");
    f.jj(&ws.mount, &["new", "-m", "later"]);
    f.jj(&ws.mount, &["bookmark", "set", "topic", "-r", "@"]);
    let later = at(&f, &ws, "topic");
    f.daemon.state.lock().unwrap().home_pushing = false;
    let (ok, text) = ended(push);
    assert!(ok, "{text}");
    assert!(text.contains("Sending to east"), "{text}");
    assert!(text.contains("Still sending topic to east"), "{text}");
    assert_eq!(f.daemon.state.lock().unwrap().refs["topic"].0, commit);
    assert_eq!(at(&f, &ws, "topic@origin"), commit);
    assert_eq!(at(&f, &ws, "topic"), later, "the bookmark went back");
    let a = f.jj(&ws.mount, &["file", "show", "-r", "@", "a"]);
    assert_eq!(a, "edited during the push");
}

#[test]
fn a_push_to_a_busy_server_lets_a_snapshot_run_and_sends_the_swap_again() {
    for lost in [false, true] {
        let f = Fixture::with(FakeDaemon::full());
        let (ws, commit, push) = push_that_meets_a_hold(&f);
        edit(&f, &ws, "edited during the push");
        f.daemon.state.lock().unwrap().token = "b0:2".into();
        let tick = f.jj(&ws.mount, &["motte", "snapshot"]);
        assert!(tick.contains(r#""snapshot":true"#), "no snapshot: {tick}");
        let mut st = f.daemon.state.lock().unwrap();
        st.busy_ref = None;
        if lost {
            st.lose_reply_after_apply = Some("swapref".into());
        }
        drop(st);
        let (ok, text) = ended(push);
        assert!(ok, "{text}");
        assert!(text.contains("origin takes no push now"), "{text}");
        let st = f.daemon.state.lock().unwrap();
        assert_eq!(st.refs["topic"].0, commit);
        let first = st.ref_swaps.iter().filter(|name| *name == "first").count();
        assert_eq!(first, 1, "a ref that moved was sent again");
        drop(st);
        for name in ["first@origin", "topic@origin"] {
            assert_eq!(at(&f, &ws, name), commit);
        }
    }
}

#[test]
fn a_push_to_a_server_that_the_repo_leaves_sends_no_swap_and_says_where_the_repo_is() {
    let f = Fixture::with(FakeDaemon::full());
    let (ws, commit, push) = push_that_meets_a_hold(&f);
    let mut st = f.daemon.state.lock().unwrap();
    st.home = Some("east".into());
    st.busy_ref = None;
    st.refs.insert("topic".into(), (commit.clone(), 1));
    drop(st);
    let (ok, text) = ended(push);
    assert!(ok, "the home has the commit already: {text}");
    assert_eq!(at(&f, &ws, "topic@origin"), commit);

    let f = Fixture::with(FakeDaemon::full());
    let (ws, _, push) = push_that_meets_a_hold(&f);
    let mut st = f.daemon.state.lock().unwrap();
    st.home = Some("east".into());
    st.busy_ref = None;
    drop(st);
    let (ok, text) = ended(push);
    assert!(!ok, "{text}");
    assert!(text.contains("this repository moved to east"), "{text}");
    assert!(!f.daemon.state.lock().unwrap().refs.contains_key("topic"));
    f.jj(&ws.mount, &["motte", "push", "-b", "topic"]);
    assert!(f.daemon.state.lock().unwrap().refs.contains_key("topic"));
}

#[test]
fn a_push_whose_claim_changes_while_it_waits_for_the_home_records_nothing() {
    let f = Fixture::with(FakeDaemon::full());
    let (ws, commit, push) = push_that_waits(&f);
    let mut st = f.daemon.state.lock().unwrap();
    let heads = st.opheads.clone();
    st.epoch += 1;
    st.home_pushing = false;
    drop(st);
    let (ok, text) = ended(push);
    assert!(!ok && text.contains("nothing was recorded here"), "{text}");
    let st = f.daemon.state.lock().unwrap();
    assert_eq!(st.refs["topic"].0, commit);
    assert_eq!(st.opheads, heads, "the push wrote an operation");
    drop(st);
    let listed = f.jj(&ws.mount, &["bookmark", "list", "-a", "topic"]);
    assert!(!listed.contains("@origin"), "{listed}");
}

#[test]
fn a_push_that_is_killed_while_it_waits_for_the_home_is_finished_by_the_next_one() {
    for arrived in [false, true] {
        let f = Fixture::with(FakeDaemon::full());
        let (ws, commit, mut push) = push_that_waits(&f);
        push.kill().unwrap();
        push.wait().unwrap();
        let mut st = f.daemon.state.lock().unwrap();
        st.home_pushing = false;
        if arrived {
            st.refs.insert("topic".into(), (commit.clone(), 9));
        }
        drop(st);
        f.jj(&ws.mount, &["motte", "push", "-b", "topic"]);
        assert_eq!(f.daemon.state.lock().unwrap().refs["topic"].0, commit);
        assert_eq!(at(&f, &ws, "topic@origin"), commit, "arrived: {arrived}");
    }
}

#[test]
fn a_push_that_the_home_refuses_is_rejected_and_names_the_home() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = native(&f);
    bookmark(&f, &ws, "topic", "new");
    let mut st = f.daemon.state.lock().unwrap();
    st.home = Some("east".into());
    let refusal = ("swapref".into(), "vcs_ref_protected".into());
    st.failing.extend([refusal]);
    drop(st);
    let (_, text, outcome) = run(&f, &ws, &["motte", "push", "-b", "topic"]);
    assert_eq!(outcome, "rejected", "{text}");
    assert!(text.contains("topic did not move at east"), "{text}");
    assert_eq!(f.daemon.ops("swapref"), 1);
}

#[test]
fn a_push_that_finds_its_commit_at_the_home_while_it_waits_succeeds() {
    for fetched in [false, true] {
        let f = Fixture::with(FakeDaemon::full());
        let (ws, commit, push) = push_that_waits(&f);
        let arrived = (commit.clone(), 9);
        f.daemon
            .state
            .lock()
            .unwrap()
            .refs
            .insert("topic".into(), arrived);
        if fetched {
            f.jj(&ws.mount, &["motte", "fetch", "-b", "topic"]);
        }
        f.daemon.state.lock().unwrap().home_pushing = false;
        let (ok, text) = ended(push);
        assert!(ok, "{text}");
        assert_eq!(text.contains("changed during the push"), fetched, "{text}");
        assert_eq!(at(&f, &ws, "topic@origin"), commit);
    }
}

#[test]
fn a_push_that_cannot_record_after_the_wait_names_the_cause_and_what_moved() {
    for (op, code, want, cause) in [
        (
            "whoami",
            "store_unavailable",
            "network",
            "cannot read the epoch",
        ),
        (
            "opheads",
            "store_unavailable",
            "network",
            "cannot confirm the claim",
        ),
        ("opheads", "vcs_claim_lost", "claim_lost", "lost its claim"),
    ] {
        for refused in [false, true] {
            let f = Fixture::with(FakeDaemon::full());
            let ws = native(&f);
            let commit = bookmark(&f, &ws, "topic", "new");
            f.jj(&ws.mount, &["bookmark", "create", "held", "-r", "topic"]);
            let mut st = f.daemon.state.lock().unwrap();
            st.home = Some("east".into());
            st.fail_after = Some(("swapref".into(), op.into(), code.into()));
            if refused {
                st.refs.insert("held".into(), (commit, 9));
                st.failing.insert("swapref".into(), "vcs_ref_fixed".into());
            }
            drop(st);
            let push = ["motte", "push", "-b", "held", "-b", "topic"];
            let (_, text, outcome) = run(&f, &ws, &push);
            assert_eq!(outcome, want, "{text}");
            assert!(text.contains(cause), "{text}");
            assert!(text.contains("nothing was recorded here"), "{text}");
            let swaps = if refused {
                "topic did not move at east"
            } else {
                "held, topic moved at east"
            };
            assert!(text.contains(swaps), "{text}");
        }
    }
}

#[test]
fn a_push_with_no_answer_of_the_home_does_not_say_that_nothing_was_pushed() {
    for (code, sent) in [("vcs_home_unavailable", 1), ("store_unavailable", 4)] {
        let f = Fixture::with(FakeDaemon::full());
        let ws = native(&f);
        bookmark(&f, &ws, "topic", "new");
        let mut st = f.daemon.state.lock().unwrap();
        st.home = Some("east".into());
        st.failing.insert("swapref".into(), code.into());
        drop(st);
        let (_, text, outcome) = run(&f, &ws, &["motte", "push", "-b", "topic"]);
        assert_eq!(outcome, "network", "{text}");
        assert!(text.contains("not confirmed that topic moved"), "{text}");
        assert!(!text.contains("nothing was pushed"), "{text}");
        assert_eq!(f.daemon.ops("swapref"), sent, "{code}");
    }
}

#[test]
fn a_push_whose_answer_from_the_home_is_lost_reads_the_ref_before_it_reports() {
    for read in ["ok", "claim_lost"] {
        let f = Fixture::with(FakeDaemon::full());
        let ws = native(&f);
        let commit = bookmark(&f, &ws, "topic", "new");
        let mut st = f.daemon.state.lock().unwrap();
        st.home = Some("east".into());
        st.lose_reply_after_apply = Some("swapref".into());
        if read != "ok" {
            st.fail_after = Some(("swapref".into(), "refs".into(), "vcs_claim_lost".into()));
        }
        drop(st);
        let (_, text, outcome) = run(&f, &ws, &["motte", "push", "-b", "topic"]);
        assert_eq!(outcome, read, "{text}");
        assert!(!text.contains("nothing was pushed"), "{text}");
        assert_eq!(f.daemon.ops("swapref"), 1, "the swap was sent again");
        assert_eq!(f.daemon.state.lock().unwrap().refs["topic"].0, commit);
    }
}

#[test]
fn a_native_delete_removes_the_ref_and_forgets_origin_but_keeps_the_bookmark() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = native(&f);
    bookmark(&f, &ws, "feature", "one");
    run(&f, &ws, &["motte", "push", "-b", "feature"]);
    let (_, text, outcome) = run(&f, &ws, &["motte", "push", "--delete", "feature"]);
    assert_eq!(outcome, "ok", "{text}");
    assert!(!f.daemon.state.lock().unwrap().refs.contains_key("feature"));
    let listed = f.jj(&ws.mount, &["bookmark", "list", "-a", "feature"]);
    assert!(
        listed.contains("feature:") && !listed.contains("@origin"),
        "{listed}"
    );
}

#[test]
fn a_native_delete_of_a_ref_that_moved_is_stale_and_sends_no_swap() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = native(&f);
    bookmark(&f, &ws, "feature", "one");
    run(&f, &ws, &["motte", "push", "-b", "feature"]);
    let swaps = f.daemon.ops("swapref");
    f.daemon
        .state
        .lock()
        .unwrap()
        .refs
        .insert("feature".into(), (ws.commit.clone(), 9));
    let (_, text, outcome) = run(&f, &ws, &["motte", "push", "--delete", "feature"]);
    assert_eq!(outcome, "stale", "{text}");
    assert_eq!(f.daemon.ops("swapref"), swaps, "a stale delete sent a swap");
}

#[test]
fn a_native_fetch_imports_the_commits_of_a_new_ref_and_records_it() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = native(&f);
    let tree = f.tree(&[("a", "1"), ("b", "2"), ("c", "3")].into());
    let parent = CommitId::try_from_hex(&ws.commit).unwrap();
    let topic = f.commit_on(&[parent], tree, 2);
    f.daemon
        .state
        .lock()
        .unwrap()
        .refs
        .insert("topic".into(), (topic.clone(), 2));
    let (_, text, outcome) = run(&f, &ws, &["motte", "fetch", "-b", "topic"]);
    assert_eq!(outcome, "ok", "{text}");
    assert!(text.contains("topic: new ->"), "{text}");
    let got = f.jj(
        &ws.mount,
        &["log", "-r", "topic@origin", "--no-graph", "-T", "commit_id"],
    );
    assert_eq!(got, topic);
}

/// Catches a restore of the store that no clone can repair: the steps of docs/operations.md, "After a restore".
#[test]
fn a_commit_that_a_restored_store_lost_is_pushed_again_after_a_fetch() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = native(&f);
    let old = bookmark(&f, &ws, "topic", "old");
    run(&f, &ws, &["motte", "push", "-b", "topic"]);
    f.jj(&ws.mount, &["new"]);
    edit(&f, &ws, "new");
    f.jj(&ws.mount, &["describe", "-m", "new"]);
    f.jj(&ws.mount, &["bookmark", "set", "topic", "-r", "@"]);
    let lost = f.jj(
        &ws.mount,
        &["log", "-r", "@", "--no-graph", "-T", "commit_id"],
    );
    run(&f, &ws, &["motte", "push", "-b", "topic"]);
    f.jj(&ws.mount, &["new", "main"]);
    for restored in [Some((old, 2)), None] {
        let refs = |set: Option<(String, i64)>| {
            let mut st = f.daemon.state.lock().unwrap();
            st.refs.remove("topic");
            if let Some(at) = set {
                st.refs.insert("topic".into(), at);
            }
        };
        refs(restored);
        let (_, text, outcome) = run(&f, &ws, &["motte", "push", "-b", "topic"]);
        assert_eq!(outcome, "stale", "{text}");
        let (_, text, outcome) = run(&f, &ws, &["motte", "fetch", "-b", "topic"]);
        assert_eq!(outcome, "ok", "{text}");
        f.jj(
            &ws.mount,
            &["bookmark", "set", "topic", "-r", &lost, "--allow-backwards"],
        );
        let (_, text, outcome) = run(&f, &ws, &["motte", "push", "-b", "topic"]);
        assert_eq!(outcome, "ok", "{text}");
        assert_eq!(f.daemon.state.lock().unwrap().refs["topic"].0, lost);
    }
}

#[test]
fn a_native_fetch_reads_a_chain_of_new_commits_with_a_few_requests() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = native(&f);
    let tree = f.tree(&[("a", "1"), ("b", "2"), ("c", "3")].into());
    let mut tip = CommitId::try_from_hex(&ws.commit).unwrap();
    for seed in 2..42 {
        tip = CommitId::try_from_hex(f.commit_on(&[tip], tree.clone(), seed)).unwrap();
    }
    f.daemon
        .state
        .lock()
        .unwrap()
        .refs
        .insert("topic".into(), (tip.hex(), 2));
    f.daemon.state.lock().unwrap().log.clear();
    let (_, text, outcome) = run(&f, &ws, &["motte", "fetch", "-b", "topic"]);
    assert_eq!(outcome, "ok", "{text}");
    let log = ops(&f);
    let reads = log
        .iter()
        .filter(|o| ["get", "getbatch", "walk"].contains(&o.as_str()))
        .count();
    assert!(reads <= 6, "{reads} read requests for 40 commits: {log:?}");
}

#[test]
fn a_follow_reads_the_history_that_a_fetch_only_run_left_on_many_connections() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = native(&f);
    let tree = f.tree(&[("a", "1"), ("b", "2"), ("c", "3")].into());
    let mut tip = CommitId::try_from_hex(&ws.commit).unwrap();
    for seed in 2..42 {
        tip = CommitId::try_from_hex(f.commit_on(&[tip], tree.clone(), seed)).unwrap();
    }
    f.daemon
        .state
        .lock()
        .unwrap()
        .refs
        .insert("main".into(), (tip.hex(), 2));
    assert_eq!(follow(&f, &ws, &["--fetch-only"])["skipped"], "fetch_only");
    let mut st = f.daemon.state.lock().unwrap();
    (st.read_delay_ms, st.reads_peak) = (20, Default::default());
    drop(st);
    follow(&f, &ws, &[]);
    let peak = f.daemon.state.lock().unwrap().reads_peak.clone();
    assert!(
        peak.get("get").copied().unwrap_or(0) >= 2,
        "reads of one at a time: {peak:?}"
    );
}

#[test]
fn a_native_fetch_without_names_takes_at_most_100_bookmarks_and_the_default_first() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = native(&f);
    {
        let mut st = f.daemon.state.lock().unwrap();
        for i in 0..150 {
            st.refs
                .insert(format!("b{i:03}"), (ws.commit.clone(), 2 + i));
        }
    }
    let (_, text, outcome) = run(&f, &ws, &["motte", "fetch"]);
    assert_eq!(outcome, "ok", "{text}");
    assert!(text.contains("has 151 bookmarks; fetching 100"), "{text}");
    let listed = f.jj(
        &ws.mount,
        &[
            "bookmark",
            "list",
            "-a",
            "-T",
            "name ++ \"@\" ++ remote ++ \"\\n\"",
        ],
    );
    let remote: Vec<&str> = listed.lines().filter(|l| l.ends_with("@origin")).collect();
    assert_eq!(remote.len(), 100, "{listed}");
    assert!(
        remote.contains(&"main@origin"),
        "the default branch comes first"
    );
    assert!(
        remote.contains(&"b098@origin") && !remote.contains(&"b099@origin"),
        "name order"
    );
}

/// Catches a fetch without names that takes a tag as a bookmark: the store keeps a tag under its
/// full ref name, and an annotated tag names no commit, so the fetch refused every bookmark.
#[test]
fn a_native_fetch_without_names_skips_refs_that_are_not_branches() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = native(&f);
    let tree = f.tree(&files());
    f.daemon
        .state
        .lock()
        .unwrap()
        .refs
        .insert("refs/tags/v1".into(), (tree.hex(), 2));
    let (_, text, outcome) = run(&f, &ws, &["motte", "fetch"]);
    assert_eq!(outcome, "ok", "{text}");
    assert!(!text.contains("refs/tags/v1"), "{text}");
    let (_, text, outcome) = run(&f, &ws, &["motte", "fetch", "-b", "refs/tags/v1"]);
    assert_eq!(outcome, "refused", "{text}");
}

/// Lands `name` the way ward does when main moved: main gets a commit of its own, and the commit of
/// `name` is rebased onto it with its change ID and the file `a` set to `body`.
fn land_rebased(f: &Fixture, ws: &Workspace, name: &str, body: &str) -> String {
    let change = f.jj(
        &ws.mount,
        &[
            "log",
            "-r",
            name,
            "--no-graph",
            "-T",
            "change_id.normal_hex()",
        ],
    );
    let base = CommitId::try_from_hex(&ws.commit).unwrap();
    let moved = f.commit_on(
        &[base],
        f.tree(&[("a", "1"), ("b", "2"), ("c", "3")].into()),
        7,
    );
    let landed = f.commit_with_change(
        &[CommitId::try_from_hex(&moved).unwrap()],
        f.tree(&[("a", body), ("b", "2"), ("c", "3")].into()),
        jj_lib::backend::ChangeId::try_from_hex(&change).unwrap(),
        &format!("{name}\n"),
    );
    f.daemon
        .state
        .lock()
        .unwrap()
        .refs
        .insert("main".into(), (landed.clone(), 3));
    landed
}

/// Catches a fetch that leaves the pushed commit beside the commit that landed it: a land that
/// rebases keeps the change ID, so both show as divergent until the local one is hidden.
#[test]
fn a_native_fetch_hides_the_local_commit_that_landed() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = native(&f);
    bookmark(&f, &ws, "topic", "x");
    f.jj(&ws.mount, &["new"]);
    let landed = land_rebased(&f, &ws, "topic", "x");
    let (_, text, outcome) = run(&f, &ws, &["motte", "fetch", "-b", "main"]);
    assert_eq!(outcome, "ok", "{text}");
    assert!(
        text.contains(&format!("landed as {}", &landed[..12])),
        "{text}"
    );
    let parent = f.jj(
        &ws.mount,
        &["log", "-r", "@-", "--no-graph", "-T", "commit_id"],
    );
    assert_eq!(
        parent, landed,
        "the working copy moves onto the landed commit"
    );
    let topic = f.jj(
        &ws.mount,
        &["log", "-r", "topic", "--no-graph", "-T", "commit_id"],
    );
    assert_eq!(topic, landed, "the bookmark follows the rewrite");
}

/// Catches a fetch that hides a local commit with edits that the land does not hold.
#[test]
fn a_native_fetch_keeps_a_local_commit_that_differs_from_the_landed_one() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = native(&f);
    let local = bookmark(&f, &ws, "topic", "x");
    f.jj(&ws.mount, &["new"]);
    land_rebased(&f, &ws, "topic", "y");
    let (_, text, outcome) = run(&f, &ws, &["motte", "fetch", "-b", "main"]);
    assert_eq!(outcome, "ok", "{text}");
    assert!(!text.contains("landed as"), "{text}");
    let parent = f.jj(
        &ws.mount,
        &["log", "-r", "@-", "--no-graph", "-T", "commit_id"],
    );
    assert_eq!(parent, local, "the amended local commit stays");
}

/// Catches a fetch that hides a local merge: its delta over the merged parents is empty, so a
/// landed commit without the second parent would match it and drop what that parent brings.
#[test]
fn a_native_fetch_keeps_a_local_merge() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = native(&f);
    bookmark(&f, &ws, "x", "x");
    f.jj(&ws.mount, &["new", &ws.commit]);
    bookmark(&f, &ws, "o", "o");
    f.jj(&ws.mount, &["new", "x", "o", "-m", "e"]);
    f.jj(&ws.mount, &["bookmark", "create", "e", "-r", "@"]);
    f.jj(&ws.mount, &["new"]);
    land_rebased(&f, &ws, "e", "1");
    let (_, text, _) = run(&f, &ws, &["motte", "fetch", "-b", "main"]);
    assert!(!text.contains("landed as"), "{text}");
}

/// Catches a fetch that rewrites an immutable descendant of the local commit.
#[test]
fn a_native_fetch_keeps_a_local_commit_with_an_immutable_descendant() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = native(&f);
    bookmark(&f, &ws, "topic", "x");
    f.jj(&ws.mount, &["new", "-m", "dd"]);
    f.jj(&ws.mount, &["new"]);
    land_rebased(&f, &ws, "topic", "x");
    let config = "revset-aliases.\"immutable_heads()\"=\"description(substring:dd)\"";
    let (_, text, _) = run(
        &f,
        &ws,
        &["--config", config, "motte", "fetch", "-b", "main"],
    );
    assert!(!text.contains("landed as"), "{text}");
}

/// Catches a conflicted flush whose mount commit names a tree that the store lacks, and a
/// rematerialize that does not store it again.
#[test]
fn a_flush_of_a_conflicted_working_copy_stores_every_object_of_its_mount_commit() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = native(&f);
    bookmark(&f, &ws, "x", "x");
    f.jj(&ws.mount, &["new", &ws.commit]);
    bookmark(&f, &ws, "o", "o");
    f.jj(&ws.mount, &["new", "x", "o"]);
    let out = f.jj(&ws.mount, &["motte", "flush"]);
    let commit = &out.rsplit("\"commit\":\"").next().unwrap()[..40];
    let tree = walk_stored(&f, commit);
    f.daemon.state.lock().unwrap().objects.remove(&tree);
    f.jj(&ws.mount, &["motte", "rematerialize", "--commit", commit]);
    walk_stored(&f, commit);
}

/// Requires every object that `commit` reaches in the store of the daemon, and returns its tree.
fn walk_stored(f: &Fixture, commit: &str) -> String {
    let st = f.daemon.state.lock().unwrap();
    let root = String::from_utf8_lossy(&st.objects[commit].1[5..45]).into_owned();
    let mut todo = vec![root.clone()];
    while let Some(id) = todo.pop() {
        let (kind, data) = st.objects.get(&id).expect("the store holds the object");
        if kind == "tree" {
            let tree = gix::objs::TreeRef::from_bytes(data, gix::hash::Kind::Sha1).unwrap();
            todo.extend(tree.entries.iter().map(|e| e.oid.to_string()));
        }
    }
    root
}

/// Catches a snapshot that takes the files of a checkout that failed part of the way for edits,
/// and a flush that loses an edit of the mount or changes the old commit when it recovers.
#[test]
fn a_snapshot_over_a_checkout_that_did_not_finish_stops() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = native(&f);
    bookmark(&f, &ws, "x", "2");
    f.jj(&ws.mount, &["new", &ws.commit]);
    let show = |r: &str| {
        f.jj(
            &ws.mount,
            &["file", "show", "--ignore-working-copy", "-r", r, "a"],
        )
    };
    let old = f.jj(
        &ws.mount,
        &["log", "-r", "@", "--no-graph", "-T", "commit_id"],
    );
    let before = show(&old);
    f.daemon.state.lock().unwrap().readonly_after_swap = Some(ws.mount.clone());
    assert!(!f.jj_try(&ws.mount, &["edit", "x"], &[]).0);
    std::fs::set_permissions(&ws.mount, PermissionsExt::from_mode(0o755)).unwrap();
    f.jj(&ws.mount, &["undo", "--ignore-working-copy"]);
    let (ok, text) = f.jj_try(&ws.mount, &["status"], &[]);
    assert!(!ok && text.contains("update-stale"), "{text}");
    assert_eq!(follow(&f, &ws, &[])["skipped"], "stale");
    edit(&f, &ws, "mount");
    let (ok, text) = f.jj_try(&ws.mount, &["motte", "flush"], &[]);
    let line = text
        .lines()
        .find_map(|l| l.strip_prefix("motte: recovery-commit "));
    assert!(ok, "{text}");
    assert_eq!(show(line.expect("the recovery line")), "mount", "{text}");
    assert_eq!(show(&old), before, "the recovery changed the old commit");
}

/// Moves main in the store to a new commit on the start commit whose file `a` is `body`.
fn move_main(f: &Fixture, ws: &Workspace, body: &str) -> String {
    let base = CommitId::try_from_hex(&ws.commit).unwrap();
    let tree = f.tree(&[("a", body), ("b", "2")].into());
    let main = f.commit_on(&[base], tree, 9);
    f.daemon
        .state
        .lock()
        .unwrap()
        .refs
        .insert("main".into(), (main.clone(), 5));
    main
}

fn follow(f: &Fixture, ws: &Workspace, extra: &[&str]) -> serde_json::Value {
    let out = f.jj(&ws.mount, &[&["motte", "follow", "--json"], extra].concat());
    let json = out.lines().next().unwrap_or_default();
    serde_json::from_str(json).unwrap_or_else(|e| panic!("{e}: {out}"))
}

/// Catches a follow that breaks the contract of its caller: an unmoved branch that changes
/// anything, a rebase that misses the branch of the working copy or reports no conflict, a
/// fetch-only run that rebases, and a held lock that does not answer busy.
#[test]
fn a_follow_rebases_the_branch_of_the_working_copy_onto_the_moved_default_branch() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = native(&f);
    bookmark(&f, &ws, "topic", "x");
    assert_eq!(follow(&f, &ws, &[])["skipped"], "unchanged");
    let at = || {
        f.jj(
            &ws.mount,
            &["log", "-r", "@", "--no-graph", "-T", "commit_id"],
        )
    };
    let start = at();
    f.daemon
        .state
        .lock()
        .unwrap()
        .refs
        .insert("main".into(), (start.clone(), 4));
    assert_eq!(follow(&f, &ws, &["--fetch-only"])["skipped"], "fetch_only");
    assert_eq!(
        at(),
        start,
        "a fetch-only follow of a fast-forward land changed @"
    );
    let main = move_main(&f, &ws, "1");
    let fetched = follow(&f, &ws, &["--fetch-only"]);
    assert_eq!(
        (&fetched["skipped"], &fetched["new"]),
        (&"fetch_only".into(), &main.clone().into())
    );
    let on = |c: &str| {
        f.jj(
            &ws.mount,
            &[
                "log",
                "-r",
                &format!("{c} & ::@"),
                "--no-graph",
                "-T",
                "commit_id",
            ],
        )
    };
    assert_eq!(on(&main), "", "a fetch-only follow rebased");
    let lock = std::fs::File::open(ws.jj_root.join(".jj/repo/motte_command.lock")).unwrap();
    lock.lock().unwrap();
    assert_eq!(follow(&f, &ws, &[])["skipped"], "busy");
    lock.unlock().unwrap();
    let main = move_main(&f, &ws, "y");
    let out = follow(&f, &ws, &[]);
    assert_eq!(
        (&out["moved"], &out["new"], &out["skipped"]),
        (&true.into(), &main.clone().into(), &"".into())
    );
    assert_eq!(out["rebased"].as_array().unwrap().len(), 1, "{out}");
    assert_eq!(
        out["conflicts"][0]["paths"],
        serde_json::json!(["a"]),
        "{out}"
    );
    assert_eq!(
        on(&main),
        main,
        "the branch of the working copy is not on main"
    );
}

/// Catches a follow that does more than it reports: settles or rebases under --fetch-only, rewrites
/// an immutable change, counts no commits when the branch had no tip yet, or records an edit of the
/// mount when the branch did not move.
#[test]
fn a_follow_changes_nothing_that_it_does_not_report() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = native(&f);
    bookmark(&f, &ws, "topic", "x");
    let topic = || {
        let args = [
            "log",
            "-r",
            "topic",
            "--ignore-working-copy",
            "--no-graph",
            "-T",
            "commit_id",
        ];
        f.jj(&ws.mount, &args)
    };
    let local = topic();
    let landed = land_rebased(&f, &ws, "topic", "x");
    for _ in 0..2 {
        assert_eq!(follow(&f, &ws, &["--fetch-only"])["skipped"], "fetch_only");
    }
    assert_eq!(
        topic(),
        local,
        "a fetch-only follow settled the landed change"
    );
    let config = "revset-aliases.\"immutable_heads()\"=\"topic\"";
    let args = ["--config", config, "motte", "follow", "--json"];
    assert!(
        !f.jj_try(&ws.mount, &args, &[]).0,
        "follow rewrote an immutable change"
    );
    assert_eq!(follow(&f, &ws, &[])["moved"], false);
    assert_eq!(
        topic(),
        landed,
        "a follow after a fetch-only run did not settle"
    );
    f.jj(
        &ws.mount,
        &["bookmark", "forget", "--include-remotes", "main"],
    );
    let out = follow(&f, &ws, &[]);
    assert!(
        out["old"] == "" && out["commits"].as_u64() > Some(0),
        "{out}"
    );
    let ops = || {
        f.jj(
            &ws.mount,
            &["op", "log", "--ignore-working-copy", "-T", "id"],
        )
    };
    let before = ops();
    edit(&f, &ws, "dirty");
    assert_eq!(follow(&f, &ws, &[])["skipped"], "unchanged");
    assert_eq!(ops(), before, "an unchanged follow wrote an operation");
}

#[test]
fn a_native_push_of_more_than_1000_new_commits_is_refused() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = native(&f);
    let tree = f.tree(&files());
    let mut parent = CommitId::try_from_hex(&ws.commit).unwrap();
    let mut tip = String::new();
    for seed in 2..1002 {
        tip = f.commit_on(std::slice::from_ref(&parent), tree.clone(), seed);
        parent = CommitId::try_from_hex(&tip).unwrap();
    }
    f.daemon
        .state
        .lock()
        .unwrap()
        .refs
        .insert("chain".into(), (tip.clone(), 2));
    run(&f, &ws, &["motte", "fetch", "-b", "chain"]);
    f.jj(
        &ws.mount,
        &["bookmark", "forget", "--include-remotes", "chain"],
    );
    f.jj(&ws.mount, &["new", &tip, "-m", "top"]);
    f.jj(&ws.mount, &["bookmark", "create", "big", "-r", "@"]);
    let (_, text, outcome) = run(&f, &ws, &["motte", "push", "-b", "big"]);
    assert_eq!(outcome, "refused", "{text}");
    assert!(text.contains("more than 1000 new commits"), "{text}");
    assert_eq!(f.daemon.ops("swapref"), 0);
}

#[test]
fn a_released_daemon_without_codes_gets_the_same_outcomes() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = native(&f);
    bookmark(&f, &ws, "feature", "one");
    f.daemon.state.lock().unwrap().codeless = true;
    f.daemon
        .state
        .lock()
        .unwrap()
        .refs
        .insert("feature".into(), (ws.commit.clone(), 5));
    let (_, text, outcome) = run(&f, &ws, &["motte", "push", "-b", "feature"]);
    assert_eq!(outcome, "stale", "{text}");
    f.daemon
        .state
        .lock()
        .unwrap()
        .failing
        .insert("opheads".into(), "vcs_claim_lost".into());
    let (_, text, outcome) = run(&f, &ws, &["motte", "push", "-b", "feature"]);
    assert_eq!(outcome, "claim_lost", "{text}");
}

#[test]
fn the_socket_comes_from_the_store_when_the_variable_is_unset() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = native(&f);
    let out = f.jj_env(&ws.mount, &["st"], &[("MOTTE_VFS_SOCK", UNSET)]);
    assert!(out.contains("The working copy has no changes."), "{out}");
}

fn another_workspace() -> FakeDaemon {
    let d = FakeDaemon::full();
    d.state.lock().unwrap().workspace = "other".into();
    d
}

fn only_asked_who(d: &FakeDaemon) {
    let log = d.state.lock().unwrap().log.clone();
    assert!(
        log.iter().all(|op| op == "whoami"),
        "the daemon of another workspace got {log:?}"
    );
}

#[test]
fn the_socket_of_the_store_wins_over_the_variable() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = native(&f);
    let other = another_workspace();
    let out = f.jj_env(
        &ws.mount,
        &["st"],
        &[("MOTTE_VFS_SOCK", other.path().to_str().unwrap())],
    );
    assert!(out.contains("The working copy has no changes."), "{out}");
    only_asked_who(&other);
}

#[test]
fn a_socket_of_another_workspace_is_refused() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = native(&f);
    std::fs::write(
        ws.jj_root.join(".jj/repo/store/ctl_sock"),
        "/nonexistent/sock",
    )
    .unwrap();
    let other = another_workspace();
    let (ok, text) = f.jj_try(
        &ws.mount,
        &["st"],
        &[("MOTTE_VFS_SOCK", other.path().to_str().unwrap())],
    );
    assert!(!ok, "{text}");
    assert!(text.contains("w1"), "{text}");
    only_asked_who(&other);
}

#[test]
fn a_socket_that_never_answers_does_not_stop_the_fallback() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = native(&f);
    let dir = tempfile::tempdir().unwrap();
    let silent = dir.path().join("silent.sock");
    let listener = std::os::unix::net::UnixListener::bind(&silent).unwrap();
    let held =
        std::thread::spawn(move || listener.incoming().take(4).flatten().collect::<Vec<_>>());
    std::fs::write(
        ws.jj_root.join(".jj/repo/store/ctl_sock"),
        silent.as_os_str().as_encoded_bytes(),
    )
    .unwrap();
    let out = f.jj_env(&ws.mount, &["st"], &[]);
    assert!(out.contains("The working copy has no changes."), "{out}");
    drop(held);
}

#[test]
fn an_init_whose_identity_request_fails_fails() {
    let f = Fixture::with(FakeDaemon::full());
    f.daemon
        .state
        .lock()
        .unwrap()
        .failing
        .insert("whoami".into(), "vcs_unavailable".into());
    let tree = f.tree(&files());
    let commit = f.commit(tree.clone(), 1);
    f.daemon.state.lock().unwrap().base_tree = tree.hex();
    let mount = f.dir.path().join("mount");
    std::fs::create_dir(&mount).unwrap();
    let jj_root = f.dir.path().join("jjroot");
    let (ok, text) = f.jj_try(
        &mount,
        &[
            "motte",
            "init",
            "--sock",
            f.daemon.path().to_str().unwrap(),
            "--commit",
            &commit,
            "--jj-root",
            jj_root.to_str().unwrap(),
        ],
        &[],
    );
    assert!(!ok, "{text}");
}

fn init_over_a_chain(f: &Fixture, length: u32) -> Vec<String> {
    let tree = f.tree(&files());
    let mut tip = f.commit(tree.clone(), 1);
    let mut chain = vec![tip.clone()];
    for seed in 2..=length {
        tip = f.commit_on(&[CommitId::try_from_hex(&tip).unwrap()], tree.clone(), seed);
        chain.push(tip.clone());
    }
    f.daemon.state.lock().unwrap().base_tree = tree.hex();
    let mount = f.dir.path().join("mount");
    let jj_root = f.dir.path().join("jjroot");
    std::fs::create_dir(&mount).unwrap();
    for (name, body) in files() {
        std::fs::write(mount.join(name), body).unwrap();
    }
    let sock = f.daemon.path().to_str().unwrap();
    let mut args = vec![
        "motte",
        "init",
        "--sock",
        sock,
        "--commit",
        &tip,
        "--jj-root",
        jj_root.to_str().unwrap(),
    ];
    args.extend_from_slice(&NATIVE);
    f.jj_env(&mount, &args, &[("MOTTE_JJ_KEEP", "off")]);
    chain
}

/// The reads of commits of `chain` that `args` makes after the store moved `main` two commits past
/// the commit that the workspace started on.
fn held_reads_after_two_lands(args: &[&str]) -> usize {
    let f = Fixture::with(FakeDaemon::full());
    let chain = init_over_a_chain(&f, 80);
    let tree = f.tree(&[("a", "3"), ("b", "2")].into());
    let mut tip = CommitId::try_from_hex(chain.last().unwrap()).unwrap();
    for seed in 100..102 {
        tip = CommitId::try_from_hex(f.commit_on(&[tip], tree.clone(), seed)).unwrap();
    }
    let mut st = f.daemon.state.lock().unwrap();
    st.refs.insert("main".into(), (tip.hex(), 2));
    st.gets.clear();
    drop(st);
    f.jj(&f.dir.path().join("mount"), args);
    let st = f.daemon.state.lock().unwrap();
    st.gets.iter().filter(|g| chain.contains(g)).count()
}

/// Catches a settlement of landed commits that walks the history that the workspace held before:
/// with no old tip to stop at, it read 62 held commits for each fetch and follow.
#[test]
fn a_fetch_and_a_follow_into_a_fresh_workspace_read_no_held_history() {
    assert_eq!(
        held_reads_after_two_lands(&["motte", "fetch", "-b", "main"]),
        0
    );
    let follow = held_reads_after_two_lands(&["motte", "follow", "--json"]);
    assert!(
        follow <= 1,
        "{follow} reads: only the rebase of @ reads its old parent"
    );
}

#[test]
fn a_fresh_init_reads_the_history_for_its_shallow_roots_in_one_walk() {
    const LENGTH: u32 = 60;
    let walking = Fixture::with(FakeDaemon::full());
    init_over_a_chain(&walking, LENGTH);
    let serial = Fixture::with(FakeDaemon::full());
    serial
        .daemon
        .state
        .lock()
        .unwrap()
        .unsupported
        .insert("walk".into());
    init_over_a_chain(&serial, LENGTH);
    assert_eq!(
        walking.daemon.state.lock().unwrap().walk_limits.first(),
        Some(&1000)
    );
    let (with, without) = (walking.daemon.ops("get"), serial.daemon.ops("get"));
    assert!(
        with + u64::from(LENGTH) / 2 <= without,
        "init read {with} commits one at a time with the walk and {without} without it: the walk of the history is still serial"
    );
}

fn init_against_a_bad_walk(set: impl Fn(&mut common::State)) -> String {
    let f = Fixture::with(FakeDaemon::full());
    set(&mut f.daemon.state.lock().unwrap());
    let tree = f.tree(&files());
    let first = f.commit(tree.clone(), 1);
    let tip = f.commit_on(&[CommitId::try_from_hex(&first).unwrap()], tree.clone(), 2);
    f.daemon.state.lock().unwrap().base_tree = tree.hex();
    let mount = f.dir.path().join("mount");
    std::fs::create_dir(&mount).unwrap();
    for (name, body) in files() {
        std::fs::write(mount.join(name), body).unwrap();
    }
    let jj_root = f.dir.path().join("jjroot");
    let (ok, text) = f.jj_try(
        &mount,
        &[
            "motte",
            "init",
            "--sock",
            f.daemon.path().to_str().unwrap(),
            "--commit",
            &tip,
            "--jj-root",
            jj_root.to_str().unwrap(),
        ],
        &[],
    );
    assert!(!ok, "{text}");
    text
}

#[test]
fn a_walk_that_answers_another_history_or_a_commit_twice_fails_init() {
    let text = init_against_a_bad_walk(|st| st.walk_unrelated = true);
    assert!(text.contains("wrong walk"), "{text}");
    let text = init_against_a_bad_walk(|st| st.walk_repeats = true);
    assert!(text.contains("answered twice"), "{text}");
}

fn wide_reads(unsupported: bool, args: &[&str]) -> (u64, u64, String) {
    let f = Fixture::new();
    if unsupported {
        f.daemon
            .state
            .lock()
            .unwrap()
            .unsupported
            .insert("trees".into());
    }
    let owned: Vec<(String, String)> = (0..30)
        .map(|i| (format!("d{i}/f"), i.to_string()))
        .chain([("x/x/x/x/x/x/f".into(), "9".into())])
        .collect();
    let files: BTreeMap<&str, &str> = owned
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();
    let ws = f.workspace(&files, &NATIVE);
    let (gets, trees) = (f.daemon.ops("get"), f.daemon.ops("trees"));
    let mut full = vec!["file", args[0], "-r", &ws.commit, "--ignore-working-copy"];
    full.extend(&args[1..]);
    let out = f.jj(&ws.mount, &full);
    (
        f.daemon.ops("get") - gets,
        f.daemon.ops("trees") - trees,
        out,
    )
}

#[test]
fn a_full_walk_reads_the_trees_in_one_request() {
    let (gets, trees, out) = wide_reads(false, &["list"]);
    assert_eq!((trees, out.lines().count()), (1, 31));
    assert!(gets < 10, "the walk read {gets} objects one at a time");
}

#[test]
fn a_walk_of_a_daemon_without_trees_reads_one_at_a_time() {
    let (gets, trees, out) = wide_reads(true, &["list"]);
    assert_eq!((trees, out.lines().count()), (1, 31));
    assert!(gets >= 30, "the walk read only {gets} objects");
}

#[test]
fn a_read_of_one_path_does_not_ask_for_the_trees() {
    assert_eq!(wide_reads(false, &["show", "x/x/x/x/x/x/f"]).1, 0);
}

#[test]
fn walks_of_two_roots_ask_for_their_own_trees() {
    let f = Fixture::new();
    let tree = |tag: &str| {
        let owned: Vec<(String, String)> = (0..9)
            .map(|i| (format!("d{i}/f"), format!("{tag}{i}")))
            .collect();
        f.tree(
            &owned
                .iter()
                .map(|(k, v)| (k.as_str(), v.as_str()))
                .collect(),
        )
    };
    let (a, b) = (tree("a"), tree("b"));
    f.backend.object_store().flush_deferred().unwrap();
    let store: std::sync::Arc<dyn motte_jj::ctl::ObjectStore> =
        std::sync::Arc::new(motte_jj::ctl::CtlClient::new(f.daemon.path()));
    let dir = tempfile::tempdir().unwrap();
    let cold = motte_jj::backend::NativeBackend::new(store, dir.path(), true).unwrap();
    let read = |p: &jj_lib::repo_path::RepoPath, id: &jj_lib::backend::TreeId| {
        pollster::block_on(cold.read_tree(p, id)).unwrap()
    };
    let (ta, tb) = (
        read(jj_lib::repo_path::RepoPath::root(), &a),
        read(jj_lib::repo_path::RepoPath::root(), &b),
    );
    let kids = |t: &jj_lib::backend::Tree| {
        t.entries()
            .filter_map(|e| match e.value() {
                jj_lib::backend::TreeValue::Tree(id) => Some((e.name().to_owned(), id.clone())),
                _ => None,
            })
            .collect::<Vec<_>>()
    };
    for (name, id) in kids(&ta).into_iter().take(3) {
        read(&jj_lib::repo_path::RepoPath::root().join(&name), &id);
    }
    assert_eq!(f.daemon.ops("trees"), 1);
    for (name, id) in kids(&tb).into_iter().take(3) {
        read(&jj_lib::repo_path::RepoPath::root().join(&name), &id);
    }
    assert_eq!(f.daemon.ops("trees"), 2);
}

/// Sets `motte.pre-push` in the repo config to a script made of `body` and returns its marker
/// file, which the script fills when the body writes to `$MARK`.
fn hook(f: &Fixture, ws: &Workspace, body: &str) -> std::path::PathBuf {
    let mark = ws.mount.join("..").join("pre-push-mark");
    let script = ws.mount.join("hook.sh");
    std::fs::write(
        &script,
        format!("#!/bin/sh\nMARK='{}'\n{body}\n", mark.display()),
    )
    .unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    let key = r#"["hook.sh"]"#;
    f.jj(
        &ws.mount,
        &["config", "set", "--repo", "motte.pre-push", key],
    );
    mark
}

/// Catches a push that sends before the hook ran, a hook that gets arguments or the wrong
/// directory, and a failing hook that does not stop the push.
#[test]
fn a_pre_push_hook_runs_first_in_the_root_with_no_arguments_and_a_failure_sends_nothing() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = native(&f);
    bookmark(&f, &ws, "feature", "one");
    let mark = hook(&f, &ws, "echo \"$# $(pwd)\" > \"$MARK\"; exit 3");
    f.daemon.state.lock().unwrap().log.clear();
    let (_, text, outcome) = run(&f, &ws, &["motte", "push", "-b", "feature"]);
    assert_eq!(outcome, "refused", "{text}");
    assert!(text.contains("pre-push failed"), "{text}");
    let seen = std::fs::read_to_string(&mark).unwrap();
    let root = ws.mount.canonicalize().unwrap();
    assert_eq!(seen.trim(), format!("0 {}", root.display()));
    let log = ops(&f);
    assert!(
        !log.iter()
            .any(|o| o == "swapref" || o == "refs" || o == "has"),
        "a push went on after the hook failed: {log:?}"
    );
}

/// Catches a hook that is read once per workspace instead of from the repo that `-R` names, and
/// a push at another operation that a hook cannot judge.
#[test]
fn a_pre_push_hook_follows_the_named_repo_and_refuses_a_push_at_another_operation() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = native(&f);
    bookmark(&f, &ws, "feature", "one");
    let mark = hook(&f, &ws, "echo ran > \"$MARK\"");
    let root = ws.mount.to_str().unwrap();
    let (ok, text) = f.jj_try(
        f.dir.path(),
        &["-R", root, "--at-op", "@", "motte", "push", "-b", "feature"],
        &[],
    );
    assert!(!ok && text.contains("another operation"), "{text}");
    assert!(!mark.exists(), "the hook ran for a refused push");
    let (_, text, outcome) = run(&f, &ws, &["-R", root, "motte", "push", "-b", "feature"]);
    assert_eq!(outcome, "ok", "{text}");
    assert!(mark.exists(), "the hook of the named repo did not run");
}

/// Catches a configured hook whose program is missing that is skipped instead of refused.
#[test]
fn a_pre_push_hook_that_cannot_start_refuses_the_push() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = native(&f);
    bookmark(&f, &ws, "feature", "one");
    let key = r#"["missing-hook"]"#;
    f.jj(
        &ws.mount,
        &["config", "set", "--repo", "motte.pre-push", key],
    );
    let (_, text, outcome) = run(&f, &ws, &["motte", "push", "-b", "feature"]);
    assert_eq!(outcome, "refused", "{text}");
    assert!(text.contains("failed to start"), "{text}");
}

/// Catches a push span that lacks where the time of the push goes: the stages of a native push
/// and the counts that explain them.
#[test]
fn the_span_of_a_native_push_carries_its_stages_and_counts() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = native(&f);
    bookmark(&f, &ws, "feature", "one");
    let (url, posts) = collector();
    let env = [("OTEL_EXPORTER_OTLP_ENDPOINT", url.as_str())];
    let (ok, text) = f.jj_try(&ws.mount, &["motte", "push", "-b", "feature"], &env);
    assert!(ok, "{text}");
    let body = posts.recv().expect("no OTLP request");
    for name in [
        "workspace_us",
        "plan_us",
        "check_us",
        "swap_us",
        "record_us",
        "total_us",
        "commits",
        "has_calls",
    ] {
        assert!(
            body.windows(name.len()).any(|w| w == name.as_bytes()),
            "no {name} in the push span"
        );
    }
    let git_only = "copied_objects";
    assert!(
        !body
            .windows(git_only.len())
            .any(|w| w == git_only.as_bytes())
    );
}

/// Catches a push that counts the virtual root commit as new, when no commit that origin holds is
/// in the index to end the walk, and refuses the bookmark because the root has no description.
#[test]
fn a_native_push_of_a_bookmark_above_the_root_works_when_the_index_lacks_the_base() {
    let f = Fixture::with(FakeDaemon::full());
    let ws = native(&f);
    for args in [
        &["bookmark", "forget", "--include-remotes", "main"][..],
        &["new", "root()"],
        &["abandon", "--ignore-immutable", &ws.commit],
        &["op", "abandon", "..@-"],
    ] {
        f.jj(&ws.mount, args);
    }
    let commit = bookmark(&f, &ws, "feature", "one");
    let (_, text, outcome) = run(&f, &ws, &["motte", "push", "-b", "feature"]);
    assert_eq!(outcome, "ok", "{text}");
    // jj warns about the absent main@origin after the commit ID.
    assert_eq!(
        f.daemon.state.lock().unwrap().refs["feature"].0,
        commit[..40]
    );
}
