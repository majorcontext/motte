//! The crate against a fake daemon: batched blob puts, and the `jj` binary on a mount.

mod common;

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::path::Path;
use std::process::Command;
use std::sync::Arc;

use common::{FakeDaemon, Fixture, UNSET, write_tree};
use gix::objs::Kind;
use jj_lib::object_id::ObjectId as _;
use motte_jj::backend::NativeBackend;
use motte_jj::ctl::{Code, CtlClient, ObjectStore, hash_object};
use motte_jj::stores::{mirror, mirror_noting, put_ops};

fn blobs(n: usize) -> Vec<Vec<u8>> {
    (0..n).map(|i| format!("blob {i}\n").into_bytes()).collect()
}

#[test]
fn put_many_sends_one_request_and_skips_known_objects() {
    let d = FakeDaemon::start(true);
    let c = CtlClient::new(d.path());
    let data = blobs(100);
    let objs: Vec<_> = data.iter().map(|b| (Kind::Blob, b.as_slice())).collect();
    let ids = c.put_many(&objs).unwrap();
    for (id, b) in ids.iter().zip(&data) {
        assert_eq!(*id, hash_object(Kind::Blob, b));
    }
    assert_eq!((d.ops("putbatch"), d.ops("put")), (1, 0));
    assert_eq!(d.state.lock().unwrap().objects.len(), 100);
    c.put_many(&objs).unwrap();
    assert_eq!(d.ops("putbatch"), 1, "known objects are not sent again");
}

#[test]
fn put_many_falls_back_to_put_on_a_daemon_without_putbatch() {
    let d = FakeDaemon::start(false);
    let c = CtlClient::new(d.path());
    let data = blobs(5);
    let objs: Vec<_> = data.iter().map(|b| (Kind::Blob, b.as_slice())).collect();
    c.put_many(&objs).unwrap();
    assert_eq!((d.ops("putbatch"), d.ops("put")), (1, 5));
    let more = [(Kind::Blob, b"another".as_slice())];
    c.put_many(&more).unwrap();
    assert_eq!(d.ops("putbatch"), 1, "the missing op is remembered");
    assert_eq!(d.state.lock().unwrap().objects.len(), 6);
}

#[test]
fn get_rejects_bytes_that_do_not_hash_to_the_id() {
    let d = FakeDaemon::start(true);
    let id = hash_object(Kind::Blob, b"wanted");
    d.state
        .lock()
        .unwrap()
        .objects
        .insert(id.to_string(), ("blob".into(), b"other".to_vec()));
    assert!(CtlClient::new(d.path()).get(&id).is_err());
}

#[test]
fn jj_snapshots_the_dirty_set_and_new_writes_only_the_changed_files() {
    let f = Fixture::new();
    let a: BTreeMap<&str, &str> = [("a", "1"), ("b", "2"), ("c", "3"), ("d", "4")].into();
    let ta = f.tree(&a);
    let ca = f.commit(ta.clone(), 1);
    f.daemon.state.lock().unwrap().base_tree = ta.hex();
    let mount = f.dir.path().join("mount");
    let jj_root = f.dir.path().join("jjroot");
    std::fs::create_dir(&mount).unwrap();
    write_tree(&mount, &a);
    f.jj(
        &mount,
        &[
            "motte",
            "init",
            "--sock",
            f.daemon.path().to_str().unwrap(),
            "--commit",
            &ca,
            "--jj-root",
            jj_root.to_str().unwrap(),
        ],
    );
    assert!(
        std::fs::symlink_metadata(mount.join(".jj"))
            .unwrap()
            .is_symlink()
    );
    assert!(
        f.jj(&mount, &["st"])
            .contains("The working copy has no changes.")
    );

    std::fs::write(mount.join("b"), "two").unwrap();
    std::fs::write(mount.join("e"), "5").unwrap();
    std::fs::remove_file(mount.join("d")).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(120));
    f.daemon.state.lock().unwrap().entries.extend([
        serde_json::json!({"path": "b", "kind": "file"}),
        serde_json::json!({"path": "e", "kind": "file"}),
        serde_json::json!({"path": "d", "kind": "deleted"}),
    ]);
    let before = f.daemon.ops("putbatch") + f.daemon.ops("put");
    let st = f.jj(&mount, &["st"]);
    assert!(
        st.contains("M b") && st.contains("A e") && st.contains("D d"),
        "{st}"
    );
    assert!(f.daemon.ops("putbatch") + f.daemon.ops("put") > before);
    assert!(
        jj_root
            .join(".jj/working_copy/motte_wc_cache.json")
            .exists(),
        "the snapshot leaves its file cache"
    );
    f.jj(&mount, &["commit", "-m", "x"]);
    let out = f.jj(&mount, &["new", &ca]);
    assert!(
        out.contains("Added 1 files, modified 1 files, removed 1 files"),
        "{out}"
    );
    for (name, body) in &a {
        assert_eq!(&std::fs::read_to_string(mount.join(name)).unwrap(), body);
    }
    assert!(!mount.join("e").exists());
}

/// Runs `jj` in `cwd` against the fake daemon and returns its status and output.
fn jj_status(f: &Fixture, cwd: &Path, args: &[&str]) -> (bool, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_jj"))
        .args(args)
        .current_dir(cwd)
        .env("HOME", f.dir.path())
        .env("XDG_CONFIG_HOME", f.dir.path())
        .env("JJ_CONFIG", f.dir.path().join("none.toml"))
        .env("JJ_USER", "t")
        .env("JJ_EMAIL", "t@example.com")
        .env("MOTTE_VFS_SOCK", f.daemon.path())
        .env("MOTTE_BARRIER_CHECK_EVERY", "0")
        .output()
        .unwrap();
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    (out.status.success(), text)
}

#[test]
fn a_daemon_without_overlay_mode_is_refused_with_a_clear_message() {
    let f = Fixture::new();
    f.daemon.state.lock().unwrap().token.clear();
    let (ok, text) = jj_status(&f, f.dir.path(), &["motte", "dirty"]);
    assert!(
        !ok && text.contains("does not run in overlay mode"),
        "{text}"
    );
}

#[test]
fn a_state_file_with_unknown_fields_still_loads() {
    let f = Fixture::new();
    let a: BTreeMap<&str, &str> = [("a", "1")].into();
    let ta = f.tree(&a);
    let ca = f.commit(ta.clone(), 1);
    f.daemon.state.lock().unwrap().base_tree = ta.hex();
    let mount = f.dir.path().join("mount");
    let jj_root = f.dir.path().join("jjroot");
    std::fs::create_dir(&mount).unwrap();
    write_tree(&mount, &a);
    let sock = f.daemon.path().to_str().unwrap();
    let root = jj_root.to_str().unwrap();
    f.jj(
        &mount,
        &[
            "motte",
            "init",
            "--sock",
            sock,
            "--commit",
            &ca,
            "--jj-root",
            root,
        ],
    );
    let state = jj_root.join(".jj/working_copy/motte_wc.json");
    let mut doc: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&state).unwrap()).unwrap();
    doc["generation"] = 7.into();
    doc["rescan"] = serde_json::json!(["a"]);
    doc["unrebased"] = 3.into();
    doc["overlay"] = false.into();
    std::fs::write(&state, serde_json::to_vec(&doc).unwrap()).unwrap();
    assert!(
        f.jj(&mount, &["st"])
            .contains("The working copy has no changes.")
    );
}

/// Accepts OTLP/HTTP posts and sends (path, body) of each. The command exports after it exits, so a
/// test waits on the channel.
type Posts = std::sync::mpsc::Receiver<(String, Vec<u8>)>;

fn fake_collector() -> (String, Posts) {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", l.local_addr().unwrap());
    let (tx, got) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        for conn in l.incoming() {
            let Ok(mut conn) = conn else { return };
            let mut r = BufReader::new(conn.try_clone().unwrap());
            let mut line = String::new();
            r.read_line(&mut line).unwrap();
            let path = line.split(' ').nth(1).unwrap_or("").to_owned();
            let mut len = 0;
            loop {
                line.clear();
                r.read_line(&mut line).unwrap();
                if line.trim().is_empty() {
                    break;
                }
                if let Some(v) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                    len = v.trim().parse().unwrap();
                }
            }
            let mut body = vec![0; len];
            r.read_exact(&mut body).unwrap();
            tx.send((path, body)).unwrap();
            conn.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                .unwrap();
        }
    });
    (url, got)
}

#[test]
fn jj_sends_traceparent_and_exports_spans() {
    let f = Fixture::new();
    let a: BTreeMap<&str, &str> = [("a", "1")].into();
    let ta = f.tree(&a);
    let ca = f.commit(ta.clone(), 1);
    f.daemon.state.lock().unwrap().base_tree = ta.hex();
    let mount = f.dir.path().join("mount");
    std::fs::create_dir(&mount).unwrap();
    write_tree(&mount, &a);
    let sock = f.daemon.path().to_str().unwrap();
    let jj_root = f.dir.path().join("jjroot");
    f.jj(
        &mount,
        &[
            "motte",
            "init",
            "--sock",
            sock,
            "--commit",
            &ca,
            "--jj-root",
            jj_root.to_str().unwrap(),
        ],
    );

    let (url, got) = fake_collector();
    let trace_id = "0af7651916cd43dd8448eb211c80319c";
    let parent = format!("00-{trace_id}-b7ad6b7169203331-01");
    f.jj_env(
        &mount,
        &["st"],
        &[
            ("OTEL_EXPORTER_OTLP_ENDPOINT", &url),
            ("TRACEPARENT", &parent),
        ],
    );

    let tps = f.daemon.state.lock().unwrap().traceparents.clone();
    assert!(
        tps.iter()
            .any(|t| t.starts_with(&format!("00-{trace_id}-"))),
        "{tps:?}"
    );
    let (path, body) = got.recv().expect("no OTLP request");
    assert_eq!(path, "/v1/traces");
    for name in [&b"jj.command"[..], b"jj.snapshot"] {
        assert!(body.windows(name.len()).any(|w| w == name));
    }
}

#[test]
fn an_unfinished_snapshot_leaves_a_conflicted_working_copy_to_the_next_snapshot() {
    let f = Fixture::new();
    let a: BTreeMap<&str, &str> = [("b", "2\n"), ("c", "0\n"), ("p", "p\n")].into();
    let ta = f.tree(&a);
    let ca = f.commit(ta.clone(), 1);
    f.daemon.state.lock().unwrap().base_tree = ta.hex();
    let mount = f.dir.path().join("mount");
    let jj_root = f.dir.path().join("jjroot");
    std::fs::create_dir(&mount).unwrap();
    write_tree(&mount, &a);
    let sock = f.daemon.path().to_str().unwrap();
    let root = jj_root.to_str().unwrap();
    f.jj(
        &mount,
        &[
            "motte",
            "init",
            "--sock",
            sock,
            "--commit",
            &ca,
            "--jj-root",
            root,
        ],
    );
    let set = |e: Vec<serde_json::Value>| f.daemon.state.lock().unwrap().entries = e;
    for side in ["left", "right"] {
        f.jj(&mount, &["new", &ca]);
        std::fs::write(mount.join("c"), format!("{side}\n")).unwrap();
        set(vec![serde_json::json!({"path": "c", "kind": "file"})]);
        f.jj(&mount, &["commit", "-m", side]);
    }
    f.jj(
        &mount,
        &[
            "new",
            "description(substring:left)",
            "description(substring:right)",
        ],
    );

    // An unfinished snapshot resolves `c` and deletes `p`; the working copy keeps the conflicted tree.
    std::fs::write(mount.join("c"), "resolved\n").unwrap();
    std::fs::remove_file(mount.join("p")).unwrap();
    set(vec![
        serde_json::json!({"path": "c", "kind": "file"}),
        serde_json::json!({"path": "p", "kind": "deleted"}),
    ]);
    f.jj(&mount, &["--no-integrate-operation", "st"]);
    let st = f.jj(&mount, &["st"]);
    assert!(st.contains("D p"), "{st}");
}

/// A workspace on `{a, b, c}` whose view modifies `b`, adds `e` and deletes `c`, as the daemon
/// reports them in `changes`.
fn changed_workspace(f: &Fixture) -> (std::path::PathBuf, String) {
    let a: BTreeMap<&str, &str> = [("a", "1\n"), ("b", "2\n"), ("c", "3\n")].into();
    let ta = f.tree(&a);
    let ca = f.commit(ta.clone(), 1);
    f.daemon.state.lock().unwrap().base_tree = ta.hex();
    let mount = f.dir.path().join("mount");
    let jj_root = f.dir.path().join("jjroot");
    std::fs::create_dir(&mount).unwrap();
    write_tree(&mount, &a);
    let sock = f.daemon.path().to_str().unwrap();
    let root = jj_root.to_str().unwrap();
    let init = [
        "motte",
        "init",
        "--sock",
        sock,
        "--commit",
        &ca,
        "--jj-root",
        root,
    ];
    f.jj(&mount, &init);
    std::fs::write(mount.join("b"), "two\n").unwrap();
    std::fs::write(mount.join("e"), "5\n").unwrap();
    std::fs::remove_file(mount.join("c")).unwrap();
    let sha = |s: &str| hash_object(Kind::Blob, s.as_bytes()).to_string();
    f.daemon.state.lock().unwrap().changes = vec![
        serde_json::json!({"path": "b", "status": "modified", "old_sha": sha("2\n"), "old_mode": 0o100644, "new_sha": sha("two\n"), "new_mode": 0o100644, "size": 4}),
        serde_json::json!({"path": "c", "status": "deleted", "old_sha": sha("3\n"), "old_mode": 0o100644}),
        serde_json::json!({"path": "e", "status": "added", "new_sha": sha("5\n"), "new_mode": 0o100644, "size": 2}),
    ];
    (mount, ca)
}

/// Runs the changes command as harness does: the argv of the repo config and the request in the
/// environment.
fn changes(f: &Fixture, mount: &Path, scope: &str, base: &str, cap: &str) -> serde_json::Value {
    let env = [
        ("HARNESS_CHANGES_SCOPE", scope),
        ("HARNESS_CHANGES_BASE", base),
        ("HARNESS_CHANGES_PATCH_BYTES", cap),
    ];
    let out = f.jj_env(mount, &["motte", "changes", "--json"], &env);
    serde_json::from_str(out.lines().next().unwrap_or_default())
        .unwrap_or_else(|e| panic!("{e}: {out}"))
}

#[test]
fn changes_diffs_the_daemon_view_without_a_snapshot_or_an_operation() {
    let f = Fixture::new();
    let (mount, ca) = changed_workspace(&f);
    let repo = f.dir.path().join("jjroot/.jj/repo");
    let ops = || {
        std::fs::read_dir(repo.join("op_store/operations"))
            .unwrap()
            .count()
    };
    let (ops_before, writes_before) = (ops(), f.daemon.ops("put") + f.daemon.ops("putbatch"));

    let got = changes(&f, &mount, "uncommitted", &ca, "");
    let want_files = serde_json::json!([
        {"path": "b", "status": "modified", "additions": 1, "deletions": 1, "binary": false, "large": false},
        {"path": "c", "status": "deleted", "additions": 0, "deletions": 1, "binary": false, "large": false},
        {"path": "e", "status": "added", "additions": 1, "deletions": 0, "binary": false, "large": false},
    ]);
    let want_patch = "diff --git a/b b/b\nindex 0cfbf08..f719efd 100644\n--- a/b\n+++ b/b\n@@ -1 +1 @@\n-2\n+two\n\
        diff --git a/c b/c\ndeleted file mode 100644\nindex 00750ed..0000000\n--- a/c\n+++ /dev/null\n@@ -1 +0,0 @@\n-3\n\
        diff --git a/e b/e\nnew file mode 100644\nindex 0000000..7ed6ff8\n--- /dev/null\n+++ b/e\n@@ -0,0 +1 @@\n+5\n";
    assert_eq!(got["files"], want_files, "{got}");
    assert_eq!(got["patch"], want_patch, "{got}");
    assert_eq!(
        (&got["engine"], &got["truncated"]),
        (&"jj".into(), &false.into())
    );

    let branch = changes(&f, &mount, "branch", &ca, "");
    assert_eq!(branch["files"], want_files);
    assert_eq!(
        (
            ops(),
            f.daemon.ops("put") + f.daemon.ops("putbatch"),
            f.daemon.ops("snapshot")
        ),
        (ops_before, writes_before, 0)
    );
}

#[test]
fn changes_cuts_the_patch_at_the_cap_and_keeps_every_file() {
    let f = Fixture::new();
    let (mount, _) = changed_workspace(&f);
    let got = changes(&f, &mount, "uncommitted", "", "100");
    assert_eq!(got["files"].as_array().unwrap().len(), 3);
    assert_eq!(
        got["patch"],
        "diff --git a/b b/b\nindex 0cfbf08..f719efd 100644\n--- a/b\n+++ b/b\n@@ -1 +1 @@\n-2\n+two\n"
    );
    assert_eq!(got["truncated"], true);
}

fn paths(got: &serde_json::Value) -> Vec<&str> {
    got["files"]
        .as_array()
        .unwrap()
        .iter()
        .map(|f| f["path"].as_str().unwrap())
        .collect()
}

#[test]
fn changes_leaves_out_a_new_file_that_jj_would_not_track() {
    let f = Fixture::new();
    let (mount, _) = changed_workspace(&f);
    std::fs::write(mount.join(".gitignore"), "node_modules/\n").unwrap();
    std::fs::create_dir(mount.join("node_modules")).unwrap();
    std::fs::write(mount.join("node_modules/x.js"), "x\n").unwrap();
    f.daemon.state.lock().unwrap().changes.extend([
        serde_json::json!({"path": ".gitignore", "status": "added", "new_mode": 0o100644, "size": 14}),
        serde_json::json!({"path": "node_modules/x.js", "status": "added", "new_mode": 0o100644, "size": 2}),
    ]);
    let got = changes(&f, &mount, "uncommitted", "", "");
    assert_eq!(paths(&got), [".gitignore", "b", "c", "e"], "{got}");
}

#[test]
fn changes_takes_the_old_side_from_the_target_when_it_differs_from_the_mount_base() {
    let f = Fixture::new();
    let (mount, ca) = changed_workspace(&f);
    f.daemon.state.lock().unwrap().entries = vec![
        serde_json::json!({"path": "b", "kind": "file"}),
        serde_json::json!({"path": "e", "kind": "file"}),
        serde_json::json!({"path": "c", "kind": "deleted"}),
    ];
    f.jj(&mount, &["commit", "-m", "x"]);
    std::fs::write(mount.join("b"), "three\n").unwrap();
    let sha = |s: &str| hash_object(Kind::Blob, s.as_bytes()).to_string();
    let committed = f.jj(
        &mount,
        &["log", "-r", "@-", "--no-graph", "-T", "commit_id"],
    );
    let mut st = f.daemon.state.lock().unwrap();
    let raw = st.objects[&committed[..40]].1.clone();
    st.base_tree = String::from_utf8(raw[5..45].to_vec()).unwrap();
    st.entries = vec![serde_json::json!({"path": "b", "kind": "file"})];
    drop(st);
    f.daemon.state.lock().unwrap().changes = vec![
        serde_json::json!({"path": "b", "status": "modified", "old_sha": sha("two\n"), "old_mode": 0o100644, "old_size": 4, "new_sha": sha("three\n"), "new_mode": 0o100644, "size": 6}),
    ];
    let branch = changes(&f, &mount, "branch", &ca, "");
    assert_eq!(paths(&branch), ["b", "c", "e"], "{branch}");
    assert!(
        branch["patch"].as_str().unwrap().contains("-2\n+three\n"),
        "{branch}"
    );
    let uncommitted = changes(&f, &mount, "uncommitted", "", "");
    assert_eq!(paths(&uncommitted), ["b"], "{uncommitted}");
    assert!(
        uncommitted["patch"]
            .as_str()
            .unwrap()
            .contains("-two\n+three\n"),
        "{uncommitted}"
    );
}

#[test]
fn changes_keeps_a_file_the_working_copy_tracks_when_an_ignore_rule_matches_it() {
    let f = Fixture::new();
    let (mount, _) = changed_workspace(&f);
    f.daemon.state.lock().unwrap().entries = vec![
        serde_json::json!({"path": "b", "kind": "file"}),
        serde_json::json!({"path": "e", "kind": "file"}),
        serde_json::json!({"path": "c", "kind": "deleted"}),
    ];
    f.jj(&mount, &["st"]);
    std::fs::write(mount.join(".gitignore"), "e\n").unwrap();
    let mut st = f.daemon.state.lock().unwrap();
    st.changes.push(serde_json::json!({"path": ".gitignore", "status": "added", "new_mode": 0o100644, "size": 2}));
    drop(st);
    let got = changes(&f, &mount, "uncommitted", "", "");
    assert_eq!(paths(&got), [".gitignore", "b", "c", "e"], "{got}");
}

#[test]
fn changes_applies_the_new_file_rules_where_the_working_copy_holds_a_directory() {
    let f = Fixture::new();
    let (mount, _) = changed_workspace(&f);
    std::fs::create_dir(mount.join("d")).unwrap();
    std::fs::write(mount.join("d/x"), "x\n").unwrap();
    f.daemon.state.lock().unwrap().entries =
        vec![serde_json::json!({"path": "d/x", "kind": "file"})];
    f.jj(&mount, &["st"]);
    std::fs::remove_dir_all(mount.join("d")).unwrap();
    std::fs::write(mount.join("d"), "now a file\n").unwrap();
    std::fs::write(mount.join(".gitignore"), "d\n").unwrap();
    let mut st = f.daemon.state.lock().unwrap();
    st.changes.extend([
        serde_json::json!({"path": ".gitignore", "status": "added", "new_mode": 0o100644, "size": 2}),
        serde_json::json!({"path": "d", "status": "added", "new_mode": 0o100644, "size": 11}),
    ]);
    drop(st);
    let got = changes(&f, &mount, "uncommitted", "", "");
    assert_eq!(paths(&got), [".gitignore", "b", "c", "e"], "{got}");
}

#[test]
fn changes_leaves_out_a_large_file_the_daemon_did_not_hash_when_it_equals_the_target() {
    let f = Fixture::new();
    let big = "x".repeat(3 << 20);
    let t = f.tree(&[("big", big.as_str())].into());
    let c = f.commit(t.clone(), 1);
    f.daemon.state.lock().unwrap().base_tree = t.hex();
    let mount = f.dir.path().join("mount");
    let jj_root = f.dir.path().join("jjroot");
    std::fs::create_dir(&mount).unwrap();
    std::fs::write(mount.join("big"), &big).unwrap();
    let sock = f.daemon.path().to_str().unwrap();
    let root = jj_root.to_str().unwrap();
    f.jj(
        &mount,
        &[
            "motte",
            "init",
            "--sock",
            sock,
            "--commit",
            &c,
            "--jj-root",
            root,
        ],
    );
    let sha = hash_object(Kind::Blob, big.as_bytes()).to_string();
    f.daemon.state.lock().unwrap().changes = vec![
        serde_json::json!({"path": "big", "status": "modified", "old_sha": sha, "old_mode": 0o100644, "old_size": big.len(), "new_mode": 0o100644, "size": big.len()}),
    ];
    let got = changes(&f, &mount, "uncommitted", "", "");
    assert_eq!(got["files"], serde_json::json!([]), "{got}");
}

/// The read commands of the harness jj engine, with the global arguments that it passes.
#[test]
fn harness_reads_run_at_an_operation_without_a_snapshot() {
    let f = Fixture::new();
    let (mount, _) = changed_workspace(&f);
    let repo = f.dir.path().join("jjroot/.jj/repo");
    let op = std::fs::read_dir(repo.join("op_heads/heads"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    let at = format!("--at-operation={}", op.file_name().to_string_lossy());
    let m = mount.to_str().unwrap();
    let global = [
        "--ignore-working-copy",
        "-R",
        m,
        &at,
        "--no-pager",
        "--color=never",
        "--quiet",
        "--config=ui.paginate=never",
        "--config=ui.color=never",
        "--config=ui.progress=false",
    ];
    let config = r#"name ++ " " ++ json(value) ++ "\n""#;
    let reads: [&[&str]; 7] = [
        &["log", "-r", "parents(@)", "--no-graph", "-T", "commit_id"],
        &[
            "log",
            "-r",
            "latest(fork_point(parents(@) | trunk()))",
            "--no-graph",
            "-T",
            "commit_id",
        ],
        &[
            "config",
            "list",
            "--repo",
            "harness.changes-command",
            "-T",
            config,
        ],
        &["file", "list", "-r", "@"],
        &["op", "log", "--limit", "1", "--no-graph"],
        &["bookmark", "list"],
        &["diff", "--summary", "-r", "@"],
    ];
    let before = std::fs::read_dir(repo.join("op_store/operations"))
        .unwrap()
        .count();
    let mut out = vec![];
    for r in reads {
        out.push(f.jj(&mount, &[&global[..], r].concat()));
    }
    assert!(
        out[2].contains(r#"harness.changes-command ["jj","motte","changes","--json"]"#),
        "{}",
        out[2]
    );
    assert!(repo.join("config-id").exists() || !repo.join("config.toml").exists());
    let after = std::fs::read_dir(repo.join("op_store/operations"))
        .unwrap()
        .count();
    assert_eq!((after, f.daemon.ops("snapshot")), (before, 0));
}

#[test]
fn changes_lists_a_file_that_grew_past_the_large_limit_from_its_target_bytes() {
    let f = Fixture::new();
    let big = "x".repeat((2 << 20) + 1);
    let t = f.tree(&[("big", big.as_str())].into());
    let c = f.commit(t.clone(), 1);
    f.daemon.state.lock().unwrap().base_tree = t.hex();
    let mount = f.dir.path().join("mount");
    let jj_root = f.dir.path().join("jjroot");
    std::fs::create_dir(&mount).unwrap();
    std::fs::write(mount.join("big"), &big).unwrap();
    let sock = f.daemon.path().to_str().unwrap();
    let root = jj_root.to_str().unwrap();
    f.jj(
        &mount,
        &[
            "motte",
            "init",
            "--sock",
            sock,
            "--commit",
            &c,
            "--jj-root",
            root,
        ],
    );
    std::fs::write(mount.join("big"), format!("{big}tail")).unwrap();
    let sha = hash_object(Kind::Blob, big.as_bytes()).to_string();
    f.daemon.state.lock().unwrap().changes = vec![
        serde_json::json!({"path": "big", "status": "modified", "old_sha": sha, "old_mode": 0o100644, "old_size": big.len(), "new_mode": 0o100644, "size": 2}),
    ];
    let got = changes(&f, &mount, "uncommitted", "", "");
    assert_eq!(got["files"][0]["path"], "big", "{got}");
    assert_eq!(got["files"][0]["large"], true, "{got}");
}

#[test]
fn the_objects_of_an_upload_go_up_at_once() {
    let d = FakeDaemon::full();
    d.state.lock().unwrap().hold_putops = 4;
    let c = CtlClient::new(d.path());
    let repo = tempfile::tempdir().unwrap();
    for kind in ["views", "operations"] {
        std::fs::create_dir_all(repo.path().join("op_store").join(kind)).unwrap();
        for name in ["a1", "b2"] {
            std::fs::write(repo.path().join("op_store").join(kind).join(name), b"x").unwrap();
        }
    }
    let pending = [
        ("a1".to_owned(), "a1".to_owned()),
        ("b2".to_owned(), "b2".to_owned()),
    ];
    put_ops(&c, repo.path(), &pending, None).unwrap();
    assert_eq!(d.state.lock().unwrap().putops_peak, 4);
}

#[test]
fn a_tree_and_its_commit_go_up_in_one_batch_at_the_flush() {
    let f = Fixture::new();
    let before = f.daemon.ops("put") + f.daemon.ops("putbatch");
    let a: BTreeMap<&str, &str> = [("a", "1"), ("b", "2")].into();
    let tree = f.tree(&a);
    f.commit(tree, 1);
    let after = f.daemon.ops("put") + f.daemon.ops("putbatch");
    assert_eq!(
        after - before,
        2,
        "one batch for the tree, one for the commit"
    );
}

#[test]
fn a_step_runs_only_after_the_send_of_its_own_batch() {
    use motte_jj::ctl::ObjectStore as _;
    use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
    let d = FakeDaemon::full();
    d.state.lock().unwrap().delay_putbatch_ms = 300;
    let c = std::sync::Arc::new(CtlClient::new(d.path()));
    c.put_deferred(gix::objs::Kind::Blob, b"x").unwrap();
    let flushing = {
        let c = c.clone();
        std::thread::spawn(move || c.flush_deferred().unwrap())
    };
    while d.ops("putbatch") == 0 {
        std::thread::yield_now();
    }
    c.put_deferred(gix::objs::Kind::Blob, b"y").unwrap();
    let ran = std::sync::Arc::new(AtomicBool::new(false));
    let flag = ran.clone();
    c.after_flush(move || flag.store(true, SeqCst)).unwrap();
    flushing.join().unwrap();
    assert!(!ran.load(SeqCst), "the first send does not hold the blob y");
    c.flush_deferred().unwrap();
    assert!(ran.load(SeqCst));
}

#[test]
fn a_step_does_not_run_after_a_failed_send_and_runs_after_the_retry() {
    use motte_jj::ctl::ObjectStore as _;
    use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
    let d = FakeDaemon::full();
    d.state
        .lock()
        .unwrap()
        .failing
        .insert("putbatch".into(), "internal".into());
    let c = CtlClient::new(d.path());
    c.put_deferred(gix::objs::Kind::Blob, b"x").unwrap();
    let ran = std::sync::Arc::new(AtomicBool::new(false));
    let flag = ran.clone();
    c.after_flush(move || flag.store(true, SeqCst)).unwrap();
    assert!(c.flush_deferred().is_err());
    assert!(!ran.load(SeqCst));
    d.state.lock().unwrap().failing.clear();
    c.flush_deferred().unwrap();
    assert!(ran.load(SeqCst));
}

#[test]
fn a_swap_flag_that_an_earlier_try_set_survives_a_conflict_and_a_spent_budget() {
    let d = FakeDaemon::start(true);
    d.state.lock().unwrap().fail_swap = Some("vcs_generation_conflict".into());
    let c = CtlClient::new(d.path());
    let sent = std::sync::atomic::AtomicBool::new(true);
    let deadline = std::time::Instant::now() + std::time::Duration::from_millis(150);
    let swap = mirror_noting(&c, (0, vec![]), &[], &["head".to_owned()], deadline, &sent);
    assert!(swap.is_err());
    assert!(sent.load(std::sync::atomic::Ordering::SeqCst));
}

#[test]
fn a_worker_past_its_deadline_makes_no_daemon_call() {
    let d = FakeDaemon::start(true);
    let c = CtlClient::new(d.path());
    let repo = tempfile::tempdir().unwrap();
    for kind in ["views", "operations"] {
        std::fs::create_dir_all(repo.path().join("op_store").join(kind)).unwrap();
        std::fs::write(repo.path().join("op_store").join(kind).join("x"), b"x").unwrap();
    }
    let late = std::time::Instant::now();
    let pending = [("x".to_owned(), "x".to_owned())];
    let puts = put_ops(&c, repo.path(), &pending, Some(late));
    let swap = mirror(&c, (1, vec![]), &[], &["head".to_owned()], late);
    let calls = (d.ops("putop"), d.ops("opheads"));
    let spent = |e: Option<motte_jj::ctl::StoreError>| {
        e.is_some_and(|e| e.to_string().contains("budget ran out"))
    };
    assert!(spent(puts.err()) && spent(swap.err()) && calls == (0, 0));
}

#[test]
fn refs_create_read_list_swap_and_delete_through_the_daemon() {
    use motte_jj::ctl::{Code, RefInfo, RefSwap};
    let d = FakeDaemon::start(true);
    let c = CtlClient::new(d.path());
    let (a, b) = ("a".repeat(40), "b".repeat(40));
    let at = |n: &str, commit: &str, generation| RefInfo {
        name: n.to_owned(),
        commit: commit.to_owned(),
        generation,
    };
    let RefSwap::Swapped(Some(main)) = c.swap_ref("heads/main", 0, &a, false).unwrap() else {
        panic!("create lost");
    };
    assert_eq!(main, at("heads/main", &a, 1));
    assert_eq!(c.get_ref("heads/main").unwrap(), main);
    assert_eq!(c.refs().unwrap(), std::slice::from_ref(&main));
    let absent = c.get_ref("heads/none").unwrap_err().to_string();
    assert!(absent.contains("vcs_not_found"), "{absent}");
    assert_eq!(
        c.swap_ref("heads/main", 7, &b, false).unwrap(),
        RefSwap::Conflict(Some(main.clone()))
    );
    assert_eq!(
        c.swap_ref("heads/new", 3, &b, false).unwrap(),
        RefSwap::Conflict(None)
    );
    let swapped = c.swap_ref("heads/main", 1, &b, false).unwrap();
    assert_eq!(swapped, RefSwap::Swapped(Some(at("heads/main", &b, 2))));
    assert_eq!(
        c.swap_ref("heads/main", 1, "", true).unwrap(),
        RefSwap::Conflict(Some(at("heads/main", &b, 2)))
    );
    assert_eq!(
        c.swap_ref("heads/main", 2, "", true).unwrap(),
        RefSwap::Swapped(None)
    );
    assert!(c.refs().unwrap().is_empty());
    d.state
        .lock()
        .unwrap()
        .failing
        .insert("swapref".into(), "vcs_claim_lost".into());
    let lost = c.swap_ref("heads/new", 0, &b, false);
    assert!(matches!(lost, Err(e) if e.is(&Code::ClaimLost)));

    d.state
        .lock()
        .unwrap()
        .failing
        .insert("swapref".into(), "vcs_home_elsewhere".into());
    let elsewhere = c.swap_ref("heads/new", 0, &b, false);
    assert!(
        matches!(&elsewhere, Err(e) if e.is(&Code::Other("vcs_home_elsewhere".into()))),
        "{elsewhere:?}"
    );
}

#[test]
fn init_names_the_origin_branch_as_a_bookmark_a_tracked_remote_bookmark_and_trunk() {
    for branch in [
        Some("main"),
        Some("release/1"),
        Some("feature/quote\"name"),
        Some("a\u{a0}b\u{3000}c"),
        None,
    ] {
        let f = Fixture::new();
        let a: BTreeMap<&str, &str> = [("a", "1")].into();
        let ta = f.tree(&a);
        let ca = f.commit(ta.clone(), 1);
        f.daemon.state.lock().unwrap().base_tree = ta.hex();
        let mount = f.dir.path().join("mount");
        let jj_root = f.dir.path().join("jjroot");
        std::fs::create_dir(&mount).unwrap();
        write_tree(&mount, &a);
        let mut args = vec![
            "motte",
            "init",
            "--sock",
            f.daemon.path().to_str().unwrap(),
            "--commit",
            &ca,
            "--jj-root",
            jj_root.to_str().unwrap(),
        ];
        args.extend(branch.into_iter().flat_map(|b| ["--origin-branch", b]));
        f.jj(&mount, &args);
        let template = r#"separate("@", stringify(name), remote) ++ if(tracked, " tracked") ++ " " ++ normal_target.commit_id() ++ "\n""#;
        let list = f.jj(
            &mount,
            &["bookmark", "list", "--all-remotes", "-T", template],
        );
        let want = branch.map_or(String::new(), |b| {
            format!("{b} {ca}\n{b}@origin tracked {ca}\n")
        });
        assert_eq!(list, want);
        if branch.is_some() {
            let trunk = f.jj(
                &mount,
                &["log", "--no-graph", "-r", "trunk()", "-T", "commit_id"],
            );
            assert_eq!(trunk, ca);
        }
    }
}

fn shallow_backend(dir: &Path) -> NativeBackend {
    let d = FakeDaemon::start(true);
    let store: Arc<dyn ObjectStore> = Arc::new(CtlClient::new(d.path()));
    NativeBackend::new(store, dir, true).unwrap()
}

fn shallow_ids(range: std::ops::Range<u8>) -> Vec<jj_lib::backend::CommitId> {
    range
        .map(|i| jj_lib::backend::CommitId::from_bytes(&[i; 20]))
        .collect()
}

fn shallow_lines(dir: &Path) -> usize {
    std::fs::read_to_string(dir.join("shallow"))
        .unwrap()
        .lines()
        .count()
}

#[test]
fn concurrent_backends_add_shallow_roots_without_losing_any() {
    let dir = tempfile::tempdir().unwrap();
    let a = shallow_backend(dir.path());
    let b = shallow_backend(dir.path());
    std::thread::scope(|s| {
        s.spawn(|| (0..30u8).for_each(|i| a.add_shallow(&shallow_ids(i..i + 1)).unwrap()));
        s.spawn(|| (100..130u8).for_each(|i| b.add_shallow(&shallow_ids(i..i + 1)).unwrap()));
    });
    assert_eq!(shallow_lines(dir.path()), 60);
}

#[test]
fn failed_shallow_publish_keeps_the_file_and_the_memory_set() {
    use std::os::unix::fs::PermissionsExt as _;
    let dir = tempfile::tempdir().unwrap();
    let a = shallow_backend(dir.path());
    a.add_shallow(&shallow_ids(1..3)).unwrap();
    let before = std::fs::read(dir.path().join("shallow")).unwrap();
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o555)).unwrap();
    let probe = std::fs::File::create(dir.path().join("probe"));
    let result = a.add_shallow(&shallow_ids(5..6));
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o755)).unwrap();
    if probe.is_ok() {
        return;
    }
    assert!(result.is_err());
    assert_eq!(std::fs::read(dir.path().join("shallow")).unwrap(), before);
}

/// A blob over 16 MiB, which `get` refuses, must read through `readblob` in chunks and come back byte for
/// byte, and a daemon that sends other bytes under its name must fail the read at the end.
#[test]
fn read_file_streams_a_blob_over_the_get_limit_and_checks_its_hash() {
    use futures::AsyncReadExt as _;
    use jj_lib::backend::Backend as _;
    use jj_lib::repo_path::RepoPath;
    let d = FakeDaemon::start(true);
    let dir = tempfile::tempdir().unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(CtlClient::new(d.path()));
    let backend = NativeBackend::new(store, dir.path(), true).unwrap();
    let big = vec![b'x'; (motte_jj::ctl::MAX_OBJECT_BYTES + 1) as usize];
    let id = hash_object(Kind::Blob, &big);
    let id_file = jj_lib::backend::FileId::new(id.as_bytes().to_vec());
    let read = |backend: &NativeBackend| {
        let mut out = vec![];
        let mut r = pollster::block_on(backend.read_file(RepoPath::root(), &id_file)).unwrap();
        pollster::block_on(r.read_to_end(&mut out)).map(|_| out)
    };
    let mut other = big.clone();
    other[7] = b'y';
    d.state
        .lock()
        .unwrap()
        .objects
        .insert(id.to_string(), ("blob".into(), other));
    assert!(
        read(&backend).is_err(),
        "bytes of another blob were accepted"
    );
    d.state
        .lock()
        .unwrap()
        .objects
        .insert(id.to_string(), ("blob".into(), big.clone()));
    assert_eq!(read(&backend).unwrap(), big);
}

#[test]
fn rebind_raises_the_epoch_and_a_lower_one_is_refused_as_claim_lost() {
    let d = FakeDaemon::full();
    let client = CtlClient::new(d.path());
    assert_eq!(client.rebind(3, None).unwrap(), 3);
    assert_eq!(client.rebind(3, None).unwrap(), 3);
    assert!(client.rebind(2, None).unwrap_err().is(&Code::ClaimLost));
}

#[test]
fn rebind_sends_the_grant_of_a_file_without_its_line_end() {
    let f = Fixture::new();
    let ws = f.workspace(&[("a", "a\n")].into(), &[]);
    let file = f.dir.path().join("grant");
    std::fs::write(&file, "mg1.a.b\n").unwrap();
    let path = file.to_str().unwrap();
    f.jj(&ws.mount, &["motte", "rebind", "--epoch", "2"]);
    assert_eq!(f.daemon.state.lock().unwrap().rebind_grant, None);
    f.jj(
        &ws.mount,
        &["motte", "rebind", "--epoch", "3", "--grant-file", path],
    );
    std::fs::write(&file, "\n").unwrap();
    let empty = ["motte", "rebind", "--epoch", "4", "--grant-file", path];
    assert!(!f.jj_try(&ws.mount, &empty, &[]).0);
    let state = f.daemon.state.lock().unwrap();
    assert_eq!(state.rebind_grant.as_deref(), Some("mg1.a.b"));
    assert_eq!(state.epoch, 3);
}

#[test]
fn write_file_stores_a_blob_over_the_object_limit_and_starts_again_after_a_lost_connection() {
    use jj_lib::backend::Backend as _;
    use jj_lib::repo_path::RepoPath;
    let d = FakeDaemon::start(true);
    let dir = tempfile::tempdir().unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(CtlClient::new(d.path()));
    let backend = NativeBackend::new(store, dir.path(), true).unwrap();
    let big = vec![b'x'; (motte_jj::ctl::MAX_OBJECT_BYTES + 1) as usize];
    d.state.lock().unwrap().lose_answer_of = Some("blobappend".into());
    let id = pollster::block_on(backend.write_file(RepoPath::root(), &mut &big[..])).unwrap();
    let want = hash_object(Kind::Blob, &big);
    assert_eq!(id.as_bytes(), want.as_bytes());
    assert_eq!(d.state.lock().unwrap().objects[&want.to_string()].1, big);
}

#[test]
fn a_conflict_with_a_file_over_16_mib_is_refused_and_a_small_one_is_not() {
    use jj_lib::backend::{CopyId, FileId, TreeValue};
    use jj_lib::merge::Merge;
    use jj_lib::repo_path::RepoPath;
    let d = FakeDaemon::start(true);
    let dir = tempfile::tempdir().unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(CtlClient::new(d.path()));
    let backend = NativeBackend::new(store, dir.path(), true).unwrap();
    let side = |data: &[u8]| {
        let id = hash_object(Kind::Blob, data);
        d.state
            .lock()
            .unwrap()
            .objects
            .insert(id.to_string(), ("blob".into(), data.to_vec()));
        Some(TreeValue::File {
            id: FileId::new(id.as_bytes().to_vec()),
            executable: false,
            copy_id: CopyId::placeholder(),
        })
    };
    let big = vec![b'x'; (motte_jj::ctl::MAX_OBJECT_BYTES + 1) as usize];
    let conflict = |data: &[u8]| Merge::from_vec(vec![side(b"a"), side(b"b"), side(data)]);
    assert!(
        backend
            .refuse_large_conflict(RepoPath::root(), &conflict(b"c"))
            .is_ok()
    );
    assert!(
        backend
            .refuse_large_conflict(RepoPath::root(), &conflict(&big))
            .is_err()
    );
}

#[test]
fn put_blob_file_refuses_a_file_that_grew_past_its_size() {
    use std::io::Write as _;
    let d = FakeDaemon::start(true);
    let mut file = tempfile::tempfile().unwrap();
    file.write_all(&[b'x'; 100]).unwrap();
    let err = CtlClient::new(d.path())
        .put_blob_file(50, &mut file)
        .unwrap_err();
    assert!(err.to_string().contains("grew"), "{err}");
}

/// Catches an upload that sends its next chunk after the command has ended: the daemon holds the
/// answer of the first chunk while the command finishes, and no request may follow it.
#[test]
fn a_command_that_ends_during_an_upload_sends_no_further_request() {
    use std::io::Write as _;
    let d = FakeDaemon::start(true);
    let (ctx, _guard) = motte_jj::context::begin();
    let c = CtlClient::new(d.path());
    let mut file = tempfile::tempfile().unwrap();
    file.write_all(&vec![b'x'; 20 << 20]).unwrap();
    d.state.lock().unwrap().hold_blobappend = true;
    let up = std::thread::spawn(move || c.put_blob_file(20 << 20, &mut file));
    while d.ops("blobappend") == 0 {
        std::thread::yield_now();
    }
    ctx.finish().unwrap();
    d.state.lock().unwrap().hold_blobappend = false;
    assert!(up.join().unwrap().is_err());
    assert_eq!((d.ops("blobappend"), d.ops("blobclose")), (1, 0));
}

#[test]
fn a_snapshot_asks_the_daemon_to_skip_only_ignored_layer_roots_that_the_tree_lacks() {
    let f = Fixture::new();
    let layers = r#"{"version":1,"layers":[{"roots":["apps/node_modules","tracked/node_modules","plain","../up","/abs"],"files":["a"],"tools":[]}]}"#;
    let files: BTreeMap<&str, &str> = [
        (".motte/layers.json", layers),
        (".gitignore", "node_modules/\n"),
        ("tracked/node_modules/x", "x"),
        ("a", "1"),
    ]
    .into();
    let ws = f.workspace(&files, &[]);
    f.jj(&ws.mount, &["st"]);
    let skips = f.daemon.state.lock().unwrap().skips.clone();
    assert_eq!(skips.last().unwrap(), &["apps/node_modules"], "{skips:?}");
}

#[test]
fn a_snapshot_under_the_token_of_the_last_one_scans_nothing() {
    let f = Fixture::new();
    let files: BTreeMap<&str, &str> = [("a", "1"), ("b", "2")].into();
    let ws = f.workspace(&files, &[]);
    std::fs::write(ws.mount.join("b"), "two").unwrap();
    std::thread::sleep(std::time::Duration::from_millis(120));
    f.daemon
        .state
        .lock()
        .unwrap()
        .entries
        .push(serde_json::json!({"path": "b", "kind": "file"}));
    let trace = f.dir.path().join("trace.log");
    let env = [
        ("MOTTE_JJ_TRACE", "1"),
        ("MOTTE_JJ_TRACE_FILE", trace.to_str().unwrap()),
    ];
    let scans = || {
        std::fs::read_to_string(&trace)
            .unwrap_or_default()
            .matches("snapshot(overlay)")
            .count()
    };
    let base = f.daemon.ops("dirty");
    let dirty = || f.daemon.ops("dirty") - base;
    f.jj_env(&ws.mount, &["st"], &env);
    assert_eq!((dirty(), scans()), (1, 1));
    let st = f.jj_env(&ws.mount, &["st"], &env);
    assert!(st.contains("M b"), "{st}");
    assert_eq!((dirty(), scans()), (1, 1));
    f.daemon.state.lock().unwrap().token = "b0:2".into();
    f.jj_env(&ws.mount, &["st"], &env);
    assert_eq!((dirty(), scans()), (2, 2));
    f.daemon.state.lock().unwrap().token = "b0:2:unsettled.7".into();
    f.jj_env(&ws.mount, &["st"], &env);
    f.jj_env(&ws.mount, &["st"], &env);
    assert_eq!((dirty(), scans()), (4, 4));
}

#[test]
fn a_force_track_request_is_not_answered_from_the_last_snapshot() {
    let f = Fixture::new();
    let files: BTreeMap<&str, &str> = [(".gitignore", "zz\n"), ("a", "1")].into();
    let ws = f.workspace(&files, &[]);
    std::fs::write(ws.mount.join("zz"), "x").unwrap();
    std::thread::sleep(std::time::Duration::from_millis(120));
    f.daemon
        .state
        .lock()
        .unwrap()
        .entries
        .push(serde_json::json!({"path": "zz", "kind": "file"}));
    f.jj(&ws.mount, &["st"]);
    assert!(!f.jj(&ws.mount, &["file", "list"]).contains("zz"));
    f.jj(&ws.mount, &["file", "track", "--include-ignored", "zz"]);
    assert!(f.jj(&ws.mount, &["file", "list"]).contains("zz"));
}

#[test]
fn a_snapshot_over_another_base_tree_scans_again() {
    let f = Fixture::new();
    let files: BTreeMap<&str, &str> = [("a", "1")].into();
    let ws = f.workspace(&files, &[]);
    f.jj(&ws.mount, &["st"]);
    let base = f.daemon.ops("dirty");
    f.jj(&ws.mount, &["st"]);
    assert_eq!(f.daemon.ops("dirty"), base);
    let other = f.tree(&[("a", "2")].into());
    f.daemon.state.lock().unwrap().base_tree = other.hex();
    f.jj(&ws.mount, &["st"]);
    assert_eq!(f.daemon.ops("dirty"), base + 1);
}

fn trace_candidates(trace: &Path) -> Vec<usize> {
    std::fs::read_to_string(trace)
        .unwrap_or_default()
        .lines()
        .filter(|l| l.contains("snapshot(overlay)"))
        .filter_map(|l| {
            l.split("candidates=")
                .nth(1)?
                .split(' ')
                .next()?
                .parse()
                .ok()
        })
        .collect()
}

#[test]
fn a_snapshot_leaves_out_an_ignored_directory_that_an_earlier_one_found() {
    let f = Fixture::new();
    let files: BTreeMap<&str, &str> = [(".gitignore", "node_modules/\n"), ("a", "1")].into();
    let ws = f.workspace(&files, &[]);
    let dir = ws.mount.join("node_modules");
    std::fs::create_dir(&dir).unwrap();
    let mut entries = vec![];
    for i in 0..10_000 {
        std::fs::write(dir.join(format!("f{i}")), "x").unwrap();
        entries.push(serde_json::json!({"path": format!("node_modules/f{i}"), "kind": "file"}));
    }
    std::thread::sleep(std::time::Duration::from_millis(120));
    f.daemon.state.lock().unwrap().entries = entries;
    let trace = f.dir.path().join("trace.log");
    let env = [
        ("MOTTE_JJ_TRACE", "1"),
        ("MOTTE_JJ_TRACE_FILE", trace.to_str().unwrap()),
    ];
    f.jj_env(&ws.mount, &["st"], &env);
    std::fs::write(ws.mount.join("a"), "2").unwrap();
    f.daemon
        .state
        .lock()
        .unwrap()
        .entries
        .push(serde_json::json!({"path": "a", "kind": "file"}));
    let st = f.jj_env(&ws.mount, &["st"], &env);
    assert!(st.contains("M a"), "{st}");
    assert_eq!(trace_candidates(&trace), [10_000, 1]);
    let skips = f.daemon.state.lock().unwrap().skips.clone();
    assert_eq!(skips.last().unwrap(), &["node_modules"], "{skips:?}");
}

fn found_root_workspace(f: &Fixture) -> common::Workspace {
    let files: BTreeMap<&str, &str> = [(".gitignore", "node_modules/\n"), ("a", "1")].into();
    let ws = f.workspace(&files, &[]);
    std::fs::create_dir(ws.mount.join("node_modules")).unwrap();
    std::fs::write(ws.mount.join("node_modules/x"), "x").unwrap();
    std::thread::sleep(std::time::Duration::from_millis(120));
    let mut st = f.daemon.state.lock().unwrap();
    st.entries = vec![serde_json::json!({"path": "node_modules/x", "kind": "file"})];
    drop(st);
    f.jj(&ws.mount, &["st"]);
    std::fs::write(ws.mount.join("a"), "2").unwrap();
    let entry = serde_json::json!({"path": "a", "kind": "file"});
    f.daemon.state.lock().unwrap().entries.push(entry);
    f.jj(&ws.mount, &["st"]);
    ws
}

fn finds_root_then_snapshots_twice(
    f: &Fixture,
    files: &BTreeMap<&str, &str>,
    root: &str,
) -> common::Workspace {
    let ws = f.workspace(files, &[]);
    std::fs::create_dir(ws.mount.join(root)).unwrap();
    std::fs::write(ws.mount.join(root).join("x"), "x").unwrap();
    std::thread::sleep(std::time::Duration::from_millis(120));
    let entry = serde_json::json!({"path": format!("{root}/x"), "kind": "file"});
    f.daemon.state.lock().unwrap().entries = vec![entry];
    for _ in 0..3 {
        f.jj(&ws.mount, &["st"]);
    }
    ws
}

#[test]
fn a_found_ignored_directory_joins_the_skip_at_the_next_snapshot_and_the_third_takes_the_short_path()
 {
    let f = Fixture::new();
    let files: BTreeMap<&str, &str> = [(".gitignore", "node_modules/\n"), ("a", "1")].into();
    finds_root_then_snapshots_twice(&f, &files, "node_modules");
    let skips = f.daemon.state.lock().unwrap().skips.clone();
    assert_eq!(skips.last().unwrap(), &["node_modules"], "{skips:?}");
    assert_eq!(f.daemon.ops("dirty"), 3, "{skips:?}");
}

#[test]
fn a_found_root_that_the_cap_refuses_does_not_keep_the_short_path_closed() {
    let f = Fixture::new();
    let layer = |n: usize| {
        let roots: Vec<String> = (n * 64..n * 64 + 64)
            .map(|i| format!("\"a{i:03}\""))
            .collect();
        format!(
            r#"{{"roots":[{}],"files":["a"],"tools":[]}}"#,
            roots.join(",")
        )
    };
    let layers = format!(
        r#"{{"version":1,"layers":[{}]}}"#,
        (0..4).map(layer).collect::<Vec<_>>().join(",")
    );
    let files: BTreeMap<&str, &str> = [
        (".motte/layers.json", layers.as_str()),
        (".gitignore", "z_ignored/\n"),
        ("a", "1"),
    ]
    .into();
    finds_root_then_snapshots_twice(&f, &files, "z_ignored");
    assert_eq!(f.daemon.ops("dirty"), 2);
}

#[test]
fn a_found_ignored_directory_is_scanned_again_once_it_is_not_ignored() {
    let f = Fixture::new();
    let ws = found_root_workspace(&f);
    f.jj(&ws.mount, &["st"]);
    assert_eq!(
        f.daemon.state.lock().unwrap().skips.last().unwrap(),
        &["node_modules"]
    );
    std::fs::write(ws.mount.join(".gitignore"), "").unwrap();
    f.daemon
        .state
        .lock()
        .unwrap()
        .entries
        .push(serde_json::json!({"path": ".gitignore", "kind": "file"}));
    let st = f.jj(&ws.mount, &["st"]);
    assert!(
        f.daemon
            .state
            .lock()
            .unwrap()
            .skips
            .last()
            .unwrap()
            .is_empty()
    );
    assert!(st.contains("A node_modules/x"), "{st}");
}

#[test]
fn a_force_track_inside_a_found_ignored_directory_is_scanned() {
    let f = Fixture::new();
    let ws = found_root_workspace(&f);
    f.jj(
        &ws.mount,
        &["file", "track", "--include-ignored", "node_modules/x"],
    );
    assert!(
        f.daemon
            .state
            .lock()
            .unwrap()
            .skips
            .last()
            .unwrap()
            .is_empty()
    );
    assert!(
        f.jj(&ws.mount, &["file", "list"])
            .contains("node_modules/x")
    );
}

#[test]
fn a_global_unignore_is_seen_by_a_snapshot_under_the_recorded_token() {
    let f = Fixture::new();
    let global = f.dir.path().join("git/ignore");
    std::fs::create_dir_all(global.parent().unwrap()).unwrap();
    std::fs::write(&global, "node_modules/\n").unwrap();
    let files: BTreeMap<&str, &str> = [("a", "1")].into();
    let ws = f.workspace(&files, &[]);
    std::fs::create_dir(ws.mount.join("node_modules")).unwrap();
    std::fs::write(ws.mount.join("node_modules/x"), "x").unwrap();
    std::thread::sleep(std::time::Duration::from_millis(120));
    let entry = serde_json::json!({"path": "node_modules/x", "kind": "file"});
    f.daemon.state.lock().unwrap().entries = vec![entry];
    f.jj(&ws.mount, &["st"]);
    std::fs::write(ws.mount.join("a"), "2").unwrap();
    let edit = serde_json::json!({"path": "a", "kind": "file"});
    f.daemon.state.lock().unwrap().entries.push(edit);
    f.jj(&ws.mount, &["st"]);
    f.jj(&ws.mount, &["st"]);
    std::fs::write(&global, "").unwrap();
    let st = f.jj(&ws.mount, &["st"]);
    assert!(st.contains("A node_modules/x"), "{st}");
}

#[test]
fn a_swap_that_cannot_connect_is_not_sent() {
    common::ensure_context();
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::{Duration, Instant};
    let ctl = CtlClient::new("/nonexistent/ctl.sock");
    let sent = AtomicBool::new(false);
    let deadline = Instant::now() + Duration::from_secs(5);
    let got =
        motte_jj::stores::mirror_noting(&ctl, (0, vec![]), &[], &["a".into()], deadline, &sent);
    assert!(got.is_err());
    assert!(!sent.load(Ordering::SeqCst), "no request left the client");
}

fn wide_workspace(f: &Fixture, dirs: usize) -> common::Workspace {
    let owned: Vec<(String, String)> = (0..dirs)
        .map(|i| (format!("d{i}/f"), i.to_string()))
        .collect();
    let files: BTreeMap<&str, &str> = owned
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();
    f.workspace(&files, &[])
}

fn edit_dirty(f: &Fixture, ws: &common::Workspace, dirs: impl Iterator<Item = usize>) {
    for i in dirs {
        let path = format!("d{i}/f");
        std::fs::write(ws.mount.join(&path), "new").unwrap();
        let entry = serde_json::json!({"path": path, "kind": "file"});
        f.daemon.state.lock().unwrap().entries.push(entry);
    }
    std::thread::sleep(std::time::Duration::from_millis(120));
}

#[test]
fn a_snapshot_that_settles_a_few_paths_asks_for_no_bulk_trees() {
    let f = Fixture::new();
    let ws = wide_workspace(&f, 30);
    edit_dirty(&f, &ws, (0..6).map(|i| i * 3));
    f.jj(&ws.mount, &["describe", "-m", "x"]);
    edit_dirty(&f, &ws, (0..6).map(|i| i * 3 + 1));
    let before = f.daemon.ops("trees");
    f.jj(&ws.mount, &["describe", "-m", "y"]);
    assert_eq!(f.daemon.ops("trees"), before);
}

#[test]
fn a_snapshot_that_settles_many_paths_still_asks_for_bulk_trees() {
    let f = Fixture::new();
    let ws = wide_workspace(&f, 200);
    edit_dirty(&f, &ws, 0..150);
    f.jj(&ws.mount, &["describe", "-m", "x"]);
    edit_dirty(&f, &ws, 150..151);
    let before = f.daemon.ops("trees");
    f.jj(&ws.mount, &["describe", "-m", "y"]);
    assert!(f.daemon.ops("trees") > before);
}

#[test]
fn a_walk_after_a_settle_in_the_same_command_still_asks_for_bulk_trees() {
    let f = Fixture::new();
    let ws = wide_workspace(&f, 30);
    edit_dirty(&f, &ws, 0..2);
    f.jj(&ws.mount, &["describe", "-m", "x"]);
    edit_dirty(&f, &ws, 2..3);
    let before = f.daemon.ops("trees");
    f.jj(&ws.mount, &["file", "list"]);
    assert!(f.daemon.ops("trees") > before);
}

/// Catches a bulk tree request whose span says nothing of what came back, which leaves the tail of
/// the request unexplained.
#[test]
fn the_span_of_a_bulk_tree_request_carries_its_outcome_and_size() {
    let f = Fixture::new();
    let ws = wide_workspace(&f, 30);
    edit_dirty(&f, &ws, 0..2);
    f.jj(&ws.mount, &["describe", "-m", "x"]);
    edit_dirty(&f, &ws, 2..3);
    let (url, posts) = fake_collector();
    let env = [("OTEL_EXPORTER_OTLP_ENDPOINT", url.as_str())];
    f.jj_env(&ws.mount, &["file", "list"], &env);
    let (_, body) = posts.recv().expect("no OTLP request");
    let attrs = common::span_attrs(&body, "jj.trees").expect("no jj.trees span");
    assert_eq!(attrs["outcome"], "ok");
    assert!(!["0", "1"].contains(&attrs["trees"].as_str()), "{attrs:?}");
    assert!(
        attrs["bytes"] != "0" && attrs["kept"] == attrs["trees"],
        "{attrs:?}"
    );
}

#[test]
fn the_snapshot_span_times_the_daemon_walk_that_it_made() {
    let f = Fixture::new();
    let files: BTreeMap<&str, &str> = [("a", "1")].into();
    let ws = f.workspace(&files, &[]);
    let (url, got) = fake_collector();
    let attrs = || {
        f.jj_env(&ws.mount, &["st"], &[("OTEL_EXPORTER_OTLP_ENDPOINT", &url)]);
        let body = loop {
            let (path, body) = got.recv().expect("no OTLP request");
            if path == "/v1/traces" {
                break body;
            }
        };
        let has = |k: &[u8]| body.windows(k.len()).any(|w| w == k);
        (has(b"token_us"), has(b"dirty_us"), has(b"upper_entries"))
    };
    assert_eq!(attrs(), (false, true, false));
    assert_eq!(attrs(), (true, false, false));
    {
        let mut st = f.daemon.state.lock().unwrap();
        st.fold = true;
        st.token = "b0:2".into();
    }
    assert_eq!(attrs(), (true, true, true));
    assert_eq!(attrs(), (false, true, true));
}

#[test]
fn a_command_starts_neither_git_nor_tput_to_find_its_settings() {
    use std::os::unix::fs::PermissionsExt as _;
    use std::os::unix::process::CommandExt as _;
    let f = Fixture::new();
    let files: BTreeMap<&str, &str> = [("a", "1")].into();
    let ws = f.workspace(&files, &[]);
    let bin = f.dir.path().join("stubs");
    std::fs::create_dir(&bin).unwrap();
    let log = f.dir.path().join("spawned");
    for name in ["git", "tput"] {
        let stub = bin.join(name);
        std::fs::write(
            &stub,
            format!("#!/bin/sh\necho {name} >> {}\nexit 1\n", log.display()),
        )
        .unwrap();
        std::fs::set_permissions(&stub, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    let path = format!("{}:{}", bin.display(), std::env::var("PATH").unwrap());
    let env = [
        ("PATH", path.as_str()),
        ("COLUMNS", UNSET),
        ("TERM", UNSET),
        ("GIT_CONFIG_NOSYSTEM", UNSET),
    ];
    let mut cmd = f.command(&ws.mount, &["log", "-r", "@"], &env);
    // SAFETY: the closure calls only async-signal-safe functions between fork and exec.
    unsafe {
        cmd.pre_exec(|| {
            libc::setsid();
            Ok(())
        });
    }
    assert!(cmd.output().unwrap().status.success());
    assert_eq!(std::fs::read_to_string(&log).unwrap_or_default(), "");
}

fn has_calls_of_a_second_edit(files: usize, bytes: usize) -> u64 {
    let f = Fixture::new();
    let owned: Vec<(String, String)> = (0..files).map(|i| (format!("f{i}"), "0".into())).collect();
    let tree: BTreeMap<&str, &str> = owned
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();
    let ws = f.workspace(&tree, &[]);
    for round in 1..=2 {
        for i in 0..files {
            std::fs::write(
                ws.mount.join(format!("f{i}")),
                format!("{round}").repeat(bytes),
            )
            .unwrap();
        }
        std::thread::sleep(std::time::Duration::from_millis(120));
        if round == 1 {
            let entries =
                (0..files).map(|i| serde_json::json!({"path": format!("f{i}"), "kind": "file"}));
            f.daemon.state.lock().unwrap().entries.extend(entries);
        } else {
            f.daemon.state.lock().unwrap().token = "b0:2".into();
        }
        let before = f.daemon.ops("has");
        f.jj(&ws.mount, &["st"]);
        if round == 2 {
            return f.daemon.ops("has") - before;
        }
    }
    unreachable!()
}

#[test]
fn a_small_second_edit_is_sent_without_asking_whether_the_store_has_it() {
    assert_eq!(has_calls_of_a_second_edit(1, 1024), 0);
}

#[test]
fn a_second_edit_past_the_count_or_byte_limit_still_asks() {
    assert!(has_calls_of_a_second_edit(65, 8) > 0);
    assert!(has_calls_of_a_second_edit(1, 70 << 10) > 0);
}

fn folded_workspace(fold: bool) -> (Fixture, common::Workspace) {
    let f = Fixture::new();
    let files: BTreeMap<&str, &str> = [("a", "1"), ("b", "2")].into();
    let ws = f.workspace(&files, &[]);
    std::fs::write(ws.mount.join("b"), "two").unwrap();
    std::thread::sleep(std::time::Duration::from_millis(120));
    let mut st = f.daemon.state.lock().unwrap();
    st.fold = fold;
    st.entries
        .push(serde_json::json!({"path": "b", "kind": "file"}));
    st.sinces.clear();
    drop(st);
    (f, ws)
}

fn sinces(f: &Fixture) -> Vec<bool> {
    let st = f.daemon.state.lock().unwrap();
    st.sinces.iter().map(Option::is_some).collect()
}

#[test]
fn a_daemon_with_the_fold_gets_one_dirty_call_in_place_of_token_and_dirty() {
    let (f, ws) = folded_workspace(true);
    let token = f.daemon.ops("token");
    f.jj(&ws.mount, &["st"]);
    f.jj(&ws.mount, &["st"]);
    assert_eq!(
        f.daemon.ops("token"),
        token,
        "a folded snapshot asked token"
    );
    assert_eq!(sinces(&f), [false, true]);
}

#[test]
fn a_daemon_without_the_fold_keeps_the_token_call_and_never_gets_since() {
    let (f, ws) = folded_workspace(false);
    let token = f.daemon.ops("token");
    f.jj(&ws.mount, &["st"]);
    f.jj(&ws.mount, &["st"]);
    assert_eq!(f.daemon.ops("token"), token + 1);
    assert_eq!(sinces(&f), [false]);
}

#[test]
fn a_snapshot_under_an_unsettled_token_sends_no_since() {
    let (f, ws) = folded_workspace(true);
    f.daemon.state.lock().unwrap().token = "b0:2:unsettled.7".into();
    f.jj(&ws.mount, &["st"]);
    f.jj(&ws.mount, &["st"]);
    assert_eq!(sinces(&f), [false, false]);
}

#[test]
fn a_changed_snapshot_after_the_fold_is_recorded_sends_since_and_scans() {
    let (f, ws) = folded_workspace(true);
    f.jj(&ws.mount, &["st"]);
    std::fs::write(ws.mount.join("a"), "uno").unwrap();
    std::thread::sleep(std::time::Duration::from_millis(120));
    let entry = serde_json::json!({"path": "a", "kind": "file"});
    f.daemon.state.lock().unwrap().entries.push(entry);
    let st = f.jj(&ws.mount, &["st"]);
    assert!(st.contains("M a") && st.contains("M b"), "{st}");
    assert_eq!(sinces(&f), [false, true]);
}

fn daemon_with(workspace: &str, objects: &[(&gix::ObjectId, &[u8])]) -> FakeDaemon {
    let d = FakeDaemon::full();
    {
        let mut st = d.state.lock().unwrap();
        st.workspace = workspace.to_owned();
        for (id, data) in objects {
            st.objects
                .insert(id.to_string(), ("blob".into(), data.to_vec()));
        }
    }
    d
}

fn command() -> Arc<motte_jj::context::CommandContext> {
    Arc::default()
}

fn on(d: &FakeDaemon, ctx: &Arc<motte_jj::context::CommandContext>) -> CtlClient {
    motte_jj::keep::enable();
    CtlClient::new_in(ctx.clone(), d.path())
}

fn body_id(body: &[u8]) -> gix::ObjectId {
    hash_object(Kind::Blob, body)
}

#[test]
fn a_command_asks_who_the_daemon_is_and_the_next_command_reads_what_the_first_read() {
    let id = body_id(b"kept");
    let d = daemon_with("w1", &[(&id, b"kept")]);
    let first = on(&d, &command());
    assert_eq!(first.whoami().unwrap().as_deref(), Some("w1"));
    assert_eq!(first.get(&id).unwrap().1, b"kept");
    let second = on(&d, &command());
    assert_eq!(second.whoami().unwrap().as_deref(), Some("w1"));
    assert_eq!(second.get(&id).unwrap().1, b"kept");
    assert_eq!((d.ops("whoami"), d.ops("get")), (2, 1));
}

#[test]
fn an_epoch_that_changed_between_commands_forces_a_fresh_read() {
    let id = body_id(b"kept");
    let d = daemon_with("w1", &[(&id, b"kept")]);
    on(&d, &command()).get(&id).unwrap();
    let again = on(&d, &command());
    again.get(&id).unwrap();
    assert_eq!(d.ops("get"), 1);
    d.state.lock().unwrap().epoch = 9;
    let after = on(&d, &command());
    after.get(&id).unwrap();
    assert_eq!(
        d.ops("get"),
        2,
        "another process raised the epoch and the next command saw it"
    );
}

#[test]
fn a_rebind_through_a_client_ends_the_kept_objects_before_and_after_it() {
    let id = body_id(b"kept");
    let d = daemon_with("w1", &[(&id, b"kept")]);
    let c = on(&d, &command());
    c.get(&id).unwrap();
    c.rebind(3, None).unwrap();
    c.get(&id).unwrap();
    assert_eq!(d.ops("get"), 2);
}

#[test]
fn a_daemon_that_is_another_instance_fails_the_command_that_bound_the_first() {
    let id = body_id(b"only a");
    let a = daemon_with("wa", &[(&id, b"only a")]);
    let b = daemon_with("wa", &[]);
    let ctx = command();
    let bound = on(&a, &ctx);
    assert_eq!(bound.get(&id).unwrap().1, b"only a");
    std::fs::remove_file(a.path()).unwrap();
    std::fs::rename(b.path(), a.path()).unwrap();
    let late = CtlClient::new_in(ctx.clone(), a.path());
    assert!(late.get(&body_id(b"x")).is_err());
    assert!(bound.get(&hash_object(Kind::Blob, b"fresh")).is_err() || b.ops("get") == 0);
    assert_eq!(
        b.ops("get"),
        0,
        "no read reached the instance that the command did not bind"
    );
    let restarted = CtlClient::new_in(command(), a.path());
    assert!(matches!(
        restarted.get(&id).unwrap_err(),
        motte_jj::ctl::StoreError::NotFound(_)
    ));
}

#[test]
fn a_daemon_without_an_instance_keeps_nothing_and_answers_as_before() {
    let id = body_id(b"kept");
    let d = daemon_with("w1", &[(&id, b"kept")]);
    d.state.lock().unwrap().no_instance = true;
    for _ in 0..2 {
        let c = on(&d, &command());
        assert_eq!(c.whoami().unwrap().as_deref(), Some("w1"));
        c.get(&id).unwrap();
        c.get(&id).unwrap();
    }
    assert_eq!(d.ops("get"), 4);
    let none = FakeDaemon::full();
    none.state.lock().unwrap().workspace.clear();
    assert_eq!(on(&none, &command()).whoami().unwrap(), None);
}

#[test]
fn an_error_of_a_request_ends_the_kept_objects_but_a_missing_object_and_an_unknown_op_do_not() {
    let id = body_id(b"kept");
    let d = daemon_with("w1", &[(&id, b"kept")]);
    let c = on(&d, &command());
    c.get(&id).unwrap();
    assert!(c.get(&body_id(b"absent")).is_err());
    assert!(!c.spans(b"x", 1).unwrap());
    c.get(&id).unwrap();
    assert_eq!(d.ops("get"), 2, "not_found and unknown_op kept the object");
    d.state
        .lock()
        .unwrap()
        .failing
        .insert("refs".into(), "vcs_internal".into());
    assert!(c.refs().is_err());
    c.get(&id).unwrap();
    assert_eq!(d.ops("get"), 3, "an internal error ended it");
    c.rebind(5, None).unwrap();
    assert!(c.rebind(4, None).unwrap_err().is(&Code::ClaimLost));
    c.get(&id).unwrap();
    assert_eq!(d.ops("get"), 4);
}

#[test]
fn bytes_that_do_not_hash_to_the_id_end_the_kept_objects_and_a_repaired_object_is_read_again() {
    let id = body_id(b"kept");
    let bad = body_id(b"wanted");
    let d = daemon_with("w1", &[(&id, b"kept")]);
    d.state
        .lock()
        .unwrap()
        .objects
        .insert(bad.to_string(), ("blob".into(), b"other".to_vec()));
    let c = on(&d, &command());
    c.get(&id).unwrap();
    assert!(c.get(&bad).is_err());
    c.get(&id).unwrap();
    assert_eq!(d.ops("get"), 3);
    d.state
        .lock()
        .unwrap()
        .objects
        .insert(bad.to_string(), ("blob".into(), b"wanted".to_vec()));
    assert_eq!(c.get(&bad).unwrap().1, b"wanted");
    assert_eq!(c.get(&bad).unwrap().1, b"wanted");
    assert_eq!(d.ops("get"), 4);
}

#[test]
fn an_answer_without_its_newline_is_a_lost_answer_and_keeps_nothing() {
    let id = body_id(b"kept");
    let d = daemon_with("w1", &[(&id, b"kept")]);
    d.state.lock().unwrap().no_newline_of = Some("get".into());
    let c = on(&d, &command());
    assert!(c.get(&id).is_err());
    d.state.lock().unwrap().no_newline_of = None;
    c.get(&id).unwrap();
    assert_eq!(c.get(&id).unwrap().1, b"kept");
    assert_eq!(
        d.ops("get"),
        3,
        "the cut answer was no entry; the whole one is kept"
    );
}

#[test]
fn a_read_that_a_timeout_cut_keeps_no_entry() {
    let id = body_id(b"late");
    let d = daemon_with("w1", &[(&id, b"late")]);
    let ctx = command();
    motte_jj::keep::enable();
    CtlClient::new_in(ctx.clone(), d.path()).whoami().unwrap();
    d.state.lock().unwrap().stall_every = true;
    d.state.lock().unwrap().stall = Some("get".into());
    let quick = CtlClient::speculative_in(ctx, d.path(), std::time::Duration::from_millis(40));
    assert!(quick.get(&id).is_err());
    d.state.lock().unwrap().stall = None;
    let c = on(&d, &command());
    assert_eq!(c.get(&id).unwrap().1, b"late");
    let asked = d.ops("get");
    assert_eq!(c.get(&id).unwrap().1, b"late");
    assert_eq!(
        d.ops("get"),
        asked,
        "the whole read is kept and the cut one was not"
    );
}

#[test]
fn a_listener_that_answers_nothing_or_stalls_is_not_taken_for_a_workspace() {
    let d = daemon_with("w1", &[]);
    let ctx = command();
    motte_jj::keep::enable();
    d.state.lock().unwrap().mute = true;
    assert!(
        CtlClient::speculative_in(ctx.clone(), d.path(), std::time::Duration::from_millis(200))
            .whoami()
            .is_err()
    );
    d.state.lock().unwrap().mute = false;
    d.state.lock().unwrap().stall_every = true;
    d.state.lock().unwrap().stall = Some("whoami".into());
    assert!(
        CtlClient::speculative_in(ctx, d.path(), std::time::Duration::from_millis(60))
            .whoami()
            .is_err()
    );
    d.state.lock().unwrap().stall = None;
}

#[test]
fn the_choice_of_a_socket_hands_the_probe_connection_to_the_client_of_the_command() {
    let d = daemon_with("w1", &[]);
    let store = tempfile::tempdir().unwrap();
    std::fs::write(
        store.path().join(motte_jj::ctl::SOCK_FILE),
        d.path().as_os_str().as_encoded_bytes(),
    )
    .unwrap();
    std::fs::write(store.path().join(motte_jj::ctl::WORKSPACE_FILE), "w1").unwrap();
    motte_jj::keep::enable();
    let ctx = command();
    let path = motte_jj::ctl::socket_path(&ctx, store.path()).unwrap();
    assert_eq!(d.ops("whoami"), 1);
    let c = CtlClient::new_in(ctx, path);
    assert!(c.refs().is_ok());
    assert_eq!(
        d.ops("whoami"),
        1,
        "the client reused the probe connection and asked nothing more"
    );
}

#[test]
fn a_hit_after_a_replacement_is_hash_checked_bytes_and_the_next_request_fails_the_command() {
    let id = body_id(b"kept");
    let a = daemon_with("w1", &[(&id, b"kept")]);
    let b = daemon_with("w1", &[(&body_id(b"fresh"), b"fresh")]);
    let ctx = command();
    let c = on(&a, &ctx);
    assert_eq!(c.get(&id).unwrap().1, b"kept");
    std::fs::remove_file(a.path()).unwrap();
    std::fs::rename(b.path(), a.path()).unwrap();
    assert_eq!(
        c.get(&id).unwrap().1,
        b"kept",
        "a hit is content-addressed and was hash-checked at its insert"
    );
    let late = CtlClient::new_in(ctx, a.path());
    assert!(
        late.get(&body_id(b"fresh")).is_err(),
        "a miss on a new connection fails the verify"
    );
    assert!(
        late.put(Kind::Blob, b"new").is_err(),
        "a mutation fails the same way"
    );
    assert_eq!(b.ops("get") + b.ops("put"), 0);
}

#[test]
fn a_legacy_daemon_keeps_nothing_and_each_new_connection_still_checks_its_workspace() {
    let id = body_id(b"kept");
    let a = daemon_with("w1", &[(&id, b"kept")]);
    a.state.lock().unwrap().no_instance = true;
    let b = daemon_with("w2", &[]);
    b.state.lock().unwrap().no_instance = true;
    let store = tempfile::tempdir().unwrap();
    std::fs::write(
        store.path().join(motte_jj::ctl::SOCK_FILE),
        a.path().as_os_str().as_encoded_bytes(),
    )
    .unwrap();
    std::fs::write(store.path().join(motte_jj::ctl::WORKSPACE_FILE), "w1").unwrap();
    motte_jj::keep::enable();
    let ctx = command();
    let path = motte_jj::ctl::socket_path(&ctx, store.path()).unwrap();
    let first = CtlClient::new_in(ctx.clone(), path.clone());
    first.get(&id).unwrap();
    first.get(&id).unwrap();
    assert_eq!(a.ops("get"), 2, "a legacy daemon keeps nothing");
    std::fs::remove_file(a.path()).unwrap();
    std::fs::rename(b.path(), &path).unwrap();
    assert!(CtlClient::new_in(ctx, path).get(&id).is_err());
    assert_eq!(b.ops("get"), 0);
}

#[test]
fn a_first_probe_that_fails_leaves_the_command_as_it_is_with_keeping_off() {
    let id = body_id(b"kept");
    let d = daemon_with("w1", &[(&id, b"kept")]);
    d.state.lock().unwrap().mute_whoami = true;
    let c = on(&d, &command());
    c.get(&id).unwrap();
    c.get(&id).unwrap();
    assert_eq!(d.ops("get"), 2, "nothing is kept");
    assert_eq!(d.ops("whoami"), 1, "one failed probe");
    let late = CtlClient::new_in(c.context().clone(), d.path());
    late.get(&id).unwrap();
    d.state.lock().unwrap().mute_whoami = false;
    CtlClient::new_in(c.context().clone(), d.path())
        .get(&id)
        .unwrap();
    assert_eq!(d.ops("whoami"), 1, "the command never asks again");
}

#[test]
fn a_whoami_answer_without_an_end_is_refused_by_the_size_limit_and_no_second_connection_is_made() {
    use std::io::{Read, Write};
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("raw");
    let listener = std::os::unix::net::UnixListener::bind(&sock).unwrap();
    let (release, held) = std::sync::mpsc::channel::<()>();
    let server = std::thread::spawn(move || {
        let (mut conn, _) = listener.accept().unwrap();
        let mut byte = [0u8; 1];
        while byte[0] != b'\n' && conn.read(&mut byte).unwrap() == 1 {}
        let _ = conn.write_all(&[b'a'; 10_000]);
        let _ = held.recv();
    });
    motte_jj::keep::enable();
    let c = CtlClient::new_in(command(), &sock);
    let err = c.whoami().unwrap_err().to_string();
    assert!(err.contains("too long"), "{err}");
    release.send(()).unwrap();
    server.join().unwrap();
}

#[test]
fn an_explicit_whoami_that_fails_its_probe_binds_nothing_and_pools_nothing() {
    let d = daemon_with("w1", &[]);
    let ctx = command();
    motte_jj::keep::enable();
    d.state.lock().unwrap().stall_every = true;
    d.state.lock().unwrap().stall = Some("whoami".into());
    let quick =
        CtlClient::speculative_in(ctx.clone(), d.path(), std::time::Duration::from_millis(60));
    assert!(quick.whoami().is_err());
    d.state.lock().unwrap().stall = None;
    assert_eq!(
        d.ops("whoami"),
        1,
        "no fallback connection asked or pooled anything"
    );
    let again = CtlClient::new_in(ctx, d.path());
    assert_eq!(again.whoami().unwrap().as_deref(), Some("w1"));
    assert_eq!(d.ops("whoami"), 2, "the failed probe left the path unbound");
}

#[test]
fn two_explicit_whoami_callers_of_an_old_daemon_both_learn_that_it_has_no_identity() {
    let d = daemon_with("", &[]);
    let ctx = command();
    motte_jj::keep::enable();
    assert_eq!(
        CtlClient::new_in(ctx.clone(), d.path()).whoami().unwrap(),
        None
    );
    assert_eq!(CtlClient::new_in(ctx, d.path()).whoami().unwrap(), None);
}

#[test]
fn a_command_that_closes_during_the_handshake_sends_no_operational_request() {
    let d = daemon_with("w1", &[]);
    let (ctx, _guard) = motte_jj::context::begin();
    motte_jj::keep::enable();
    let c = CtlClient::new(d.path());
    d.state.lock().unwrap().stall = Some("whoami".into());
    let put = std::thread::spawn(move || c.put(Kind::Blob, b"late"));
    while d.ops("whoami") == 0 {
        std::thread::yield_now();
    }
    ctx.finish().unwrap();
    d.state.lock().unwrap().stall = None;
    assert!(put.join().unwrap().is_err());
    assert_eq!(d.ops("put"), 0, "a mutation left a closed command");
}

#[test]
fn a_read_on_a_closed_command_does_not_start_a_probe() {
    let id = body_id(b"kept");
    let d = daemon_with("w1", &[(&id, b"kept")]);
    let (ctx, _guard) = motte_jj::context::begin();
    motte_jj::keep::enable();
    let c = CtlClient::new(d.path());
    ctx.finish().unwrap();
    assert!(c.get(&id).is_err());
    assert_eq!((d.ops("whoami"), d.ops("get")), (0, 0));
}

#[test]
fn a_failed_upload_drops_the_kept_objects_of_the_instance() {
    use std::io::Write as _;
    let id = body_id(b"kept");
    let d = daemon_with("w1", &[(&id, b"kept")]);
    let c = on(&d, &command());
    c.get(&id).unwrap();
    c.get(&id).unwrap();
    assert_eq!(d.ops("get"), 1);
    d.state
        .lock()
        .unwrap()
        .failing
        .insert("blobclose".into(), "vcs_claim_lost".into());
    let mut file = tempfile::tempfile().unwrap();
    file.write_all(&[b'x'; 10]).unwrap();
    assert!(c.put_blob_file(10, &mut file).is_err());
    c.get(&id).unwrap();
    assert_eq!(d.ops("get"), 2, "the failure ended the kept objects");
}

#[test]
fn a_direct_whoami_of_a_legacy_daemon_binds_its_workspace_for_every_later_client() {
    let a = daemon_with("w1", &[]);
    a.state.lock().unwrap().no_instance = true;
    let b = daemon_with("w2", &[]);
    b.state.lock().unwrap().no_instance = true;
    let ctx = command();
    motte_jj::keep::enable();
    let first = CtlClient::speculative_in(ctx.clone(), a.path(), std::time::Duration::from_secs(2));
    assert_eq!(first.whoami().unwrap().as_deref(), Some("w1"));
    std::fs::remove_file(a.path()).unwrap();
    std::fs::rename(b.path(), a.path()).unwrap();
    assert!(CtlClient::new_in(ctx, a.path()).refs().is_err());
    assert_eq!(b.ops("refs"), 0);
}

#[test]
fn a_reconnect_that_fails_during_an_upload_drops_the_kept_objects() {
    use std::io::Write as _;
    let id = body_id(b"kept");
    let d = daemon_with("w1", &[(&id, b"kept")]);
    let c = on(&d, &command());
    c.get(&id).unwrap();
    c.get(&id).unwrap();
    assert_eq!(d.ops("get"), 1);
    {
        let mut st = d.state.lock().unwrap();
        st.drop_request_of = Some("blobappend".into());
        st.mute_whoami = true;
    }
    let mut file = tempfile::tempfile().unwrap();
    file.write_all(&[b'x'; 10]).unwrap();
    assert!(c.put_blob_file(10, &mut file).is_err());
    d.state.lock().unwrap().mute_whoami = false;
    c.get(&id).unwrap();
    assert_eq!(d.ops("get"), 2, "the failed reconnect fenced the instance");
}

#[test]
fn a_closed_command_that_resolves_a_named_workspace_socket_sends_no_whoami() {
    let d = daemon_with("w1", &[]);
    let store = tempfile::tempdir().unwrap();
    std::fs::write(
        store.path().join(motte_jj::ctl::SOCK_FILE),
        d.path().as_os_str().as_encoded_bytes(),
    )
    .unwrap();
    std::fs::write(store.path().join(motte_jj::ctl::WORKSPACE_FILE), "w1").unwrap();
    let (ctx, _guard) = motte_jj::context::begin();
    motte_jj::keep::enable();
    ctx.finish().unwrap();
    assert!(motte_jj::ctl::socket_path(&ctx, store.path()).is_err());
    assert_eq!(d.ops("whoami"), 0);
}
