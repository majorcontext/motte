//! `jj motte push` and `fetch` to a git origin, driven through the built binary against the fake
//! daemon and a bare git repository that stands for origin. Each test names the failure it
//! catches.

mod common;

use std::collections::BTreeMap;
use std::io::{BufRead as _, BufReader, Read as _, Write as _};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use common::{FakeDaemon, Fixture, Workspace};
use gix::objs::Kind;
use jj_lib::backend::CommitId;
use jj_lib::object_id::ObjectId as _;

const URL: &str = "https://origin.test/r.git";

fn files() -> BTreeMap<&'static str, &'static str> {
    [("a", "1"), ("b", "2")].into()
}

fn git(dir: &Path, args: &[&str], stdin: Option<&[u8]>) -> String {
    let mut child = Command::new("git")
        .arg("--git-dir")
        .arg(dir)
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(stdin.unwrap_or_default())
        .unwrap();
    let out = child.wait_with_output().unwrap();
    assert!(
        out.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap().trim().to_owned()
}

/// Origin: a bare repository with every object of the fake daemon, and `main` at `commit`.
struct Origin {
    dir: PathBuf,
}

impl Origin {
    fn new(f: &Fixture, commit: &str) -> Self {
        let dir = f.dir.path().join("origin.git");
        git(
            &dir,
            &["init", "--bare", "--quiet", dir.to_str().unwrap()],
            None,
        );
        git(&dir, &["config", "uploadpack.allowFilter", "true"], None);
        git(
            &dir,
            &["config", "uploadpack.allowAnySHA1InWant", "true"],
            None,
        );
        let origin = Self { dir };
        origin.take_objects(f);
        git(
            &origin.dir,
            &["update-ref", "refs/heads/main", commit],
            None,
        );
        git(
            &origin.dir,
            &["symbolic-ref", "HEAD", "refs/heads/main"],
            None,
        );
        origin
    }

    /// Copies the objects of the daemon that origin lacks.
    fn take_objects(&self, f: &Fixture) {
        let objects = f.daemon.state.lock().unwrap().objects.clone();
        for (_, (kind, data)) in objects {
            let args = ["hash-object", "-w", "--literally", "-t", &kind, "--stdin"];
            git(&self.dir, &args, Some(&data));
        }
    }

    fn tip(&self, name: &str) -> String {
        git(
            &self.dir,
            &["rev-parse", &format!("refs/heads/{name}")],
            None,
        )
    }

    /// The `jj` environment that sends the URL of origin to this repository.
    fn env(&self) -> Vec<(String, String)> {
        let key = format!("url.file://{}.insteadOf", self.dir.display());
        vec![
            ("GIT_CONFIG_COUNT".into(), "1".into()),
            ("GIT_CONFIG_KEY_0".into(), key),
            ("GIT_CONFIG_VALUE_0".into(), URL.into()),
        ]
    }
}

/// Serves the bare repositories under `root` over smart HTTP with `git http-backend`, as a git
/// host does. Returns the base URL. The thread ends with the test process.
fn serve_http(root: &Path) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let root = root.to_owned();
    std::thread::spawn(move || {
        for conn in listener.incoming().flatten() {
            let root = root.clone();
            std::thread::spawn(move || cgi(conn, &root));
        }
    });
    url
}

fn cgi(conn: TcpStream, root: &Path) {
    let mut reader = BufReader::new(conn.try_clone().unwrap());
    let mut line = String::new();
    reader.read_line(&mut line).unwrap();
    let mut parts = line.split_whitespace();
    let (method, target) = (parts.next().unwrap(), parts.next().unwrap());
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    let mut cmd = Command::new("git");
    cmd.arg("http-backend")
        .env("GIT_PROJECT_ROOT", root)
        .env("GIT_HTTP_EXPORT_ALL", "1")
        .env("REMOTE_USER", "t")
        .env("REQUEST_METHOD", method)
        .env("PATH_INFO", path)
        .env("QUERY_STRING", query);
    let mut length = 0;
    loop {
        let mut header = String::new();
        reader.read_line(&mut header).unwrap();
        let Some((name, value)) = header.trim().split_once(':') else {
            break;
        };
        let value = value.trim();
        match name.to_ascii_lowercase().as_str() {
            "content-length" => length = value.parse().unwrap(),
            "content-type" => {
                cmd.env("CONTENT_TYPE", value);
            }
            "content-encoding" => {
                cmd.env("HTTP_CONTENT_ENCODING", value);
            }
            "git-protocol" => {
                cmd.env("GIT_PROTOCOL", value);
            }
            _ => {}
        }
    }
    cmd.env("CONTENT_LENGTH", length.to_string());
    let mut body = vec![0; length];
    reader.read_exact(&mut body).unwrap();
    let mut child = cmd
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let writer = std::thread::spawn(move || stdin.write_all(&body));
    let out = child.wait_with_output().unwrap().stdout;
    drop(writer.join());
    let split = out.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
    let head = String::from_utf8_lossy(&out[..split]);
    let status = head
        .lines()
        .find_map(|l| l.strip_prefix("Status: "))
        .unwrap_or("200 OK");
    let mut conn = conn;
    let mut resp = format!("HTTP/1.1 {status}\r\n").into_bytes();
    for l in head.lines().filter(|l| !l.starts_with("Status:")) {
        resp.extend_from_slice(format!("{l}\r\n").as_bytes());
    }
    let payload = &out[split + 4..];
    resp.extend_from_slice(
        format!(
            "Content-Length: {}\r\nConnection: close\r\n\r\n",
            payload.len()
        )
        .as_bytes(),
    );
    resp.extend_from_slice(payload);
    drop(conn.write_all(&resp));
}

struct Setup {
    f: Fixture,
    ws: Workspace,
    origin: Origin,
}

impl Setup {
    fn new() -> Self {
        Self::with_files(&files())
    }

    fn with_files(files: &BTreeMap<&str, &str>) -> Self {
        let f = Fixture::with(FakeDaemon::full());
        let ws = f.workspace(files, &["--origin-url", URL, "--origin-branch", "main"]);
        let origin = Origin::new(&f, &ws.commit);
        Self { f, ws, origin }
    }

    /// Runs `jj` with origin reachable.
    fn jj(&self, args: &[&str]) -> (bool, String) {
        let env = self.origin.env();
        let env: Vec<(&str, &str)> = env.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
        self.f.jj_try(&self.ws.mount, args, &env)
    }

    /// Makes the bookmark `name` on a new commit that changes the existing file `a`.
    fn bookmark(&self, name: &str, body: &str) -> String {
        std::fs::write(self.ws.mount.join("a"), body).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(120));
        self.f.daemon.state.lock().unwrap().entries =
            vec![serde_json::json!({"path": "a", "kind": "file"})];
        let (m, f) = (&self.ws.mount, &self.f);
        f.jj(m, &["describe", "-m", name]);
        f.jj(m, &["bookmark", "set", name, "-r", "@"]);
        f.jj(m, &["log", "-r", name, "--no-graph", "-T", "commit_id"])
    }
}

#[test]
fn a_git_push_sends_the_new_commit_to_origin_and_records_the_bookmark() {
    let s = Setup::new();
    let commit = s.bookmark("feature", "one");
    let (ok, text) = s.jj(&["motte", "push", "-b", "feature"]);
    assert!(ok, "{text}");
    assert_eq!(s.origin.tip("feature"), commit, "origin holds the commit");
    let listed = s.f.jj(&s.ws.mount, &["bookmark", "list", "-a", "feature"]);
    assert!(listed.contains("@origin: "), "{listed}");
}

/// Catches a push that does not ask the server to drain while it plans, and a hint that is sent
/// with the small commit switch off.
#[test]
fn a_git_push_hints_the_drain_only_with_the_small_commit_switch_on() {
    let s = Setup::new();
    s.bookmark("feature", "one");
    let mut env = s.origin.env();
    env.push(("MOTTE_SMALL_COMMIT".to_owned(), "0".to_owned()));
    let off: Vec<(&str, &str)> = env.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
    let (ok, text) =
        s.f.jj_try(&s.ws.mount, &["motte", "push", "-b", "feature"], &off);
    assert!(ok, "{text}");
    assert_eq!(s.f.daemon.ops("drain"), 0);
    s.bookmark("second", "two");
    let mut env = s.origin.env();
    env.push(("MOTTE_SMALL_COMMIT".to_owned(), "1".to_owned()));
    let env: Vec<(&str, &str)> = env.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
    let (ok, text, arrived) = std::thread::scope(|scope| {
        let push = scope.spawn(|| {
            s.f.jj_try(&s.ws.mount, &["motte", "push", "-b", "second"], &env)
        });
        let limit = std::time::Duration::from_secs(20);
        let arrived = s.f.daemon.wait_for_op("drain", 1, limit);
        let (ok, text) = push.join().unwrap();
        (ok, text, arrived)
    });
    assert!(ok, "{text}");
    assert!(arrived, "the daemon never received the drain");
    assert_eq!(s.f.daemon.ops("drain"), 1);
}

#[test]
fn a_git_push_whose_op_heads_swap_stalls_once_retries_and_records_the_bookmark() {
    let s = Setup::new();
    let commit = s.bookmark("feature", "one");
    s.f.daemon.state.lock().unwrap().stall_swap_ms = Some(450);
    let mut env = s.origin.env();
    env.push(("MOTTE_OPHEADS_BUDGET_MS".to_owned(), "300".to_owned()));
    let env: Vec<(&str, &str)> = env.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
    let (ok, text) =
        s.f.jj_try(&s.ws.mount, &["motte", "push", "-b", "feature"], &env);
    assert!(ok, "{text}");
    assert_eq!(s.origin.tip("feature"), commit);
    let listed = s.f.jj(&s.ws.mount, &["bookmark", "list", "-a", "feature"]);
    assert!(listed.contains("@origin: "), "{listed}");
}

#[test]
fn a_git_push_whose_upload_of_an_operation_stalls_is_not_retried() {
    let s = Setup::new();
    s.bookmark("feature", "one");
    s.f.daemon.state.lock().unwrap().stall_putop_ms = Some(450);
    let mut env = s.origin.env();
    env.push(("MOTTE_OPHEADS_BUDGET_MS".to_owned(), "300".to_owned()));
    let env: Vec<(&str, &str)> = env.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
    let (ok, text) =
        s.f.jj_try(&s.ws.mount, &["motte", "push", "-b", "feature"], &env);
    assert!(!ok && text.contains("could not be confirmed"), "{text}");
}

#[test]
fn a_git_push_whose_op_heads_swap_fails_says_that_the_record_is_unconfirmed() {
    let s = Setup::new();
    s.bookmark("feature", "one");
    s.f.daemon.state.lock().unwrap().fail_swap = Some("vcs_claim_lost".into());
    let (ok, text) = s.jj(&["motte", "push", "-b", "feature"]);
    assert!(!ok && text.contains("could not be confirmed"), "{text}");
    assert!(!text.contains("not recorded"), "{text}");
}

/// About 20 MiB of text, which is valid UTF-8 so that a test can read it back as a string.
fn big_text() -> String {
    let mut text = String::with_capacity(21 << 20);
    for i in 0.. {
        if text.len() >= 20 << 20 {
            break;
        }
        text.push_str(&format!("{i:08} a line of a file that is over 16 MiB\n"));
    }
    text
}

#[test]
fn a_git_push_of_a_file_over_16_mib_reaches_origin_with_the_same_bytes() {
    let s = Setup::new();
    let body = big_text();
    let commit = s.bookmark("feature", &body);
    let (ok, text) = s.jj(&["motte", "push", "-b", "feature"]);
    assert!(ok, "{text}");
    assert_eq!(s.origin.tip("feature"), commit, "origin holds the commit");
    let blob = git(&s.origin.dir, &["rev-parse", "refs/heads/feature:a"], None);
    let want = git(
        &s.origin.dir,
        &["hash-object", "--stdin"],
        Some(body.as_bytes()),
    );
    assert_eq!(blob, want, "origin holds other bytes for the file");
}

#[test]
fn a_git_push_of_a_file_over_16_mib_to_a_daemon_without_readblob_fails_as_a_network_step() {
    let s = Setup::new();
    s.bookmark("feature", &big_text());
    s.f.daemon
        .state
        .lock()
        .unwrap()
        .unsupported
        .insert("readblob".into());
    let (ok, text) = s.jj(&["motte", "push", "-b", "feature"]);
    assert!(
        !ok && text.contains("cannot read or take a blob over 16 MiB"),
        "{text}"
    );
    assert!(
        !text.contains("no ref store"),
        "a daemon without readblob is not a repo without refs: {text}"
    );
}

#[test]
fn a_git_fetch_of_a_commit_with_a_file_over_16_mib_stores_and_reads_back_the_same_bytes() {
    let s = Setup::new();
    let body = big_text();
    let dir = &s.origin.dir;
    let big = git(
        dir,
        &["hash-object", "-w", "--stdin"],
        Some(body.as_bytes()),
    );
    let b = git(dir, &["rev-parse", "refs/heads/main:b"], None);
    let tree = git(
        dir,
        &["mktree"],
        Some(format!("100644 blob {big}\ta\n100644 blob {b}\tb\n").as_bytes()),
    );
    let parent = git(dir, &["rev-parse", "refs/heads/main"], None);
    let topic = git(
        dir,
        &[
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@t.invalid",
            "commit-tree",
            &tree,
            "-p",
            &parent,
            "-m",
            "big",
        ],
        None,
    );
    git(dir, &["update-ref", "refs/heads/topic", &topic], None);
    let (ok, text) = s.jj(&["motte", "fetch", "-b", "topic"]);
    assert!(ok && text.contains("topic: new ->"), "{text}");
    let stored =
        s.f.daemon
            .state
            .lock()
            .unwrap()
            .objects
            .get(&big)
            .map(|(_, d)| d.clone());
    assert_eq!(
        stored.as_deref(),
        Some(body.as_bytes()),
        "the daemon holds other bytes"
    );
    let shown =
        s.f.jj(&s.ws.mount, &["file", "show", "-r", "topic@origin", "a"]);
    assert!(
        shown == body,
        "jj reads back other bytes: {} of {}",
        shown.len(),
        body.len()
    );
}

#[test]
fn a_git_push_over_smart_http_edits_a_file_without_the_old_blob() {
    let s = Setup::new();
    git(&s.origin.dir, &["config", "http.receivepack", "true"], None);
    let base = serve_http(s.f.dir.path());
    let commit = s.bookmark("feature", "one");
    let key = format!("url.{base}/origin.git.insteadOf");
    let env = [
        ("GIT_CONFIG_COUNT", "1"),
        ("GIT_CONFIG_KEY_0", key.as_str()),
        ("GIT_CONFIG_VALUE_0", URL),
    ];
    let (ok, text) =
        s.f.jj_try(&s.ws.mount, &["motte", "push", "-b", "feature"], &env);
    assert!(ok, "{text}");
    assert_eq!(s.origin.tip("feature"), commit, "origin holds the commit");
}

#[test]
fn a_git_push_over_a_branch_that_origin_moved_is_stale() {
    let s = Setup::new();
    s.bookmark("feature", "one");
    assert!(s.jj(&["motte", "push", "-b", "feature"]).0);
    git(
        &s.origin.dir,
        &["update-ref", "refs/heads/feature", &s.ws.commit],
        None,
    );
    s.bookmark("feature", "two");
    let (ok, text) = s.jj(&["motte", "push", "-b", "feature"]);
    assert!(!ok && text.contains("origin moved feature"), "{text}");
    assert_eq!(
        s.origin.tip("feature"),
        s.ws.commit,
        "a stale push overwrote origin"
    );
}

#[test]
fn a_git_push_that_rewrites_the_default_branch_is_refused() {
    let s = Setup::new();
    s.bookmark("feature", "one");
    s.f.jj(&s.ws.mount, &["new", "root()", "-m", "other"]);
    s.f.jj(
        &s.ws.mount,
        &["bookmark", "set", "main", "-r", "@", "--allow-backwards"],
    );
    let (ok, text) = s.jj(&["motte", "push", "-b", "main"]);
    assert!(
        !ok && text.contains("refusing to rewrite main, the default branch of origin"),
        "{text}"
    );
    assert_eq!(s.origin.tip("main"), s.ws.commit);
}

#[test]
fn a_git_push_that_origin_rejects_is_not_called_stale() {
    let s = Setup::new();
    s.bookmark("feature", "one");
    let hook = s.origin.dir.join("hooks/pre-receive");
    std::fs::write(&hook, "#!/bin/sh\nexit 1\n").unwrap();
    std::fs::set_permissions(&hook, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
    let (ok, text) = s.jj(&["motte", "push", "-b", "feature"]);
    assert!(!ok && text.contains("origin rejected feature"), "{text}");
}

#[test]
fn a_git_push_to_an_origin_that_cannot_be_reached_is_a_network_failure() {
    let s = Setup::new();
    s.bookmark("feature", "one");
    let env = [
        ("GIT_CONFIG_COUNT", "1"),
        (
            "GIT_CONFIG_KEY_0",
            "url.file:///nonexistent/origin.git.insteadOf",
        ),
        ("GIT_CONFIG_VALUE_0", URL),
    ];
    let (ok, text) =
        s.f.jj_try(&s.ws.mount, &["motte", "push", "-b", "feature"], &env);
    assert!(!ok && text.contains("git ls-remote failed"), "{text}");
}

#[test]
fn a_git_fetch_writes_the_new_commits_to_the_daemon_and_records_the_bookmark() {
    let s = Setup::new();
    let held: Vec<String> =
        s.f.daemon
            .state
            .lock()
            .unwrap()
            .objects
            .keys()
            .cloned()
            .collect();
    let tree = s.f.tree(&[("a", "1"), ("b", "2"), ("c", "3")].into());
    let parent = CommitId::try_from_hex(&s.ws.commit).unwrap();
    let topic = s.f.commit_on(&[parent], tree, 2);
    s.origin.take_objects(&s.f);
    git(
        &s.origin.dir,
        &["update-ref", "refs/heads/topic", &topic],
        None,
    );
    s.f.daemon
        .state
        .lock()
        .unwrap()
        .objects
        .retain(|sha, _| held.contains(sha));
    let (ok, text) = s.jj(&["motte", "fetch", "-b", "topic"]);
    assert!(ok && text.contains("topic: new ->"), "{text}");
    assert!(
        s.f.daemon
            .state
            .lock()
            .unwrap()
            .objects
            .contains_key(&topic),
        "the daemon lacks the commit"
    );
    let got = s.f.jj(
        &s.ws.mount,
        &["log", "-r", "topic@origin", "--no-graph", "-T", "commit_id"],
    );
    assert_eq!(got, topic);
}

#[test]
fn a_git_fetch_without_names_takes_only_the_default_branch_and_the_tracked_ones() {
    let s = Setup::new();
    let lines: String = (0..150)
        .map(|i| format!("{} refs/heads/b{i:03}\n", s.ws.commit))
        .collect();
    std::fs::write(s.origin.dir.join("packed-refs"), lines).unwrap();
    let (ok, text) = s.jj(&["motte", "fetch"]);
    assert!(ok && !text.contains("bookmarks;"), "{text}");
    assert_eq!(remote_names(&s), ["main"]);
}

fn remote_names(s: &Setup) -> Vec<String> {
    let listed = s.f.jj(
        &s.ws.mount,
        &[
            "bookmark",
            "list",
            "-a",
            "-T",
            "name ++ \"@\" ++ remote ++ \"\\n\"",
        ],
    );
    listed
        .lines()
        .filter_map(|l| l.strip_suffix("@origin"))
        .map(str::to_owned)
        .collect()
}

fn many_branches(s: &Setup, count: usize) {
    let lines: String = (0..count)
        .map(|i| format!("{} refs/heads/b{i:03}\n", s.ws.commit))
        .collect();
    std::fs::write(s.origin.dir.join("packed-refs"), lines).unwrap();
}

fn origin_commit(s: &Setup, parents: &[CommitId], seed: u32) -> String {
    let tree = s.f.tree(&[("a", "1"), ("b", "2"), ("c", "3")].into());
    let id = s.f.commit_on(parents, tree, seed);
    s.origin.take_objects(&s.f);
    id
}

#[test]
fn a_git_fetch_brings_only_the_blobs_that_the_daemon_lacks() {
    let s = Setup::new();
    let moved = origin_commit(&s, &[CommitId::try_from_hex(&s.ws.commit).unwrap()], 2);
    git(
        &s.origin.dir,
        &["update-ref", "refs/heads/main", &moved],
        None,
    );
    let blob = |body: &str| motte_jj::ctl::hash_object(Kind::Blob, body.as_bytes()).to_string();
    s.f.daemon.state.lock().unwrap().objects.remove(&blob("3"));
    let (ok, text) = s.jj(&["motte", "fetch"]);
    assert!(ok, "{text}");
    assert!(
        s.f.daemon
            .state
            .lock()
            .unwrap()
            .objects
            .contains_key(&blob("3")),
        "the new blob did not reach the daemon: {text}"
    );
    let transport = s.ws.mount.join(".jj/repo/motte_git");
    let has = |body: &str| {
        std::process::Command::new("git")
            .env("GIT_NO_LAZY_FETCH", "1")
            .arg("--git-dir")
            .arg(&transport)
            .args(["cat-file", "-e", &blob(body)])
            .status()
            .unwrap()
            .success()
    };
    assert!(
        has("3") && !has("1"),
        "the transport repo holds a blob that did not change"
    );
}

/// A fetch diffs each new tree against the tree of its parent, which only the daemon holds on a
/// fresh workspace. Its plan and its write each walked that diff, so every old tree on a changed
/// path cost two daemon reads, one round trip each.
#[test]
fn a_git_fetch_reads_each_old_tree_from_the_daemon_once() {
    let base: BTreeMap<&str, &str> = [("a", "1"), ("x/y/z/f", "1")].into();
    let s = Setup::with_files(&base);
    let tree = s.f.tree(&[("a", "1"), ("x/y/z/f", "2")].into());
    let moved =
        s.f.commit_on(&[CommitId::try_from_hex(&s.ws.commit).unwrap()], tree, 2);
    s.origin.take_objects(&s.f);
    git(
        &s.origin.dir,
        &["update-ref", "refs/heads/main", &moved],
        None,
    );
    let old: Vec<String> = [
        s.f.tree(&[("y/z/f", "1")].into()),
        s.f.tree(&[("z/f", "1")].into()),
        s.f.tree(&[("f", "1")].into()),
    ]
    .iter()
    .map(|t| t.hex())
    .collect();
    let before = s.f.daemon.state.lock().unwrap().gets.len();
    let (ok, text) = s.jj(&["motte", "fetch"]);
    assert!(ok, "{text}");
    let st = s.f.daemon.state.lock().unwrap();
    for id in &old {
        let reads = st.gets[before..].iter().filter(|g| *g == id).count();
        assert_eq!(reads, 1, "old tree {id} read {reads} times from the daemon");
    }
}

/// A workspace whose origin moved to a commit that changes three directories, and their old trees.
fn three_changed_directories() -> (Setup, Vec<String>) {
    let s = Setup::with_files(&[("x/f", "x"), ("y/f", "y"), ("z/f", "z")].into());
    let tree = s.f.tree(&[("x/f", "1"), ("y/f", "2"), ("z/f", "3")].into());
    let base = CommitId::try_from_hex(&s.ws.commit).unwrap();
    let moved = s.f.commit_on(&[base], tree, 2);
    s.origin.take_objects(&s.f);
    let main = ["update-ref", "refs/heads/main", &moved];
    git(&s.origin.dir, &main, None);
    let old = ["x", "y", "z"].map(|body| s.f.tree(&[("f", body)].into()).hex());
    (s, old.to_vec())
}

/// The old trees of a fetch are far from the daemon of a fresh workspace, so a fetch that changes
/// many directories waited for one round trip after the other.
#[test]
fn a_git_fetch_reads_the_old_trees_of_one_level_together() {
    let (s, old) = three_changed_directories();
    {
        let mut st = s.f.daemon.state.lock().unwrap();
        st.hold_gets = old.len();
        st.delay_only = old;
    }
    let mut env = s.origin.env();
    env.push(("MOTTE_RESTORE_PREFETCH".into(), "8".into()));
    let env: Vec<(&str, &str)> = env.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
    let (ok, text) = s.f.jj_try(&s.ws.mount, &["motte", "fetch"], &env);
    assert!(ok, "{text}");
    let st = s.f.daemon.state.lock().unwrap();
    assert_eq!(st.reads_peak.get("get"), Some(&3), "old trees in flight");
}

/// The read ahead of a fetch leaves errors to the passes after it, but the daemon can answer the
/// second read from a cache, and the fetch then records commits under a claim that it lost.
#[test]
fn a_git_fetch_whose_read_ahead_loses_the_claim_ends_as_claim_lost() {
    let (s, old) = three_changed_directories();
    s.f.daemon.state.lock().unwrap().fail_get_once = Some((old[1].clone(), "vcs_claim_lost"));
    let (ok, text) = s.jj(&["motte", "fetch"]);
    assert!(
        !ok && text.contains("lost its claim on the op log; nothing was fetched"),
        "{text}"
    );
}

/// The importer of a repo often stores a commit before a workspace fetches it. A fetch then read
/// each of its blobs whole, one at a time, only to learn that the daemon holds them.
#[test]
fn a_git_fetch_does_not_read_a_blob_that_the_daemon_answered_present() {
    let s = Setup::new();
    let moved = origin_commit(&s, &[CommitId::try_from_hex(&s.ws.commit).unwrap()], 2);
    let main = ["update-ref", "refs/heads/main", &moved];
    git(&s.origin.dir, &main, None);
    let before = s.f.daemon.state.lock().unwrap().gets.len();
    let (ok, text) = s.jj(&["motte", "fetch"]);
    assert!(ok, "{text}");
    let blob = motte_jj::ctl::hash_object(Kind::Blob, b"3").to_string();
    let st = s.f.daemon.state.lock().unwrap();
    assert!(st.ops["has"] > 0 && !st.gets[before..].contains(&blob));
}

/// An origin and a store that both hold three commits on a branch and one that a merge brings in.
struct Ahead {
    s: Setup,
    side: String,
    tip: String,
}

impl Ahead {
    fn new() -> Self {
        let s = Setup::with_files(&[("x/f", "x"), ("y/f", "y")].into());
        let on = |parents: &[&String], files: &[(&str, &str)], seed| {
            let parents = parents.iter().map(|p| CommitId::try_from_hex(p).unwrap());
            let tree = s.f.tree(&files.iter().copied().collect());
            s.f.commit_on(&parents.collect::<Vec<_>>(), tree, seed)
        };
        let first = on(&[&s.ws.commit], &[("x/f", "first"), ("y/f", "y")], 2);
        let side = [("s/g", "side"), ("x/f", "x"), ("y/f", "y")];
        let side = on(&[&s.ws.commit], &side, 3);
        let merge = [("s/g", "both"), ("x/f", "first"), ("y/f", "y")];
        let merge = on(&[&first, &side], &merge, 4);
        let tip = [("s/g", "both"), ("x/f", "x"), ("y/f", "tip")];
        let tip = on(&[&merge], &tip, 5);
        s.origin.take_objects(&s.f);
        let main = ["update-ref", "refs/heads/main", &tip];
        git(&s.origin.dir, &main, None);
        Self { s, side, tip }
    }

    fn state(&self) -> std::sync::MutexGuard<'_, common::State> {
        self.s.f.daemon.state.lock().unwrap()
    }

    fn drop_blob(&self, body: &str) {
        let id = motte_jj::ctl::hash_object(Kind::Blob, body.as_bytes());
        self.state().objects.remove(&id.to_string()).unwrap();
    }

    fn tree(&self, body: &str) -> String {
        self.s.f.tree(&[("f", body)].into()).hex()
    }

    /// Fetches `main`, and returns the `path` and the `reason` of the span.
    fn fetch(&self) -> (bool, String, String) {
        self.fetch_with(&[])
    }

    fn fetch_with(&self, extra: &[(&str, &str)]) -> (bool, String, String) {
        let (url, posts) = common::collector();
        let mut env = self.s.origin.env();
        env.push(("OTEL_EXPORTER_OTLP_ENDPOINT".to_owned(), url));
        let mut env: Vec<(&str, &str)> =
            env.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
        env.extend(extra);
        let args = ["motte", "fetch", "-b", "main"];
        let (ok, text) = self.s.f.jj_try(&self.s.ws.mount, &args, &env);
        let body = posts.recv().expect("no OTLP request");
        let attrs = common::span_attrs(&body, "jj.fetch").expect("no jj.fetch span");
        let of = |k: &str| attrs.get(k).cloned().unwrap_or_default();
        (ok, text, format!("{} {}", of("path"), of("reason")))
    }

    fn recorded(&self) -> String {
        let m = &self.s.ws.mount;
        let args = ["log", "-r", "main@origin", "--no-graph", "-T", "commit_id"];
        self.s.f.jj(m, &args)
    }
}

/// An importer or another workspace often stores a commit before a workspace fetches it, and the
/// fetch then asked origin for objects that the store holds.
#[test]
fn a_git_fetch_takes_the_commits_that_the_store_proves_to_hold_without_git() {
    let a = Ahead::new();
    let (ok, text, path) = a.fetch();
    assert!(ok, "{text}");
    assert_eq!((path.trim(), a.recorded()), ("store", a.tip.clone()));
    assert!(text.contains("Fetched 4 commits"), "{text}");
    let transport =
        a.s.ws
            .mount
            .join(".jj/repo/motte_git/refs/motte/origin/main");
    assert!(!transport.exists(), "git fetched the tip: {text}");
}

/// A commit in the store proves nothing about its trees and blobs. Whatever the store does not prove
/// comes from origin, and no commit is recorded whose tree or blob the store still lacks.
#[test]
fn a_git_fetch_asks_origin_for_what_the_store_does_not_prove() {
    type Break = fn(&Ahead);
    let cases: [(&str, Break); 10] = [
        ("git not_held", |a| {
            a.state().objects.remove(&a.tip).unwrap();
        }),
        ("git missing", |a| {
            let id = a.tree("first");
            a.state().cached_only.insert(id);
        }),
        ("git old_daemon", |a| {
            a.state().unsupported.insert("has".into());
        }),
        ("git shallow", |a| {
            a.state().objects.remove(&a.side).unwrap();
        }),
        ("git missing", |a| a.drop_blob("tip")),
        ("git missing", |a| a.drop_blob("first")),
        ("git missing", |a| a.drop_blob("side")),
        ("git missing", |a| {
            let id = a.tree("first");
            a.state().objects.remove(&id).unwrap();
        }),
        ("git missing", |a| {
            a.state().fail_get_once = Some((a.tree("tip"), "vcs_not_found"));
        }),
        ("git daemon", |a| {
            a.state().fail_get_once = Some((a.tree("tip"), "vcs_busy"));
        }),
    ];
    std::thread::scope(|scope| {
        for (n, (want, broken)) in cases.into_iter().enumerate() {
            scope.spawn(move || {
                let a = Ahead::new();
                let whole: Vec<String> = a.state().objects.keys().cloned().collect();
                broken(&a);
                let (ok, text, path) = a.fetch();
                assert!(ok, "case {n}: {text}");
                assert_eq!((path.as_str(), a.recorded()), (want, a.tip.clone()), "{n}");
                let st = a.state();
                let lost: Vec<_> = whole
                    .iter()
                    .filter(|id| !st.objects.contains_key(*id) || st.cached_only.contains(*id))
                    .collect();
                assert!(lost.is_empty(), "case {n} recorded without {lost:?}");
            });
        }
    });
}

/// The walk of the store fell back to single reads after any failure, a lost claim included.
#[test]
fn a_git_fetch_whose_proof_loses_the_claim_ends_as_claim_lost() {
    for walk in [false, true] {
        let a = Ahead::new();
        let id = a.tree("tip");
        if walk {
            let lost = ("walk".to_owned(), "vcs_claim_lost".to_owned());
            a.state().failing.extend([lost]);
        } else {
            a.state().fail_get_once = Some((id, "vcs_claim_lost"));
        }
        let (ok, text, _) = a.fetch();
        assert!(!ok && text.contains("lost its claim"), "{walk}: {text}");
        a.state().failing.clear();
        assert_eq!(a.recorded(), a.s.ws.commit);
    }
}

#[test]
fn a_git_fetch_whose_proof_has_no_time_left_asks_origin() {
    let a = Ahead::new();
    let (ok, text, path) = a.fetch_with(&[("MOTTE_FETCH_PROOF_SECONDS", "0")]);
    assert!(ok, "{text}");
    assert_eq!((path.as_str(), a.recorded()), ("git slow", a.tip.clone()));
}

/// Git sends the tip, and the store has the commits below it. The fetch took those on trust, and
/// recorded a commit whose tree or blob the store lacks.
#[test]
fn a_git_fetch_proves_the_older_commits_that_it_takes_from_the_store() {
    type Break = fn(&Ahead);
    let cases: [Break; 4] = [
        |a| a.drop_blob("first"),
        |a| a.drop_blob("side"),
        |a| {
            let id = a.tree("first");
            a.state().objects.remove(&id).unwrap();
        },
        |a| {
            let id = a.tree("first");
            a.state().cached_only.insert(id);
        },
    ];
    for (n, broken) in cases.into_iter().enumerate() {
        let a = Ahead::new();
        let whole: Vec<String> = a.state().objects.keys().cloned().collect();
        a.state().objects.remove(&a.tip).unwrap();
        broken(&a);
        let (ok, text, path) = a.fetch();
        assert!(ok, "case {n}: {text}");
        assert_eq!(
            (path.as_str(), a.recorded()),
            ("git not_held", a.tip.clone())
        );
        let st = a.state();
        let lost = |id: &&String| !st.objects.contains_key(*id) || st.cached_only.contains(*id);
        let lost: Vec<_> = whole.iter().filter(lost).collect();
        assert!(lost.is_empty(), "case {n} recorded without {lost:?}");
    }
}

/// An origin that is shallow itself cannot send the commit whose blobs the store lacks. The fetch
/// took that commit from the store at its last attempt, and compared the tip with its tree.
#[test]
fn a_git_fetch_from_a_shallow_origin_records_no_commit_that_the_store_holds_in_part() {
    let a = Ahead::new();
    std::fs::write(a.s.origin.dir.join("shallow"), format!("{}\n", a.tip)).unwrap();
    a.drop_blob("side");
    a.drop_blob("both");
    let (ok, text, path) = a.fetch();
    assert!(ok, "{text}");
    assert_eq!(
        (path.as_str(), a.recorded()),
        ("git missing", a.tip.clone())
    );
    let both = motte_jj::ctl::hash_object(Kind::Blob, b"both").to_string();
    assert!(a.state().objects.contains_key(&both), "{text}");
    let m = &a.s.ws.mount;
    let history = [
        "log",
        "-r",
        "::main@origin",
        "--no-graph",
        "-T",
        "commit_id ++ \" \"",
    ];
    let history = a.s.f.jj(m, &history);
    assert_eq!(history.split_whitespace().next(), Some(a.tip.as_str()));
    assert!(!history.contains(&a.side), "recorded in part: {history}");
}

#[test]
fn a_git_fetch_from_an_origin_that_refuses_blob_wants_falls_back_to_the_heads() {
    let s = Setup::new();
    git(
        &s.origin.dir,
        &["config", "uploadpack.allowAnySHA1InWant", "false"],
        None,
    );
    let moved = origin_commit(&s, &[CommitId::try_from_hex(&s.ws.commit).unwrap()], 2);
    git(
        &s.origin.dir,
        &["update-ref", "refs/heads/main", &moved],
        None,
    );
    let blob = motte_jj::ctl::hash_object(Kind::Blob, b"3").to_string();
    s.f.daemon.state.lock().unwrap().objects.remove(&blob);
    let (ok, text) = s.jj(&["motte", "fetch"]);
    assert!(ok, "{text}");
    assert!(
        s.f.daemon.state.lock().unwrap().objects.contains_key(&blob),
        "{text}"
    );
}

#[test]
fn a_git_fetch_of_a_merge_stores_the_blobs_of_its_second_parent() {
    let s = Setup::new();
    let held: Vec<String> =
        s.f.daemon
            .state
            .lock()
            .unwrap()
            .objects
            .keys()
            .cloned()
            .collect();
    let base = CommitId::try_from_hex(&s.ws.commit).unwrap();
    let side_tree = s.f.tree(&[("a", "1"), ("b", "2"), ("d", "4")].into());
    let side =
        CommitId::try_from_hex(s.f.commit_on(std::slice::from_ref(&base), side_tree, 5)).unwrap();
    let first = CommitId::try_from_hex(origin_commit(&s, &[base], 2)).unwrap();
    let tree =
        s.f.tree(&[("a", "1"), ("b", "2"), ("c", "3"), ("d", "4")].into());
    let merge = s.f.commit_on(&[first, side], tree, 6);
    s.origin.take_objects(&s.f);
    s.f.daemon
        .state
        .lock()
        .unwrap()
        .objects
        .retain(|sha, _| held.contains(sha));
    git(
        &s.origin.dir,
        &["update-ref", "refs/heads/main", &merge],
        None,
    );
    let (ok, text) = s.jj(&["motte", "fetch"]);
    assert!(ok, "{text}");
    let st = s.f.daemon.state.lock().unwrap();
    for body in ["3", "4"] {
        let id = motte_jj::ctl::hash_object(Kind::Blob, body.as_bytes()).to_string();
        assert!(
            st.objects.contains_key(&id),
            "blob {body} is missing: {text}"
        );
    }
}

#[test]
fn a_git_fetch_without_names_takes_main_when_head_names_no_branch() {
    let s = Setup::new();
    many_branches(&s, 150);
    git(
        &s.origin.dir,
        &["symbolic-ref", "HEAD", "refs/heads/gone"],
        None,
    );
    let moved = origin_commit(&s, &[CommitId::try_from_hex(&s.ws.commit).unwrap()], 2);
    git(
        &s.origin.dir,
        &["update-ref", "refs/heads/main", &moved],
        None,
    );
    let (ok, text) = s.jj(&["motte", "fetch"]);
    assert!(ok, "{text}");
    let got = s.f.jj(
        &s.ws.mount,
        &["log", "-r", "main@origin", "--no-graph", "-T", "commit_id"],
    );
    assert_eq!(got, moved, "{text}");
}

#[test]
fn a_git_fetch_without_names_takes_the_tracked_bookmarks_and_not_the_others() {
    let s = Setup::new();
    many_branches(&s, 150);
    let (ok, text) = s.jj(&["motte", "fetch", "-b", "b149"]);
    assert!(ok, "{text}");
    let moved = origin_commit(&s, &[CommitId::try_from_hex(&s.ws.commit).unwrap()], 2);
    git(
        &s.origin.dir,
        &["update-ref", "refs/heads/b149", &moved],
        None,
    );
    let (ok, text) = s.jj(&["motte", "fetch"]);
    assert!(ok && text.contains("b149: "), "{text}");
    assert!(!remote_names(&s).contains(&"b000".to_owned()));
    let got = s.f.jj(
        &s.ws.mount,
        &["log", "-r", "b149@origin", "--no-graph", "-T", "commit_id"],
    );
    assert_eq!(got, moved);
}

fn wrapped_git(s: &Setup, on_others: &str) -> Vec<(String, String)> {
    let bin = s.f.dir.path().join("wrapbin");
    std::fs::create_dir(&bin).unwrap();
    let wrapper = bin.join("git");
    std::fs::write(
        &wrapper,
        format!("#!/bin/sh\ncase \"$*\" in *fetch*refs/heads/b0*) {on_others};; esac\nexec /usr/bin/env -S PATH=\"$REAL_PATH\" git \"$@\"\n"),
    )
    .unwrap();
    std::fs::set_permissions(
        &wrapper,
        std::os::unix::fs::PermissionsExt::from_mode(0o755),
    )
    .unwrap();
    let real = std::env::var("PATH").unwrap();
    let mut env = s.origin.env();
    env.extend([
        ("PATH".into(), format!("{}:{real}", bin.display())),
        ("REAL_PATH".into(), real),
        ("MOTTE_FETCH_EXTRA_SECONDS".into(), "1".into()),
    ]);
    env
}

#[test]
fn a_git_fetch_without_names_records_the_default_branch_when_the_tracked_ones_time_out() {
    let s = Setup::new();
    many_branches(&s, 10);
    let (ok, text) = s.jj(&["motte", "fetch", "-b", "b000"]);
    assert!(ok, "{text}");
    let ahead = origin_commit(&s, &[CommitId::try_from_hex(&s.ws.commit).unwrap()], 3);
    git(
        &s.origin.dir,
        &["update-ref", "refs/heads/b000", &ahead],
        None,
    );
    let moved = origin_commit(&s, &[CommitId::try_from_hex(&s.ws.commit).unwrap()], 2);
    git(
        &s.origin.dir,
        &["update-ref", "refs/heads/main", &moved],
        None,
    );
    let env = wrapped_git(&s, "sleep 30");
    let env: Vec<(&str, &str)> = env.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
    let (ok, text) = s.f.jj_try(&s.ws.mount, &["motte", "fetch"], &env);
    assert!(
        ok && text.contains("stopped fetching the bookmarks that you track after 1 seconds"),
        "{text}"
    );
    let got = s.f.jj(
        &s.ws.mount,
        &["log", "-r", "main@origin", "--no-graph", "-T", "commit_id"],
    );
    assert_eq!(got, moved);
    assert_eq!(remote_names(&s), ["b000", "main"]);
    let kept = s.f.jj(
        &s.ws.mount,
        &["log", "-r", "b000@origin", "--no-graph", "-T", "commit_id"],
    );
    assert_eq!(kept, s.ws.commit, "the bookmark that timed out moved");
}

#[test]
fn a_git_fetch_without_names_names_the_default_branch_when_the_tracked_ones_fail() {
    let s = Setup::new();
    many_branches(&s, 10);
    let (ok, text) = s.jj(&["motte", "fetch", "-b", "b000"]);
    assert!(ok, "{text}");
    let ahead = origin_commit(&s, &[CommitId::try_from_hex(&s.ws.commit).unwrap()], 3);
    git(
        &s.origin.dir,
        &["update-ref", "refs/heads/b000", &ahead],
        None,
    );
    let moved = origin_commit(&s, &[CommitId::try_from_hex(&s.ws.commit).unwrap()], 2);
    git(
        &s.origin.dir,
        &["update-ref", "refs/heads/main", &moved],
        None,
    );
    let env = wrapped_git(&s, "exit 1");
    let env: Vec<(&str, &str)> = env.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
    let (ok, text) = s.f.jj_try(&s.ws.mount, &["motte", "fetch"], &env);
    assert!(!ok && text.contains("fetched main before it"), "{text}");
}

#[test]
fn a_git_fetch_without_names_stops_the_tracked_bookmarks_at_200_commits() {
    let s = Setup::new();
    git(
        &s.origin.dir,
        &["update-ref", "refs/heads/old", &s.ws.commit],
        None,
    );
    let (ok, text) = s.jj(&["motte", "fetch", "-b", "old"]);
    assert!(ok, "{text}");
    let held: Vec<String> =
        s.f.daemon
            .state
            .lock()
            .unwrap()
            .objects
            .keys()
            .cloned()
            .collect();
    let tree = s.f.tree(&[("a", "1"), ("b", "2"), ("c", "3")].into());
    let mut tip =
        s.f.commit_on(&[CommitId::from_bytes(&[0; 20])], tree.clone(), 1000);
    for i in 1..300 {
        tip = s.f.commit_on(
            &[CommitId::try_from_hex(&tip).unwrap()],
            tree.clone(),
            1000 + i,
        );
    }
    s.origin.take_objects(&s.f);
    s.f.daemon
        .state
        .lock()
        .unwrap()
        .objects
        .retain(|sha, _| held.contains(sha));
    git(&s.origin.dir, &["update-ref", "refs/heads/old", &tip], None);
    let (ok, text) = s.jj(&["motte", "fetch"]);
    assert!(ok, "{text}");
    let listed = s.f.jj(
        &s.ws.mount,
        &[
            "log",
            "-r",
            "::old@origin",
            "--no-graph",
            "-T",
            "commit_id ++ \"\\n\"",
        ],
    );
    assert!(listed.lines().count() <= 202, "{}", listed.lines().count());
}

#[test]
fn a_git_fetch_without_names_keeps_a_local_commit_that_a_later_step_fetches_as_history() {
    let s = Setup::new();
    let topic = s.bookmark("topic", "x");
    let (ok, text) = s.jj(&["motte", "push", "-b", "topic"]);
    assert!(ok, "{text}");
    let change = s.f.jj(
        &s.ws.mount,
        &[
            "log",
            "-r",
            "topic",
            "--no-graph",
            "-T",
            "change_id.normal_hex()",
        ],
    );
    let base = CommitId::try_from_hex(&s.ws.commit).unwrap();
    let moved = origin_commit(&s, &[base], 7);
    let landed = s.f.commit_with_change(
        &[CommitId::try_from_hex(&moved).unwrap()],
        s.f.tree(&[("a", "x"), ("b", "2"), ("c", "3")].into()),
        jj_lib::backend::ChangeId::try_from_hex(&change).unwrap(),
        "topic\n",
    );
    let child = origin_commit(&s, &[CommitId::try_from_hex(&topic).unwrap()], 9);
    git(
        &s.origin.dir,
        &["update-ref", "refs/heads/main", &landed],
        None,
    );
    git(
        &s.origin.dir,
        &["update-ref", "refs/heads/topic", &child],
        None,
    );
    let (ok, text) = s.jj(&["motte", "fetch"]);
    assert!(ok && !text.contains("landed as"), "{text}");
    let history = s.f.jj(
        &s.ws.mount,
        &[
            "log",
            "-r",
            "::topic",
            "--no-graph",
            "-T",
            "commit_id ++ \"\\n\"",
        ],
    );
    assert!(
        history.lines().any(|l| l == topic),
        "the pushed commit was hidden: {history}"
    );
}

#[test]
fn a_git_push_that_loses_its_claim_sends_nothing_to_origin() {
    let s = Setup::new();
    s.bookmark("feature", "one");
    s.f.daemon
        .state
        .lock()
        .unwrap()
        .failing
        .insert("opheads".into(), "vcs_claim_lost".into());
    let (ok, text) = s.jj(&["motte", "push", "-b", "feature"]);
    assert!(
        !ok && text.contains("lost its claim on the op log; nothing was pushed"),
        "{text}"
    );
    let refs = git(&s.origin.dir, &["for-each-ref", "refs/heads/feature"], None);
    assert!(
        refs.is_empty(),
        "a push without its claim reached origin: {refs}"
    );
}

#[test]
fn a_git_fetch_whose_object_writes_lose_the_claim_ends_as_claim_lost_not_network() {
    let s = Setup::new();
    let tree = s.f.tree(&[("a", "1"), ("b", "2"), ("c", "3")].into());
    let parent = CommitId::try_from_hex(&s.ws.commit).unwrap();
    let topic = s.f.commit_on(&[parent], tree, 2);
    s.origin.take_objects(&s.f);
    git(
        &s.origin.dir,
        &["update-ref", "refs/heads/topic", &topic],
        None,
    );
    s.f.daemon.state.lock().unwrap().objects.remove(&topic);
    s.f.daemon
        .state
        .lock()
        .unwrap()
        .failing
        .insert("putbatch".into(), "vcs_claim_lost".into());
    let (ok, text) = s.jj(&["motte", "fetch", "-b", "topic"]);
    assert!(
        !ok && text.contains("lost its claim on the op log; nothing was fetched"),
        "{text}"
    );
}

#[test]
fn a_git_fetch_without_names_warns_when_the_cap_drops_a_tracked_bookmark() {
    let s = Setup::new();
    many_branches(&s, 102);
    let names: Vec<String> = (0..100).map(|i| format!("b{i:03}")).collect();
    let mut args = vec!["motte", "fetch"];
    for n in &names {
        args.extend(["-b", n]);
    }
    let (ok, text) = s.jj(&args);
    assert!(ok, "{text}");
    let ahead = origin_commit(&s, &[CommitId::try_from_hex(&s.ws.commit).unwrap()], 3);
    for n in ["b098", "b099"] {
        git(
            &s.origin.dir,
            &["update-ref", &format!("refs/heads/{n}"), &ahead],
            None,
        );
    }
    let (ok, text) = s.jj(&["motte", "fetch"]);
    assert!(ok && !text.contains("bookmarks;"), "{text}");
    let at = |name: &str| {
        s.f.jj(
            &s.ws.mount,
            &["log", "-r", name, "--no-graph", "-T", "commit_id"],
        )
    };
    assert_eq!(
        at("b098@origin"),
        ahead,
        "a tracked bookmark inside the cap was not fetched"
    );
    assert_eq!(
        at("b099@origin"),
        s.ws.commit,
        "the bookmark that the cap drops moved"
    );
    assert_eq!(
        at("main@origin"),
        s.ws.commit,
        "the default branch is missing"
    );
}

/// Catches a push span that lacks the stages of a git push, which is where the long pushes go.
#[test]
fn the_span_of_a_git_push_carries_its_stages_and_counts() {
    let s = Setup::new();
    s.bookmark("feature", "one");
    let (url, posts) = common::collector();
    let mut env = s.origin.env();
    env.push(("OTEL_EXPORTER_OTLP_ENDPOINT".to_owned(), url));
    let env: Vec<(&str, &str)> = env.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
    let (ok, text) =
        s.f.jj_try(&s.ws.mount, &["motte", "push", "-b", "feature"], &env);
    assert!(ok, "{text}");
    let body = posts.recv().expect("no OTLP request");
    for name in [
        "workspace_us",
        "plan_us",
        "remote_us",
        "copy_us",
        "send_us",
        "record_us",
        "total_us",
        "commits",
        "copied_objects",
    ] {
        assert!(
            body.windows(name.len()).any(|w| w == name.as_bytes()),
            "no {name} in the push span"
        );
    }
}

#[test]
fn a_git_push_reads_the_op_heads_at_load_and_before_the_send_and_swaps_them_once() {
    let s = Setup::new();
    s.bookmark("feature", "one");
    let before = s.f.daemon.ops("opheads");
    let (ok, text) = s.jj(&["motte", "push", "-b", "feature"]);
    assert!(ok, "{text}");
    assert_eq!(
        s.f.daemon.ops("opheads") - before,
        3,
        "the load read, the claim probe before the send and the swap"
    );
}

#[test]
fn a_git_push_of_a_bookmark_origin_holds_but_does_not_track_stops_when_its_claim_is_lost() {
    let s = Setup::new();
    s.bookmark("feature", "one");
    assert!(s.jj(&["motte", "push", "-b", "feature"]).0);
    assert!(s.jj(&["bookmark", "untrack", "feature@origin"]).0);
    {
        let mut st = s.f.daemon.state.lock().unwrap();
        st.log.clear();
        st.fail_after = Some(("get".into(), "opheads".into(), "vcs_claim_lost".into()));
    }
    let (ok, text) = s.jj(&["motte", "push", "-b", "feature"]);
    assert!(!ok && text.contains("lost its claim"), "{text}");
    let log = s.f.daemon.state.lock().unwrap().log.clone();
    assert!(
        !log.iter().any(|o| o == "putop" || o == "commitsmall"),
        "a push without its claim recorded: {log:?}"
    );
}

#[derive(Clone, Copy, Debug)]
enum Left {
    /// The history moved off it, but the op log still knows it.
    History,
    /// `jj op abandon` then dropped the operations that knew it.
    OpLog,
    /// The `.jj` was lost before the store had an op head, so the flush starts a new op log.
    Repo,
}

fn leave_base(s: &Setup, how: Left) {
    let jj = |args: &[&str]| s.f.jj(&s.ws.mount, args);
    if let Left::Repo = how {
        std::fs::remove_dir_all(&s.ws.jj_root).unwrap();
        s.f.daemon.state.lock().unwrap().opheads = Some((0, vec![]));
        return;
    }
    jj(&["bookmark", "forget", "--include-remotes", "main"]);
    jj(&["new", "root()"]);
    jj(&["abandon", "--ignore-immutable", &s.ws.commit]);
    if let Left::OpLog = how {
        jj(&["op", "abandon", "..@-"]);
    }
}

fn restore_elsewhere(s: &Setup) -> (PathBuf, String) {
    let text = s.f.jj(&s.ws.mount, &["motte", "flush"]);
    let line = text.lines().rfind(|l| l.starts_with('{')).unwrap();
    let out: serde_json::Value = serde_json::from_str(line).unwrap();
    let (commit, op) = (out["commit"].as_str().unwrap(), out["op"].as_str().unwrap());
    let mut st = s.f.daemon.state.lock().unwrap();
    st.base_tree = String::from_utf8(st.objects[commit].1[5..45].to_vec()).unwrap();
    drop(st);
    let (mount, root) = (s.f.dir.path().join("mount2"), s.f.dir.path().join("root2"));
    std::fs::create_dir(&mount).unwrap();
    let mut args = vec!["motte", "restore", "--commit", commit, "--op", op];
    args.extend(["--sock", s.f.daemon.path().to_str().unwrap()]);
    args.extend(["--mount", mount.to_str().unwrap()]);
    args.extend(["--jj-root", root.to_str().unwrap()]);
    args.extend(["--base", &s.ws.commit, "--origin-url", URL]);
    args.extend(["--origin-branch", "main"]);
    let text = s.f.jj(&mount, &args);
    (mount, text)
}

/// Catches a restore that fails for good, because it points the absent bookmarks of the start
/// branch at a base that the index of the flushed head lacks, and one that leaves them absent
/// although the index holds the base.
#[test]
fn a_restore_sets_the_start_branch_at_the_base_only_when_the_index_holds_it() {
    for how in [Left::History, Left::OpLog, Left::Repo] {
        let s = Setup::new();
        leave_base(&s, how);
        let (mount, text) = restore_elsewhere(&s);
        let env = s.origin.env();
        let env: Vec<(&str, &str)> = env.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
        let jj = |args: &[&str]| s.f.jj_env(&mount, args, &env);
        let main = || {
            jj(&[
                "bookmark",
                "list",
                "-a",
                "-T",
                "normal_target.commit_id()",
                "main",
            ])
        };
        let both = s.ws.commit.repeat(2);
        if let Left::History = how {
            assert_eq!(main(), both, "{how:?}: {text}");
            continue;
        }
        assert!(text.contains("`jj motte fetch -b main` sets it"), "{text}");
        assert!(!main().contains(&s.ws.commit), "{how:?}");
        for args in [
            &["st"][..],
            &["log"],
            &["new"],
            &["motte", "fetch", "-b", "main"],
        ] {
            jj(args);
        }
        assert_eq!(main(), both, "{how:?}: the fetch did not set main");
    }
}
