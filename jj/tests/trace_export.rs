//! The export of the trace of a command to an HTTPS endpoint. The command hands its spans to a
//! detached copy of itself, so each test waits on a channel for the request, never on the clock.

mod common;

use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::process::Command;
use std::sync::Arc;
use std::sync::mpsc::{Receiver, channel};

struct Tls {
    dir: tempfile::TempDir,
    config: Arc<rustls::ServerConfig>,
}

fn tls() -> Tls {
    let ck =
        rcgen::generate_simple_self_signed(vec!["127.0.0.1".into(), "localhost".into()]).unwrap();
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("ca.pem"), ck.cert.pem()).unwrap();
    let key = rustls::pki_types::PrivateKeyDer::try_from(ck.signing_key.serialize_der()).unwrap();
    let config = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(vec![ck.cert.der().clone()], key)
        .unwrap();
    Tls {
        dir,
        config: Arc::new(config),
    }
}

/// Reads one head and returns it with the body that its `content-length` names.
fn read_request(r: &mut impl BufRead) -> (String, Vec<u8>) {
    let (mut head, mut len) = (String::new(), 0);
    loop {
        let mut line = String::new();
        r.read_line(&mut line).unwrap();
        if let Some(v) = line.to_ascii_lowercase().strip_prefix("content-length:") {
            len = v.trim().parse().unwrap();
        }
        if line.trim().is_empty() {
            break;
        }
        head += &line;
    }
    let mut body = vec![0; len];
    r.read_exact(&mut body).unwrap();
    (head, body)
}

/// Serves one HTTPS request. It sends the request, then answers when `release` closes.
fn serve(tls: &Tls, release: Receiver<()>) -> (u16, Receiver<(String, Vec<u8>)>) {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    let (tx, rx) = channel();
    let config = tls.config.clone();
    std::thread::spawn(move || {
        let conn = rustls::ServerConnection::new(config).unwrap();
        let mut s = rustls::StreamOwned::new(conn, l.accept().unwrap().0);
        let req = read_request(&mut BufReader::new(&mut s));
        tx.send(req).unwrap();
        let _ = release.recv();
        let _ = s.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n");
    });
    (port, rx)
}

/// Runs `jj version` with the endpoint. It returns after the command exited and closed its pipes.
fn jj(tls: &Tls, endpoint: &str, env: &[(&str, &str)]) -> std::process::Output {
    let ca = tls.dir.path().join("ca.pem");
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_jj"));
    cmd.arg("version")
        .env("HOME", tls.dir.path())
        .env("SSL_CERT_FILE", ca)
        .env("OTEL_EXPORTER_OTLP_ENDPOINT", endpoint);
    for k in [
        "HTTPS_PROXY",
        "https_proxy",
        "NO_PROXY",
        "no_proxy",
        "ALL_PROXY",
        "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
        "OTEL_EXPORTER_OTLP_TRACES_HEADERS",
    ] {
        cmd.env_remove(k);
    }
    cmd.envs(env.iter().copied()).output().unwrap()
}

#[test]
fn an_https_endpoint_gets_the_command_span() {
    let t = tls();
    let (_hold, release) = channel::<()>();
    let (port, rx) = serve(&t, release);
    assert!(
        jj(
            &t,
            &format!("https://127.0.0.1:{port}"),
            &[("OTEL_EXPORTER_OTLP_HEADERS", "x-k=a%20b")]
        )
        .status
        .success()
    );
    let (head, body) = rx.recv().unwrap();
    assert!(head.starts_with("POST /v1/traces "), "{head}");
    assert!(head.contains("x-k: a b"), "{head}");
    assert!(body.windows(10).any(|w| w == b"jj.command"));
}

#[test]
fn a_command_ends_while_the_endpoint_holds_the_connection() {
    let t = tls();
    let (release_tx, release) = channel();
    let (port, rx) = serve(&t, release);
    let out = jj(&t, &format!("https://127.0.0.1:{port}"), &[]);
    assert!(out.status.success());
    rx.recv().unwrap();
    drop(release_tx);
}

#[test]
fn an_https_proxy_with_credentials_carries_the_request() {
    let t = tls();
    let (_hold, release) = channel::<()>();
    let (port, rx) = serve(&t, release);
    let proxy = TcpListener::bind("127.0.0.1:0").unwrap();
    let proxy_port = proxy.local_addr().unwrap().port();
    let (ptx, prx) = channel();
    std::thread::spawn(move || {
        let mut down = proxy.accept().unwrap().0;
        let (head, _) = read_request(&mut BufReader::new(&mut down));
        ptx.send(head).unwrap();
        down.write_all(b"HTTP/1.1 200 OK\r\n\r\n").unwrap();
        let up = TcpStream::connect(("127.0.0.1", port)).unwrap();
        let (mut a, mut b) = (down.try_clone().unwrap(), up.try_clone().unwrap());
        std::thread::spawn(move || std::io::copy(&mut a, &mut (&up)).unwrap());
        std::io::copy(&mut b, &mut down).unwrap();
    });
    let proxy_url = format!("http://u:p@127.0.0.1:{proxy_port}");
    jj(
        &t,
        &format!("https://localhost:{port}"),
        &[("HTTPS_PROXY", &proxy_url)],
    );
    let head = prx.recv().unwrap();
    assert!(
        head.starts_with(&format!("CONNECT localhost:{port} ")),
        "{head}"
    );
    assert!(
        head.to_ascii_lowercase()
            .contains("proxy-authorization: basic dtpw"),
        "{head}"
    );
    assert!(rx.recv().unwrap().1.windows(10).any(|w| w == b"jj.command"));
}

fn endpoint_env(t: &Tls, port: u16) -> Vec<(String, String)> {
    vec![
        (
            "SSL_CERT_FILE".into(),
            t.dir.path().join("ca.pem").display().to_string(),
        ),
        (
            "OTEL_EXPORTER_OTLP_ENDPOINT".into(),
            format!("https://127.0.0.1:{port}"),
        ),
    ]
}

#[test]
fn a_daemon_with_a_span_relay_takes_the_spans_and_no_exporter_starts() {
    let t = tls();
    let (_hold, release) = channel::<()>();
    let (port, rx) = serve(&t, release);
    let f = common::Fixture::with(common::FakeDaemon::full());
    f.daemon.state.lock().unwrap().span_relay = Some(vec![]);
    let ws = f.workspace(&[("a", "1")].into(), &[]);
    let env = endpoint_env(&t, port);
    let env: Vec<(&str, &str)> = env.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
    let (ok, text) = f.jj_try(
        &ws.mount,
        &["log", "-r", "@", "--no-graph", "-T", "commit_id"],
        &env,
    );
    assert!(ok, "{text}");
    let relayed = f.daemon.state.lock().unwrap().span_relay.clone().unwrap();
    assert_eq!(relayed.len(), 1);
    assert!(relayed[0].1 >= 1 && relayed[0].0.windows(10).any(|w| w == b"jj.command"));
    assert!(
        rx.recv_timeout(std::time::Duration::from_secs(2)).is_err(),
        "an exporter sent the spans too"
    );
}

#[test]
fn a_daemon_without_a_span_relay_leaves_the_export_to_the_exporter() {
    let t = tls();
    let (_hold, release) = channel::<()>();
    let (port, rx) = serve(&t, release);
    let f = common::Fixture::with(common::FakeDaemon::full());
    let ws = f.workspace(&[("a", "1")].into(), &[]);
    let env = endpoint_env(&t, port);
    let env: Vec<(&str, &str)> = env.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
    let (ok, text) = f.jj_try(
        &ws.mount,
        &["log", "-r", "@", "--no-graph", "-T", "commit_id"],
        &env,
    );
    assert!(ok, "{text}");
    let (head, body) = rx.recv().unwrap();
    assert!(head.starts_with("POST /v1/traces "), "{head}");
    assert!(body.windows(10).any(|w| w == b"jj.command"));
}

#[test]
fn a_daemon_that_refuses_the_spans_leaves_the_export_to_the_exporter() {
    let t = tls();
    let (_hold, release) = channel::<()>();
    let (port, rx) = serve(&t, release);
    let f = common::Fixture::with(common::FakeDaemon::full());
    {
        let mut st = f.daemon.state.lock().unwrap();
        st.span_relay = Some(vec![]);
        st.failing.insert("spans".into(), "invalid_request".into());
    }
    let ws = f.workspace(&[("a", "1")].into(), &[]);
    let env = endpoint_env(&t, port);
    let env: Vec<(&str, &str)> = env.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
    let (ok, text) = f.jj_try(
        &ws.mount,
        &["log", "-r", "@", "--no-graph", "-T", "commit_id"],
        &env,
    );
    assert!(ok, "{text}");
    let (_, body) = rx.recv_timeout(std::time::Duration::from_secs(5)).unwrap();
    assert!(body.windows(10).any(|w| w == b"jj.command"));
}

#[test]
fn a_daemon_that_withholds_the_spans_answer_does_not_hold_the_command() {
    let t = tls();
    let (_hold, release) = channel::<()>();
    let (port, rx) = serve(&t, release);
    let f = common::Fixture::with(common::FakeDaemon::full());
    {
        let mut st = f.daemon.state.lock().unwrap();
        st.span_relay = Some(vec![]);
        st.stall_op = Some(("spans".into(), 12000));
    }
    let ws = f.workspace(&[("a", "1")].into(), &[]);
    let env = endpoint_env(&t, port);
    let env: Vec<(&str, &str)> = env.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
    let started = std::time::Instant::now();
    let (ok, text) = f.jj_try(
        &ws.mount,
        &["log", "-r", "@", "--no-graph", "-T", "commit_id"],
        &env,
    );
    assert!(ok, "{text}");
    assert!(started.elapsed() < std::time::Duration::from_secs(10));
    let (_, body) = rx.recv_timeout(std::time::Duration::from_secs(5)).unwrap();
    assert!(body.windows(10).any(|w| w == b"jj.command"));
}

#[cfg(target_os = "linux")]
#[test]
fn the_exporter_holds_none_of_the_descriptors_of_the_caller() {
    use std::os::unix::process::CommandExt as _;
    let t = tls();
    let (_hold, release) = channel::<()>();
    let (port, rx) = serve(&t, release);
    let mut ends = [0; 2];
    assert_eq!(
        unsafe { libc::pipe2(ends.as_mut_ptr(), libc::O_CLOEXEC) },
        0
    );
    let (read, write) = (ends[0], ends[1]);
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_jj"));
    cmd.arg("version")
        .env("HOME", t.dir.path())
        .envs(endpoint_env(&t, port));
    for k in [
        "HTTPS_PROXY",
        "https_proxy",
        "NO_PROXY",
        "no_proxy",
        "ALL_PROXY",
        "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
        "OTEL_EXPORTER_OTLP_TRACES_HEADERS",
        "OTEL_EXPORTER_OTLP_HEADERS",
    ] {
        cmd.env_remove(k);
    }
    unsafe {
        cmd.pre_exec(move || {
            let moved = if write == 9 {
                libc::fcntl(9, libc::F_SETFD, 0)
            } else {
                libc::dup2(write, 9)
            };
            if moved < 0 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
    let mut child = cmd.spawn().unwrap();
    unsafe { libc::close(write) };
    assert!(child.wait().unwrap().success());
    rx.recv().unwrap();
    let mut fd = libc::pollfd {
        fd: read,
        events: libc::POLLIN,
        revents: 0,
    };
    let ready = unsafe { libc::poll(&mut fd, 1, 5000) };
    assert_eq!(
        ready, 1,
        "the exporter still holds the descriptor of the caller"
    );
    unsafe { libc::close(read) };
}

/// Catches a span that lacks the stages of a command and of its snapshot, or the check that tells
/// whether the `syncfs` of the mount changes the token of the daemon: the spans are the only way
/// to see where the time of a command goes.
#[test]
fn the_spans_carry_the_stages_of_the_command_and_the_snapshot_and_the_barrier_check() {
    let f = common::Fixture::with(common::FakeDaemon::full());
    f.daemon.state.lock().unwrap().span_relay = Some(vec![]);
    let ws = f.workspace(&[("a", "1")].into(), &[]);
    let t = tls();
    let (_hold, release) = channel::<()>();
    let (port, _rx) = serve(&t, release);
    let mut env = endpoint_env(&t, port);
    env.push(("MOTTE_BARRIER_CHECK_EVERY".into(), "1".into()));
    let env: Vec<(&str, &str)> = env.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
    for _ in 0..2 {
        let (ok, text) = f.jj_try(
            &ws.mount,
            &["log", "-r", "@", "--no-graph", "-T", "commit_id"],
            &env,
        );
        assert!(ok, "{text}");
    }
    let relayed = f.daemon.state.lock().unwrap().span_relay.clone().unwrap();
    let body = &relayed.last().unwrap().0;
    for name in [
        "init_us",
        "load_us",
        "op_resolve_us",
        "lock_us",
        "state_us",
        "sync_us",
        "ignore_us",
        "barrier_checked",
        "barrier_moved",
        "control_moved",
    ] {
        assert!(
            body.windows(name.len()).any(|w| w == name.as_bytes()),
            "no {name} in the spans"
        );
    }
    let count = |name: &str| {
        body.windows(name.len())
            .filter(|w| *w == name.as_bytes())
            .count()
    };
    assert_eq!(
        count("barrier_checked"),
        count("barrier_moved"),
        "a check without a comparison"
    );
}

#[test]
fn a_command_whose_reader_closed_its_pipe_has_the_outcome_broken_pipe() {
    let f = common::Fixture::with(common::FakeDaemon::full());
    let ws = f.workspace(&[("a", "1")].into(), &[]);
    let (url, posts) = common::collector();
    let (reader, writer) = std::io::pipe().unwrap();
    drop(reader);
    let mut cmd = f.command(
        &ws.mount,
        &["log"],
        &[("OTEL_EXPORTER_OTLP_ENDPOINT", url.as_str())],
    );
    let mut child = cmd.stdout(writer).spawn().unwrap();
    assert_eq!(child.wait().unwrap().code(), Some(3));
    let post = posts
        .recv_timeout(std::time::Duration::from_secs(30))
        .unwrap();
    let attrs = common::span_attrs(&post, "jj.command").unwrap();
    assert_eq!(attrs["outcome"], "broken_pipe");
}

/// Catches a span that cannot tell a failed command from a good one, or a release from another,
/// so the error rate of a release cannot be read.
#[test]
fn the_span_of_a_command_carries_its_outcome_class_and_the_version() {
    let f = common::Fixture::with(common::FakeDaemon::full());
    let ws = f.workspace(&[("a", "1")].into(), &[]);
    let shown = f.jj(&ws.mount, &["--version"]);
    for (args, class) in [
        (vec!["log"], "ok"),
        (vec!["log", "-r", "nosuchrevision"], "user_error"),
        (vec!["nosuchcommand"], "usage_error"),
    ] {
        let (url, posts) = common::collector();
        let env = [("OTEL_EXPORTER_OTLP_ENDPOINT", url.as_str())];
        f.jj_try(&ws.mount, &args, &env);
        let attrs = common::span_attrs(&posts.recv().unwrap(), "jj.command").unwrap();
        assert_eq!(attrs["outcome"], class, "{args:?}");
        assert_eq!(
            shown.split(' ').next_back().unwrap().trim(),
            attrs["jj_version"]
        );
    }
}

fn chain_workspace(f: &common::Fixture, len: u32) -> common::Workspace {
    use jj_lib::backend::{Backend as _, CommitId};
    use jj_lib::object_id::ObjectId as _;
    let files = [("a", "1")].into();
    let tree = f.tree(&files);
    let mut tip = f.backend.root_commit_id().clone();
    for seed in 1..=len {
        tip = CommitId::try_from_hex(f.commit_on(&[tip], tree.clone(), seed)).unwrap();
    }
    f.daemon.state.lock().unwrap().base_tree = tree.hex();
    let mount = f.dir.path().join("mount");
    let jj_root = f.dir.path().join("jjroot");
    std::fs::create_dir(&mount).unwrap();
    common::write_tree(&mount, &files);
    let sock = f.daemon.path();
    let args = [
        "motte",
        "init",
        "--sock",
        sock.to_str().unwrap(),
        "--commit",
        &tip.hex(),
        "--jj-root",
        jj_root.to_str().unwrap(),
    ];
    f.jj(&mount, &args);
    common::Workspace {
        mount,
        jj_root,
        commit: tip.hex(),
    }
}

fn cold_log(f: &common::Fixture, len: u32) -> (String, usize, usize) {
    let ws = chain_workspace(f, len);
    let before = f.daemon.state.lock().unwrap().log.len();
    let args = ["log", "--no-graph", "-r", "description(glob:\"commit 1*\")"];
    let text = f.jj_env(&ws.mount, &args, &[("MOTTE_JJ_KEEP", "off")]);
    let ops = f.daemon.state.lock().unwrap().log[before..].to_vec();
    let count = |op: &str| ops.iter().filter(|o| *o == op).count();
    (text, count("get"), count("walk"))
}

#[test]
fn a_revset_over_a_long_cold_history_reads_its_commits_with_a_few_walks() {
    let walking = common::Fixture::with(common::FakeDaemon::full());
    walking.daemon.state.lock().unwrap().read_delay_ms = 5;
    let (text, gets, walks) = cold_log(&walking, 300);
    let serial = common::Fixture::with(common::FakeDaemon::full());
    {
        let mut st = serial.daemon.state.lock().unwrap();
        st.read_delay_ms = 5;
        st.unsupported.insert("walk".into());
    }
    let (want, serial_gets, _) = cold_log(&serial, 300);
    assert!(text.contains("commit 199"), "{text}");
    assert_eq!(text, want);
    assert!(
        gets < 60 && (3..=6).contains(&walks) && serial_gets > 250,
        "{gets} gets and {walks} walks, against {serial_gets} gets without the walk"
    );
}

#[test]
fn each_walk_of_a_chain_that_is_read_through_asks_for_twice_the_commits_of_the_one_before() {
    let f = common::Fixture::with(common::FakeDaemon::full());
    let ws = chain_workspace(&f, 300);
    {
        let mut st = f.daemon.state.lock().unwrap();
        st.read_delay_ms = 5;
        st.walk_limits.clear();
    }
    let args = ["log", "--no-graph", "-r", "description(glob:\"commit 1*\")"];
    f.jj_env(&ws.mount, &args, &[("MOTTE_JJ_KEEP", "off")]);
    let limits = f.daemon.state.lock().unwrap().walk_limits.clone();
    assert_eq!(limits[..3], [32, 64, 128], "{limits:?}");
}

struct Seen {
    ok: bool,
    attrs: std::collections::BTreeMap<String, String>,
    ops: Vec<String>,
}

fn span_of(
    f: &common::Fixture,
    ws: &common::Workspace,
    args: &[&str],
    extra: &[(&str, &str)],
) -> Seen {
    let (url, posts) = common::collector();
    let mut env = vec![("OTEL_EXPORTER_OTLP_ENDPOINT", url.as_str())];
    env.extend_from_slice(extra);
    let before = f.daemon.state.lock().unwrap().log.len();
    let (ok, _) = f.jj_try(&ws.mount, args, &env);
    let ops = f.daemon.state.lock().unwrap().log[before..].to_vec();
    let attrs = common::span_attrs(&posts.recv().unwrap(), "jj.command").unwrap();
    Seen { ok, attrs, ops }
}

/// Catches counts that are not the requests that the daemon received, and a keep state that is
/// reported on when nothing was kept.
#[test]
fn the_span_counts_the_requests_that_the_daemon_received_and_names_the_command() {
    let f = common::Fixture::with(common::FakeDaemon::full());
    let ws = f.workspace(&[("a", "1")].into(), &[]);
    let Seen { ok, attrs, ops } = span_of(
        &f,
        &ws,
        &["file", "show", "-r", "@", "a"],
        &[("MOTTE_JJ_KEEP", "off")],
    );
    assert!(ok, "{attrs:?}");
    assert_eq!(attrs["command"], "file show");
    for (key, op) in [
        ("requests_get", "get"),
        ("requests_getbatch", "getbatch"),
        ("requests_walk", "walk"),
        ("requests_whoami", "whoami"),
    ] {
        let want = ops.iter().filter(|o| *o == op).count().to_string();
        assert_eq!(attrs[key], want, "{key}");
    }
    assert!(
        attrs["requests_get"].parse::<u64>().unwrap() > 0,
        "{attrs:?}"
    );
    assert_eq!(attrs["keep_hits"], "0");
    assert_eq!(attrs["keep_misses"], "0");
    assert_eq!(attrs["keep"], "false");
    assert_eq!(attrs["keep_used"], "false");
    let via_server = std::env::var_os("MOTTE_TEST_VIA_SERVER").is_some();
    assert_eq!(attrs["resident"], via_server.to_string());
    assert!(!attrs.contains_key("error_class"), "{attrs:?}");
}

/// Catches a retry after a lost answer that is not counted: the request was written twice.
#[test]
fn a_request_that_is_sent_again_after_a_lost_answer_counts_each_time() {
    let f = common::Fixture::with(common::FakeDaemon::full());
    let ws = f.workspace(&[("a", "1")].into(), &[]);
    f.daemon.state.lock().unwrap().lose_answer_of = Some("get".into());
    let Seen { ok, attrs, ops } = span_of(
        &f,
        &ws,
        &["file", "show", "-r", "@", "a"],
        &[("MOTTE_JJ_KEEP", "off")],
    );
    assert!(ok, "{attrs:?}");
    assert_eq!(
        attrs["requests_get"],
        ops.iter().filter(|o| *o == "get").count().to_string()
    );
    assert!(
        attrs["requests_get"].parse::<u64>().unwrap() >= 2,
        "{attrs:?}"
    );
}

/// Catches a handled answer that is reported as the failure of the command: a daemon without
/// `token` makes the client go on without it, and the command then fails on its own.
#[test]
fn a_handled_unknown_op_and_a_user_error_leave_no_error_class() {
    let f = common::Fixture::with(common::FakeDaemon::full());
    let ws = f.workspace(&[("a", "1")].into(), &[]);
    f.daemon
        .state
        .lock()
        .unwrap()
        .unsupported
        .insert("token".into());
    span_of(&f, &ws, &["status"], &[("MOTTE_JJ_KEEP", "off")]);
    let Seen { ok, attrs, ops } = span_of(
        &f,
        &ws,
        &["file", "list", "-r", "nosuchrevision"],
        &[("MOTTE_JJ_KEEP", "off")],
    );
    assert!(ops.iter().any(|o| o == "token"), "{ops:?}");
    assert!(!ok, "{attrs:?}");
    assert_eq!(attrs["outcome"], "user_error");
    assert!(!attrs.contains_key("error_class"), "{attrs:?}");
}

/// Catches a span that names the class of a daemon failure that the command returned, and one
/// that copies a daemon code or an argument that it does not know.
#[test]
fn the_span_names_the_class_of_the_daemon_failure_and_copies_no_free_text() {
    let f = common::Fixture::with(common::FakeDaemon::full());
    let ws = f.workspace(&[("a", "1")].into(), &[]);
    f.daemon
        .state
        .lock()
        .unwrap()
        .failing
        .insert("get".into(), "vcs_claim_lost".into());
    let Seen { ok, attrs, .. } = span_of(&f, &ws, &["file", "show", "-r", "@", "a"], &[]);
    assert!(!ok);
    assert_eq!(attrs["error_class"], "vcs_claim_lost");
    f.daemon
        .state
        .lock()
        .unwrap()
        .failing
        .insert("get".into(), "zz_sentinel_code".into());
    let config = f.dir.path().join("alias.toml");
    std::fs::write(
        &config,
        "[aliases]\nzzsentinelalias = [\"file\", \"show\"]\n",
    )
    .unwrap();
    let Seen { ok, attrs, .. } = span_of(
        &f,
        &ws,
        &["zzsentinelalias", "-r", "@", "zzsentinelpath"],
        &[("JJ_CONFIG", config.to_str().unwrap())],
    );
    assert!(!ok);
    assert_eq!(
        attrs.get("command").map(String::as_str),
        Some("file show"),
        "{attrs:?}"
    );
    assert_eq!(attrs["error_class"], "other");
    for (key, value) in &attrs {
        assert!(!value.contains("sentinel"), "{key}={value}");
    }
}

/// Catches a terminal missing object that loses its class: the backend turned the daemon's
/// not-found into an error that kept no source, so the span named no class.
#[test]
fn a_missing_object_that_the_daemon_names_keeps_its_class_on_the_span() {
    let f = common::Fixture::with(common::FakeDaemon::full());
    let ws = f.workspace(&[("a", "1")].into(), &[]);
    f.daemon
        .state
        .lock()
        .unwrap()
        .failing
        .insert("get".into(), "vcs_not_found".into());
    let Seen { ok, attrs, .. } = span_of(&f, &ws, &["file", "show", "-r", "@", "a"], &[]);
    assert!(!ok);
    assert_eq!(attrs["error_class"], "vcs_not_found", "{attrs:?}");
}

fn assert_counts_match_the_log(attrs: &std::collections::BTreeMap<String, String>, ops: &[String]) {
    for (key, op) in [
        ("requests_get", "get"),
        ("requests_getbatch", "getbatch"),
        ("requests_walk", "walk"),
        ("requests_whoami", "whoami"),
    ] {
        let want = ops.iter().filter(|o| *o == op).count().to_string();
        assert_eq!(attrs[key], want, "{key}");
    }
}

/// Catches a count of `getbatch` that stays 0 for a command that batches. `motte changes` reads
/// the blobs of all changed files in one batch, so the count does not depend on the timing of
/// the reads of a command that shares them between its threads.
#[test]
fn a_command_that_batches_counts_its_getbatch_requests() {
    use gix::objs::Kind;
    let f = common::Fixture::with(common::FakeDaemon::full());
    let ws = f.workspace(&[("a", "1\n"), ("b", "2\n"), ("c", "3\n")].into(), &[]);
    f.tree(&[("a", "1\n"), ("b", "two\n"), ("c", "3\n"), ("e", "5\n")].into());
    std::fs::write(ws.mount.join("b"), "two\n").unwrap();
    std::fs::write(ws.mount.join("e"), "5\n").unwrap();
    std::fs::remove_file(ws.mount.join("c")).unwrap();
    let sha = |s: &str| motte_jj::ctl::hash_object(Kind::Blob, s.as_bytes()).to_string();
    f.daemon.state.lock().unwrap().changes = vec![
        serde_json::json!({"path": "b", "status": "modified", "old_sha": sha("2\n"), "old_mode": 0o100644, "new_sha": sha("two\n"), "new_mode": 0o100644, "size": 4}),
        serde_json::json!({"path": "c", "status": "deleted", "old_sha": sha("3\n"), "old_mode": 0o100644}),
        serde_json::json!({"path": "e", "status": "added", "new_sha": sha("5\n"), "new_mode": 0o100644, "size": 2}),
    ];
    let Seen { ok, attrs, ops } = span_of(
        &f,
        &ws,
        &["motte", "changes", "--json"],
        &[
            ("MOTTE_JJ_KEEP", "off"),
            ("HARNESS_CHANGES_SCOPE", "uncommitted"),
            ("HARNESS_CHANGES_BASE", ws.commit.as_str()),
            ("HARNESS_CHANGES_PATCH_BYTES", ""),
        ],
    );
    assert!(ok, "{attrs:?}");
    assert_eq!(attrs["command"], "motte changes");
    assert!(
        attrs["requests_getbatch"].parse::<u64>().unwrap() > 0,
        "{attrs:?}"
    );
    assert_counts_match_the_log(&attrs, &ops);
}

/// Catches a count of `walk` that stays 0 for a command that walks the history.
#[test]
fn a_command_that_walks_the_history_counts_its_walk_requests() {
    use jj_lib::backend::CommitId;
    use jj_lib::object_id::ObjectId as _;
    let f = common::Fixture::with(common::FakeDaemon::full());
    let files: std::collections::BTreeMap<&str, &str> = [("a", "1"), ("b", "2")].into();
    let tree = f.tree(&files);
    let mut tip = f.commit(tree.clone(), 1);
    for seed in 2..=20 {
        tip = f.commit_on(&[CommitId::try_from_hex(&tip).unwrap()], tree.clone(), seed);
    }
    f.daemon.state.lock().unwrap().base_tree = tree.hex();
    let mount = f.dir.path().join("mount");
    let jj_root = f.dir.path().join("jjroot");
    std::fs::create_dir(&mount).unwrap();
    for (name, body) in &files {
        std::fs::write(mount.join(name), body).unwrap();
    }
    let (url, posts) = common::collector();
    let before = f.daemon.state.lock().unwrap().log.len();
    let sock = f.daemon.path().to_str().unwrap();
    f.jj_env(
        &mount,
        &[
            "motte",
            "init",
            "--sock",
            sock,
            "--commit",
            &tip,
            "--jj-root",
            jj_root.to_str().unwrap(),
            "--origin-native",
            "--origin-default-branch",
            "main",
            "--origin-branch",
            "main",
        ],
        &[
            ("OTEL_EXPORTER_OTLP_ENDPOINT", url.as_str()),
            ("MOTTE_JJ_KEEP", "off"),
        ],
    );
    let ops = f.daemon.state.lock().unwrap().log[before..].to_vec();
    let attrs = common::span_attrs(&posts.recv().unwrap(), "jj.command").unwrap();
    assert_eq!(attrs["command"], "motte init");
    assert!(
        attrs["requests_walk"].parse::<u64>().unwrap() > 0,
        "{attrs:?}"
    );
    assert_counts_match_the_log(&attrs, &ops);
}

#[test]
fn a_walk_that_the_daemon_withholds_does_not_hold_a_read_of_a_cold_history() {
    let f = common::Fixture::with(common::FakeDaemon::full());
    let ws = chain_workspace(&f, 60);
    {
        let mut st = f.daemon.state.lock().unwrap();
        st.hold_walk = true;
        st.read_delay_ms = 5;
    }
    let started = std::time::Instant::now();
    let Seen { ok, attrs, ops } = span_of(
        &f,
        &ws,
        &["log", "--no-graph", "-r", "description(glob:\"nomatch*\")"],
        &[("MOTTE_JJ_KEEP", "off")],
    );
    assert!(ok, "{attrs:?}");
    assert!(ops.iter().filter(|o| *o == "get").count() >= 50);
    let took = started.elapsed();
    f.daemon.state.lock().unwrap().hold_walk = false;
    assert!(ops.iter().any(|o| o == "walk"), "{ops:?}");
    assert!(took < std::time::Duration::from_secs(6), "{took:?}");
}
