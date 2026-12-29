mod common;

use std::collections::BTreeMap;
use std::process::{Command, Stdio};

use common::{FakeDaemon, Fixture, Workspace};

fn files() -> BTreeMap<&'static str, &'static str> {
    [("a", "1"), ("b", "2")].into()
}

fn server_dir(f: &Fixture) -> std::path::PathBuf {
    f.dir.path().join("servers")
}

fn through_server(f: &Fixture, ws: &Workspace, args: &[&str], extra: &[(&str, &str)]) -> Command {
    let dir = server_dir(f);
    let mut env = vec![
        ("MOTTE_JJ_SERVER", "eager"),
        ("MOTTE_JJ_SERVER_DIR", dir.to_str().unwrap()),
        ("MOTTE_JJ_SERVER_IDLE_SECS", "30"),
        ("MOTTE_JJ_SERVER_ANSWER_MS", "2000"),
    ];
    env.extend_from_slice(extra);
    let mut cmd = f.command(&ws.mount, args, &env);
    cmd.stdin(Stdio::null());
    cmd
}

fn run(mut cmd: Command) -> (i32, String) {
    let out = cmd.output().unwrap();
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    (out.status.code().unwrap_or(-1), text)
}

fn local(f: &Fixture, ws: &Workspace, args: &[&str], extra: &[(&str, &str)]) -> (i32, String) {
    run(f.command(&ws.mount, args, extra))
}

fn server_pid(f: &Fixture) -> Option<u32> {
    std::fs::read_dir(server_dir(f))
        .ok()?
        .flatten()
        .find(|e| e.path().extension().is_some_and(|x| x == "pid"))
        .and_then(|e| std::fs::read_to_string(e.path()).ok()?.parse().ok())
}

fn served(f: &Fixture) -> u64 {
    std::fs::read_dir(server_dir(f))
        .ok()
        .and_then(|d| {
            d.flatten()
                .find(|e| e.path().extension().is_some_and(|x| x == "served"))
        })
        .and_then(|e| std::fs::read_to_string(e.path()).ok()?.parse().ok())
        .unwrap_or(0)
}

fn gone(pid: u32) -> bool {
    let rc = unsafe { libc::kill(pid as i32, 0) };
    rc == -1 && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH)
}

fn workspace() -> (Fixture, Workspace) {
    let f = Fixture::with(FakeDaemon::full());
    let ws = f.workspace(&files(), &[]);
    (f, ws)
}

#[test]
fn a_command_through_the_server_prints_and_exits_as_a_local_run() {
    let (f, ws) = workspace();
    let commands: [&[&str]; 6] = [
        &["log", "--no-graph", "-T", "description ++ \"\\n\""],
        &["status"],
        &[
            "show",
            "--ignore-working-copy",
            "--no-patch",
            "-T",
            "description",
        ],
        &["file", "show", "--ignore-working-copy", "a"],
        &["bookmark", "list"],
        &["log", "-r", "nothing_like_this"],
    ];
    for (n, args) in commands.into_iter().enumerate() {
        let answer = run(through_server(&f, &ws, args, &[]));
        assert_eq!(served(&f), n as u64 + 1, "{args:?} did not use the server");
        assert_eq!(answer, local(&f, &ws, args, &[]), "{args:?}");
    }
}

#[test]
fn a_status_through_the_server_leaves_the_same_operations_as_a_local_status() {
    let (with_server, ws_served) = workspace();
    let (plain, ws_plain) = workspace();
    run(through_server(&with_server, &ws_served, &["status"], &[]));
    assert_eq!(served(&with_server), 1);
    local(&plain, &ws_plain, &["status"], &[]);
    let ops = |f: &Fixture, ws: &Workspace| {
        local(
            f,
            ws,
            &["op", "log", "--no-graph", "-T", "description ++ \"\\n\""],
            &[],
        )
    };
    assert_eq!(ops(&with_server, &ws_served), ops(&plain, &ws_plain));
}

#[test]
fn a_config_change_between_two_commands_reaches_the_second_command() {
    let (f, ws) = workspace();
    let config = f.dir.path().join("config.toml");
    let path = config.to_str().unwrap();
    let show = |f: &Fixture, ws: &Workspace| {
        run(through_server(
            f,
            ws,
            &["log", "--no-graph", "-r", "@", "-T", "greet()"],
            &[("JJ_CONFIG", path)],
        ))
    };
    std::fs::write(&config, "[template-aliases]\n'greet()' = '\"one\"'\n").unwrap();
    assert_eq!(show(&f, &ws), (0, "one".to_owned()));
    let pid = server_pid(&f).expect("the first command started a server");
    std::fs::write(&config, "[template-aliases]\n'greet()' = '\"two\"'\n").unwrap();
    assert_eq!(show(&f, &ws), (0, "two".to_owned()));
    assert_eq!(server_pid(&f), Some(pid), "the same server ran both");
    assert_eq!(served(&f), 2);
}

#[test]
fn a_config_flag_of_one_served_command_is_not_the_default_of_the_next() {
    let (f, ws) = workspace();
    let flagged = run(through_server(
        &f,
        &ws,
        &[
            "log",
            "--config=revset-aliases.leak=@",
            "--no-graph",
            "-r",
            "leak",
            "-T",
            "\"ok\"",
        ],
        &[],
    ));
    assert_eq!(flagged, (0, "ok".to_owned()));
    let pid = server_pid(&f).expect("the first command started a server");
    let plain = run(through_server(
        &f,
        &ws,
        &["log", "--no-graph", "-r", "leak"],
        &[],
    ));
    assert_ne!(plain.0, 0, "{}", plain.1);
    assert!(plain.1.contains("`leak` doesn't exist"), "{}", plain.1);
    assert_eq!(server_pid(&f), Some(pid));
    assert_eq!(served(&f), 2);
}

#[test]
fn global_options_before_the_command_name_are_served() {
    let (f, ws) = workspace();
    let root = ws.mount.to_str().unwrap().to_owned();
    let forms: [&[&str]; 4] = [
        &[
            "--color=never",
            "log",
            "--no-graph",
            "-r",
            "@",
            "-T",
            "\"x\"",
        ],
        &["--no-pager", "log", "--no-graph", "-r", "@", "-T", "\"x\""],
        &[
            "--ignore-working-copy",
            "log",
            "--no-graph",
            "-r",
            "@",
            "-T",
            "\"x\"",
        ],
        &["-R", &root, "log", "--no-graph", "-r", "@", "-T", "\"x\""],
    ];
    for (i, form) in forms.iter().enumerate() {
        assert_eq!(run(through_server(&f, &ws, form, &[])), (0, "x".to_owned()));
        assert_eq!(served(&f), i as u64 + 1, "{form:?}");
    }
    let refused = [
        "--config=ui.color=never",
        "log",
        "--no-graph",
        "-r",
        "@",
        "-T",
        "\"x\"",
    ];
    assert_eq!(
        run(through_server(&f, &ws, &refused, &[])),
        (0, "x".to_owned())
    );
    assert_eq!(served(&f), 4);
}

#[test]
fn a_changed_environment_makes_the_client_run_the_command_itself() {
    let (f, ws) = workspace();
    run(through_server(&f, &ws, &["status"], &[]));
    let pid = server_pid(&f).unwrap();
    let ran = run(through_server(&f, &ws, &["status"], &[("MOTTE_X", "1")]));
    assert_eq!(ran, local(&f, &ws, &["status"], &[("MOTTE_X", "1")]));
    assert_eq!(server_pid(&f), Some(pid), "the server was not replaced");
    assert_eq!(served(&f), 1, "the changed environment was served");
}

fn start_stalled_status(f: &Fixture, ws: &Workspace) -> std::process::Child {
    run(through_server(f, ws, &["status"], &[]));
    f.daemon.state.lock().unwrap().stall = Some("token".into());
    let child = through_server(f, ws, &["status"], &[])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    while !f.daemon.state.lock().unwrap().stalled {
        std::thread::yield_now();
    }
    child
}

#[test]
fn a_second_client_runs_its_command_while_the_server_is_busy() {
    let (f, ws) = workspace();
    let mut first = start_stalled_status(&f, &ws);
    let (code, text) = run(through_server(
        &f,
        &ws,
        &[
            "log",
            "--ignore-working-copy",
            "--no-graph",
            "-r",
            "@",
            "-T",
            "\"second\"",
        ],
        &[],
    ));
    assert_eq!((code, text.as_str()), (0, "second"));
    assert_eq!(served(&f), 1, "the second client was served or queued");
    f.daemon.state.lock().unwrap().stall = None;
    assert!(first.wait().unwrap().success());
}

#[test]
fn a_client_killed_in_a_command_ends_the_server() {
    let (f, ws) = workspace();
    let mut client = start_stalled_status(&f, &ws);
    let pid = server_pid(&f).expect("a server runs the command");
    client.kill().unwrap();
    client.wait().unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    while !gone(pid) && std::time::Instant::now() < deadline {
        std::thread::yield_now();
    }
    f.daemon.state.lock().unwrap().stall = None;
    assert!(gone(pid), "the server still runs");
    assert_eq!(served(&f), 1, "the killed command counted as served");
    let (code, text) = local(&f, &ws, &["status"], &[]);
    assert_eq!(code, 0, "{text}");
}

#[test]
fn two_served_commands_see_a_write_between_them() {
    let (f, ws) = workspace();
    let show = |f: &Fixture, ws: &Workspace| {
        run(through_server(
            f,
            ws,
            &[
                "log",
                "--ignore-working-copy",
                "--no-graph",
                "-r",
                "@",
                "-T",
                "description",
            ],
            &[],
        ))
    };
    assert_eq!(show(&f, &ws), (0, String::new()));
    assert_eq!(local(&f, &ws, &["describe", "-m", "written"], &[]).0, 0);
    assert_eq!(show(&f, &ws), (0, "written\n".to_owned()));
    assert_eq!(served(&f), 2);
}

#[test]
fn a_served_command_line_that_a_parser_rejects_or_answers_leaves_nothing_for_the_next() {
    use std::os::unix::process::CommandExt as _;
    let (f, ws) = workspace();
    let good: &[&str] = &["log", "-r", "@", "--no-graph", "-T", "description"];
    let forms: [(&str, &[&str]); 9] = [
        ("jj", good),
        ("jj", &["status", "--help"]),
        ("jj", good),
        ("jj", &["log", "--no-graph", "--bad-flag"]),
        ("other", &["log", "--no-graph", "--bad-flag"]),
        ("jj", good),
        ("jj", &["show", "-h"]),
        ("other", &["diff", "--stat", "--bad-flag"]),
        ("jj", good),
    ];
    for (n, (name, args)) in forms.into_iter().enumerate() {
        let mut served_cmd = through_server(&f, &ws, args, &[]);
        served_cmd.arg0(name);
        let mut plain = f.command(&ws.mount, args, &[("MOTTE_JJ_SERVER", "off")]);
        plain.arg0(name);
        let answer = run(served_cmd);
        assert_eq!(served(&f), n as u64 + 1, "{args:?} did not use the server");
        assert_eq!(answer, run(plain), "{name} {args:?}");
    }
}

#[test]
fn a_fresh_process_with_keeping_off_reads_everything_though_a_warm_resident_keeps() {
    let (f, ws) = workspace();
    let args = ["log", "--no-graph", "-r", "@", "-T", "description"];
    let on = [("MOTTE_JJ_KEEP", "on")];
    run(through_server(&f, &ws, &args, &on));
    let gets = |f: &Fixture| f.daemon.ops("get") + f.daemon.ops("getbatch");
    let before_warm = gets(&f);
    run(through_server(&f, &ws, &args, &on));
    let warm_reads = gets(&f) - before_warm;
    let pid = server_pid(&f).unwrap();
    let served_before = served(&f);
    let before = gets(&f);
    let off = [("MOTTE_JJ_KEEP", "off")];
    let ran = run(through_server(&f, &ws, &args, &off));
    let off_reads = gets(&f) - before;
    assert_eq!(
        served(&f),
        served_before,
        "the changed environment was served"
    );
    assert_eq!(server_pid(&f), Some(pid));
    let again_before = gets(&f);
    assert_eq!(run(through_server(&f, &ws, &args, &off)), ran);
    assert!(off_reads > 0);
    assert!(
        warm_reads < off_reads,
        "a warm run read {warm_reads} objects, an off run {off_reads}"
    );
    assert_eq!(
        off_reads,
        gets(&f) - again_before,
        "a second off process read fewer objects than the first"
    );
}
