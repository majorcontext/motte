mod common;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use common::{FakeDaemon, Fixture, Workspace};

const LOG: [&str; 4] = ["log", "--no-graph", "-T", "description ++ \"\\n\""];

fn workspace() -> (Fixture, Workspace) {
    let f = Fixture::with(FakeDaemon::full());
    let files: BTreeMap<&str, &str> = [("a", "1")].into();
    let ws = f.workspace(&files, &[]);
    (f, ws)
}

fn server_env(f: &Fixture) -> Vec<(&'static str, String)> {
    let dir = f.dir.path().join("servers");
    vec![
        ("MOTTE_JJ_SERVER", "eager".to_owned()),
        ("MOTTE_JJ_SERVER_DIR", dir.to_str().unwrap().to_owned()),
        ("MOTTE_JJ_SERVER_IDLE_SECS", "30".to_owned()),
    ]
}

fn with(f: &Fixture, ws: &Workspace, program: &Path, args: &[&str], server: bool) -> Command {
    let env = server_env(f);
    let env: Vec<(&str, &str)> = if server {
        env.iter().map(|(k, v)| (*k, v.as_str())).collect()
    } else {
        vec![]
    };
    let from = f.command(&ws.mount, args, &env);
    let mut cmd = Command::new(program);
    cmd.args(from.get_args()).current_dir(&ws.mount);
    for (k, v) in from.get_envs() {
        match v {
            Some(v) => cmd.env(k, v),
            None => cmd.env_remove(k),
        };
    }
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

fn served(f: &Fixture) -> u64 {
    std::fs::read_dir(f.dir.path().join("servers"))
        .ok()
        .and_then(|d| {
            d.flatten()
                .find(|e| e.path().extension().is_some_and(|x| x == "served"))
        })
        .and_then(|e| std::fs::read_to_string(e.path()).ok()?.parse().ok())
        .unwrap_or(0)
}

fn full() -> PathBuf {
    env!("CARGO_BIN_EXE_jj-full").into()
}

fn thin() -> PathBuf {
    env!("CARGO_BIN_EXE_jj").into()
}

fn pair(dir: &Path) -> PathBuf {
    std::fs::create_dir_all(dir).unwrap();
    std::fs::copy(full(), dir.join("jj-full")).unwrap();
    std::fs::copy(thin(), dir.join("jj")).unwrap();
    dir.join("jj")
}

#[test]
fn the_thin_client_takes_a_command_to_the_server_of_the_full_binary_beside_it() {
    let (f, ws) = workspace();
    let started = run(with(&f, &ws, &full(), &LOG, true));
    assert_eq!(served(&f), 1);
    let thin_run = run(with(&f, &ws, &thin(), &LOG, true));
    assert_eq!(served(&f), 2, "the thin client did not use the server");
    assert_eq!(thin_run, started);
}

#[test]
fn the_thin_client_runs_the_full_binary_when_no_server_takes_the_command() {
    let (f, ws) = workspace();
    let want = run(with(&f, &ws, &full(), &["status"], false));
    assert_eq!(run(with(&f, &ws, &thin(), &["status"], false)), want);
    let bad = run(with(
        &f,
        &ws,
        &thin(),
        &["log", "-r", "nothing_like_this"],
        false,
    ));
    assert_eq!(
        bad,
        run(with(
            &f,
            &ws,
            &full(),
            &["log", "-r", "nothing_like_this"],
            false
        ))
    );
    assert_ne!(bad.0, 0);
}

#[test]
fn a_server_of_another_build_than_the_full_binary_beside_the_client_never_runs_the_command() {
    let (f, ws) = workspace();
    let first = pair(&f.dir.path().join("bin-a"));
    let second = pair(&f.dir.path().join("bin-b"));
    let started = run(with(&f, &ws, &first, &LOG, true));
    assert_eq!(served(&f), 1);
    let other = run(with(&f, &ws, &second, &LOG, true));
    assert_eq!(served(&f), 1, "the server ran a command of another build");
    assert_eq!(other, started);
}

#[test]
fn the_thin_client_without_the_full_binary_beside_it_says_so_and_exits_127() {
    let (f, ws) = workspace();
    let dir = f.dir.path().join("alone");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::copy(thin(), dir.join("jj")).unwrap();
    let (code, text) = run(with(&f, &ws, &dir.join("jj"), &LOG, true));
    assert_eq!(code, 127);
    assert!(text.contains("jj-full"), "{text}");
}

#[test]
fn a_full_binary_that_cannot_run_is_the_same_as_a_missing_one() {
    let (f, ws) = workspace();
    let jj = pair(&f.dir.path().join("bin"));
    let first = run(with(&f, &ws, &jj, &LOG, true));
    assert_eq!(served(&f), 1);
    let full = jj.with_file_name("jj-full");
    std::fs::set_permissions(&full, std::os::unix::fs::PermissionsExt::from_mode(0o644)).unwrap();
    let (code, _) = run(with(&f, &ws, &jj, &LOG, true));
    assert_eq!((code, served(&f)), (127, 1), "{first:?}");
}
