mod common;

use std::process::Command;

use common::FakeDaemon;
use gix::objs::Kind;
use motte_jj::ctl::{CtlClient, ObjectStore, hash_object};
use motte_jj::keep::{self, SockId};

fn child(name: &str, env: Option<&str>) {
    let mut c = Command::new(std::env::current_exe().unwrap());
    c.args(["--exact", name, "--nocapture", "--test-threads=1"])
        .env("KEEP_DEFAULT_CHILD", "1")
        .env_remove("MOTTE_JJ_KEEP");
    if let Some(v) = env {
        c.env("MOTTE_JJ_KEEP", v);
    }
    let out = c.output().unwrap();
    assert!(
        out.status.success(),
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

fn socket_file() -> (tempfile::TempDir, std::path::PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("s");
    std::fs::write(&path, b"").unwrap();
    (dir, path)
}

#[test]
fn no_answer_is_kept_unless_the_environment_turns_the_keeping_on() {
    child("the_keeping_is_off_in_the_child", None);
    child("the_keeping_is_off_in_the_child", Some("off"));
    child("the_keeping_is_on_in_the_child", Some("on"));
    child("the_keeping_is_on_in_the_child", Some("ON"));
}

#[test]
fn the_keeping_is_off_in_the_child() {
    if std::env::var_os("KEEP_DEFAULT_CHILD").is_none() {
        return;
    }
    let (_dir, path) = socket_file();
    assert!(!keep::enabled());
    assert!(SockId::of(&path).is_none());
}

#[test]
fn the_keeping_is_on_in_the_child() {
    if std::env::var_os("KEEP_DEFAULT_CHILD").is_none() {
        return;
    }
    let (_dir, path) = socket_file();
    assert!(keep::enabled());
    assert!(SockId::of(&path).is_some());
}

fn requests_of_two_reads(kept: bool) {
    let id = hash_object(Kind::Blob, b"body");
    let d = FakeDaemon::full();
    {
        let mut st = d.state.lock().unwrap();
        st.workspace = "w1".into();
        st.objects
            .insert(id.to_string(), ("blob".into(), b"body".to_vec()));
    }
    for _ in 0..2 {
        let c = CtlClient::new(d.path());
        assert_eq!(c.whoami().unwrap().as_deref(), Some("w1"));
        assert_eq!(c.get(&id).unwrap().1, b"body");
    }
    let (who, get) = (d.ops("whoami"), d.ops("get"));
    let want = if kept { (1, 1) } else { (2, 2) };
    assert_eq!(
        (who, get),
        want,
        "whoami and get requests that the daemon saw"
    );
}

#[test]
fn the_daemon_sees_every_request_while_the_keeping_is_off() {
    if std::env::var_os("KEEP_DEFAULT_CHILD").is_none() {
        child(
            "the_daemon_sees_every_request_while_the_keeping_is_off",
            None,
        );
        child(
            "the_daemon_sees_every_request_while_the_keeping_is_off",
            Some("off"),
        );
        return;
    }
    assert!(!keep::enabled());
    requests_of_two_reads(false);
}

#[test]
fn the_daemon_sees_each_request_once_while_the_keeping_is_on() {
    if std::env::var_os("KEEP_DEFAULT_CHILD").is_none() {
        child(
            "the_daemon_sees_each_request_once_while_the_keeping_is_on",
            Some("on"),
        );
        return;
    }
    assert!(keep::enabled());
    requests_of_two_reads(true);
}
