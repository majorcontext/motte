#![allow(dead_code)]

#[path = "../client.rs"]
mod client;
#[path = "../process_env.rs"]
mod process_env;

use std::ffi::OsString;
use std::os::unix::ffi::OsStrExt as _;
use std::os::unix::process::CommandExt as _;
use std::path::PathBuf;
use std::process::{Command, ExitCode};

const FULL: &str = "jj-full";

fn main() -> ExitCode {
    let original: Vec<(OsString, OsString)> = std::env::vars_os().collect();
    let argv: Vec<OsString> = std::env::args_os().collect();
    let Some(full) = sibling() else {
        return missing();
    };
    // SAFETY: this is the first use of the environment in main, so no other thread exists.
    unsafe { process_env::spare_helper_spawns() };
    if let Some(p) = client::prepare(client::build_id_of(&full))
        && let Ok(handled) = client::exchange(&p.sock, &p.request)
    {
        return client::outcome_code(handled).into();
    }
    let mut cmd = Command::new(&full);
    cmd.env_clear().envs(original);
    if let Some(name) = argv.first() {
        cmd.arg0(name);
    }
    cmd.args(argv.iter().skip(1));
    let e = cmd.exec();
    eprintln!("jj: cannot run {}: {e}", full.display());
    ExitCode::from(127)
}

fn sibling() -> Option<PathBuf> {
    let exe = std::env::current_exe().ok()?;
    std::fs::canonicalize(exe.parent()?.join(FULL)).ok()
}

fn missing() -> ExitCode {
    let at = std::env::current_exe()
        .ok()
        .and_then(|e| e.parent().map(|p| p.join(FULL)))
        .map_or_else(|| FULL.into(), |p| p.as_os_str().as_bytes().to_vec());
    eprintln!(
        "jj: the program {} is missing; it must sit beside jj",
        String::from_utf8_lossy(&at)
    );
    ExitCode::from(127)
}
