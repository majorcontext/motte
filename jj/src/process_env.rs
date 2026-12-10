//! Environment of the jj process that saves it from spawning helper programs on every command.

use std::io::IsTerminal as _;
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};

const NO_SYSTEM: &str = "GIT_CONFIG_NOSYSTEM";
const NARROW: &str = "80";
const INJECTED: &str = "MOTTE_JJ_INJECTED_NO_SYSTEM";

static NO_SYSTEM_SET: AtomicBool = AtomicBool::new(false);

/// Without this, the library that reads the global git ignore file starts `git config -l` once per command to find
/// the installation config, 4.6 ms, and a terminal width lookup without a terminal starts `tput` twice. Call it
/// before the process starts a thread.
///
/// # Safety
///
/// No other thread may exist or read the environment while this runs.
///
/// A system or installation `core.excludesFile` is no longer read; the user and XDG config still are. The width
/// stays 80, which is what jj uses when it cannot find one.
pub unsafe fn spare_helper_spawns() {
    if std::env::var_os(NO_SYSTEM).is_none() {
        // SAFETY: the caller guarantees that no other thread reads the environment.
        unsafe {
            std::env::set_var(NO_SYSTEM, "1");
            std::env::set_var(INJECTED, "1");
        }
    }
    NO_SYSTEM_SET.store(std::env::var_os(INJECTED).is_some(), Ordering::Relaxed);
    if std::env::var_os("COLUMNS").is_none()
        && !std::io::stdout().is_terminal()
        && std::fs::File::open("/dev/tty").is_err()
    {
        // SAFETY: as above.
        unsafe { std::env::set_var("COLUMNS", NARROW) };
    }
}

/// Gives a child `git` the system config that this process left out for itself.
pub fn restore_git_config(cmd: &mut Command) -> &mut Command {
    if NO_SYSTEM_SET.load(Ordering::Relaxed) {
        cmd.env_remove(NO_SYSTEM).env_remove(INJECTED);
    }
    cmd
}
