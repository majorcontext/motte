//! Environment of the jj process that saves it from spawning helper programs on every command.

use std::ffi::OsString;
use std::io::IsTerminal as _;
use std::process::Command;
use std::sync::OnceLock;

const NO_SYSTEM: &str = "GIT_CONFIG_NOSYSTEM";
const NARROW: &str = "80";

static CALLER_NO_SYSTEM: OnceLock<Option<OsString>> = OnceLock::new();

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
    let caller = std::env::var_os(NO_SYSTEM);
    if caller.is_none() {
        // SAFETY: the caller guarantees that no other thread reads the environment.
        unsafe { std::env::set_var(NO_SYSTEM, "1") };
    }
    let _ = CALLER_NO_SYSTEM.set(caller);
    if std::env::var_os("COLUMNS").is_none()
        && !std::io::stdout().is_terminal()
        && std::fs::File::open("/dev/tty").is_err()
    {
        // SAFETY: as above.
        unsafe { std::env::set_var("COLUMNS", NARROW) };
    }
}

/// Gives a program that this binary starts the `GIT_CONFIG_NOSYSTEM` of the caller, set or unset, so that a `git`
/// below it reads the system config. The environment of the process cannot be put back after startup: a thread that
/// the process has started may read it.
pub fn caller_git_config(cmd: &mut Command) -> &mut Command {
    match CALLER_NO_SYSTEM.get() {
        Some(caller) => restore(cmd, caller.as_deref()),
        None => cmd,
    }
}

pub fn caller_no_system() -> Option<Option<OsString>> {
    CALLER_NO_SYSTEM.get().cloned()
}

/// The environment of a program that this binary starts without `Command`, with the `GIT_CONFIG_NOSYSTEM` of the
/// caller, as `KEY=VALUE` strings.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
pub fn child_env() -> Vec<std::ffi::CString> {
    use std::os::unix::ffi::OsStrExt as _;
    let caller = CALLER_NO_SYSTEM.get();
    let mut env: Vec<(OsString, OsString)> = std::env::vars_os()
        .filter(|(k, _)| caller.is_none() || k != NO_SYSTEM)
        .collect();
    if let Some(Some(value)) = caller {
        env.push((NO_SYSTEM.into(), value.clone()));
    }
    env.into_iter()
        .filter_map(|(k, v)| {
            let mut pair = k.as_bytes().to_vec();
            pair.push(b'=');
            pair.extend_from_slice(v.as_bytes());
            std::ffi::CString::new(pair).ok()
        })
        .collect()
}

fn restore<'a>(cmd: &'a mut Command, caller: Option<&std::ffi::OsStr>) -> &'a mut Command {
    match caller {
        Some(value) => cmd.env(NO_SYSTEM, value),
        None => cmd.env_remove(NO_SYSTEM),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_child_gets_the_caller_value_set_or_unset() {
        let mut cmd = Command::new("true");
        restore(&mut cmd, None);
        let seen: Vec<_> = cmd.get_envs().collect();
        assert_eq!(seen, [(std::ffi::OsStr::new(NO_SYSTEM), None)]);
        restore(&mut cmd, Some(std::ffi::OsStr::new("0")));
        let seen: Vec<_> = cmd.get_envs().collect();
        assert_eq!(
            seen,
            [(
                std::ffi::OsStr::new(NO_SYSTEM),
                Some(std::ffi::OsStr::new("0"))
            )]
        );
    }
}
