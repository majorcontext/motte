//! The command lock: every jj command except `jj motte snapshot` and the ones that never snapshot
//! (`--ignore-working-copy`) holds a shared flock on `motte_command.lock` of the repo dir until it
//! exits, and the snapshot command holds it exclusive while it snapshots. jj's own
//! `working_copy.lock` covers only the snapshot at the start of a command and the checkout at its
//! end, so it cannot keep a timer snapshot out of the gap in which a command builds its
//! transaction. A push that waits for the home of its repository gives the lock back for the wait, and
//! loads the repository again before it builds a transaction.

use std::fs::{File, OpenOptions, TryLockError};
use std::path::Path;
use std::time::{Duration, Instant};

use jj_cli::cli_util::{BoxedAsyncCliDispatch, CommandHelper};
use jj_cli::command_error::{CommandError, user_error};
use jj_cli::ui::Ui;

use crate::cmd_err;
use crate::restore_cmd::REBUILDING;

const COMMAND_LOCK_FILE: &str = "motte_command.lock";

/// The flush waits this long for a tick. The exec limit of the control plane is 2 minutes, and the flush
/// still has to snapshot and publish after the wait.
const FLUSH_WAIT: Duration = Duration::from_secs(45);
const POLL: Duration = Duration::from_millis(100);

#[derive(Debug, PartialEq)]
enum Wait {
    Block,
    Within(Duration),
}

enum LockError {
    Busy,
    Io(std::io::Error),
}

/// What the hook does about the lock: run holding it (or none), fail as busy, or run with a warning.
enum Acquired {
    Held(Option<File>),
    Busy,
    Warn(String),
}

/// Only the flush gives up on a held lock: it must end before its caller does.
fn wait_for(subcommand: Option<&str>) -> Wait {
    if subcommand == Some("flush") {
        Wait::Within(FLUSH_WAIT)
    } else {
        Wait::Block
    }
}

fn acquire(repo_path: Option<&Path>, wait: Wait) -> Acquired {
    match repo_path.map(|p| lock_shared(p, wait)) {
        None => Acquired::Held(None),
        Some(Ok(file)) => Acquired::Held(Some(file)),
        Some(Err(LockError::Busy)) => Acquired::Busy,
        Some(Err(LockError::Io(e))) => Acquired::Warn(format!("cannot take the command lock: {e}")),
    }
}

fn open(repo_path: &Path) -> std::io::Result<File> {
    OpenOptions::new()
        .create(true)
        .append(true)
        .open(repo_path.join(COMMAND_LOCK_FILE))
}

fn lock_shared(repo_path: &Path, wait: Wait) -> Result<File, LockError> {
    let file = open(repo_path).map_err(LockError::Io)?;
    let _step = motte_jj::context::step("command_lock", repo_path.display().to_string());
    let Wait::Within(limit) = wait else {
        file.lock_shared().map_err(LockError::Io)?;
        return Ok(file);
    };
    let deadline = Instant::now() + limit;
    loop {
        match file.try_lock_shared() {
            Ok(()) => return Ok(file),
            Err(TryLockError::Error(e)) => return Err(LockError::Io(e)),
            Err(TryLockError::WouldBlock) if Instant::now() >= deadline => {
                return Err(LockError::Busy);
            }
            Err(TryLockError::WouldBlock) => std::thread::sleep(POLL.min(limit)),
        }
    }
}

/// The name of the `jj motte` subcommand that runs, if any.
fn motte_subcommand(helper: &CommandHelper) -> Option<&str> {
    helper
        .matches()
        .subcommand()
        .filter(|(name, _)| *name == "motte")
        .and_then(|(_, m)| m.subcommand_name())
}

/// Holds the shared lock for the command, or nothing when there is no repo yet (`jj motte init`,
/// `--help`), when the command never snapshots, or when it is the snapshot, which takes the lock
/// itself. The flush waits for a tick at most `FLUSH_WAIT` and then fails, so that it ends before
/// its caller gives up. A lock that cannot be taken is a warning, and the command runs.
pub async fn hook(
    ui: &mut Ui,
    helper: &CommandHelper,
    next: BoxedAsyncCliDispatch<'_>,
) -> Result<(), CommandError> {
    let result = locked(ui, helper, next).await;
    if let Err(e) = &result
        && let Some(class) = motte_jj::ctl::class_of_chain(&*e.error)
        && let Some(ctx) = motte_jj::context::try_current()
    {
        ctx.note_error(class);
    }
    result
}

async fn locked(
    ui: &mut Ui,
    helper: &CommandHelper,
    next: BoxedAsyncCliDispatch<'_>,
) -> Result<(), CommandError> {
    if adds_a_workspace(helper) {
        return Err(user_error(
            "`jj workspace add` is not supported: a motte workspace has one working copy. Keep \
             several changes in it and switch between them with `jj new` or `jj edit`",
        ));
    }
    motte_jj::context::try_current().inspect(|ctx| {
        ctx.startup_done();
        if let Some((top, m)) = helper.matches().subcommand() {
            ctx.set_command(motte_jj::context::command_name(top, m.subcommand_name()));
        }
    });
    let subcommand = motte_subcommand(helper);
    if subcommand == Some("sync") {
        return next.call(ui, helper).await;
    }
    let repo_path = helper
        .workspace_loader()
        .ok()
        .map(|l| l.repo_path().to_owned())
        .filter(|p| {
            p.is_dir()
                && !matches!(subcommand, Some("snapshot" | "follow"))
                && !helper.global_args().ignore_working_copy
        });
    if !matches!(subcommand, Some("flush" | "snapshot")) && rebuild_pending(helper) {
        return Err(user_error(
            "a rebuild of the .jj did not finish; run `jj motte flush` to finish it",
        ));
    }
    let mut held = match acquire(repo_path.as_deref(), wait_for(subcommand)) {
        Acquired::Held(file) => file,
        Acquired::Busy => return Err(user_error("a snapshot tick holds the command lock")),
        Acquired::Warn(text) => {
            writeln!(ui.warning_default(), "{text}")?;
            None
        }
    };
    let ctx = motte_jj::context::try_current();
    if let Some(ctx) = &ctx {
        *slot(ctx) = held.take();
    }
    let result = next.call(ui, helper).await;
    if let Some(ctx) = &ctx {
        slot(ctx).take();
    }
    result
}

fn slot(ctx: &motte_jj::context::CommandContext) -> std::sync::MutexGuard<'_, Option<File>> {
    ctx.command_lock
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Runs `wait` without the shared lock of the command, so that a snapshot tick can run meanwhile,
/// and then takes the lock again. The repo can change during `wait`: the caller loads it again
/// before it writes an operation. A lock that cannot be taken again is the second result.
pub fn without<T>(repo_path: &Path, wait: impl FnOnce() -> T) -> (T, std::io::Result<()>) {
    let Some(ctx) = motte_jj::context::try_current() else {
        return (wait(), Ok(()));
    };
    let held = slot(&ctx).take();
    let locked = held.is_some();
    drop(held);
    let out = wait();
    if locked {
        match lock_shared(repo_path, Wait::Block) {
            Ok(file) => *slot(&ctx) = Some(file),
            Err(LockError::Io(e)) => return (out, Err(e)),
            Err(LockError::Busy) => unreachable!("a blocking wait is never busy"),
        }
    }
    (out, Ok(()))
}

fn adds_a_workspace(helper: &CommandHelper) -> bool {
    let adds = helper
        .matches()
        .subcommand()
        .filter(|(name, _)| *name == "workspace")
        .is_some_and(|(_, m)| m.subcommand_name() == Some("add"));
    adds && helper.workspace_loader().is_ok_and(|l| {
        std::fs::read_to_string(l.workspace_root().join(".jj/working_copy/type"))
            .is_ok_and(|t| t.trim() == motte_jj::wc::WC_NAME)
    })
}

/// Whether the workspace that the command loaded has a rebuild of its `.jj` that did not finish.
pub fn rebuild_pending(helper: &CommandHelper) -> bool {
    helper
        .workspace_loader()
        .ok()
        .and_then(|l| std::fs::canonicalize(l.repo_path()).ok())
        .and_then(|repo| repo.parent()?.parent().map(|root| root.join(REBUILDING)))
        .is_some_and(|marker| marker.exists())
}

/// Takes the exclusive lock without waiting; `None` means a command holds it.
pub fn try_exclusive(helper: &CommandHelper) -> Result<Option<File>, CommandError> {
    let repo_path = helper.workspace_loader()?.repo_path().to_owned();
    let file = open(&repo_path).map_err(cmd_err)?;
    match file.try_lock() {
        Ok(()) => Ok(Some(file)),
        Err(TryLockError::WouldBlock) => Ok(None),
        Err(TryLockError::Error(e)) => Err(cmd_err(e)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_flush_gives_up_on_a_held_exclusive_lock_within_its_wait() {
        let dir = tempfile::tempdir().unwrap();
        let held = open(dir.path()).unwrap();
        held.lock().unwrap();
        let start = Instant::now();
        let got = lock_shared(dir.path(), Wait::Within(Duration::from_millis(300)));
        assert!(matches!(got, Err(LockError::Busy)));
        assert!(start.elapsed() < Duration::from_secs(10));
        drop(held);
        assert!(lock_shared(dir.path(), Wait::Within(Duration::from_millis(300))).is_ok());
    }

    #[test]
    fn only_the_flush_gives_up_on_a_held_lock() {
        assert_eq!(wait_for(Some("flush")), Wait::Within(FLUSH_WAIT));
        for other in [Some("sync"), Some("changes"), None] {
            assert_eq!(wait_for(other), Wait::Block);
        }
    }

    #[test]
    fn a_lock_that_cannot_be_taken_warns_and_lets_the_command_run() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join(COMMAND_LOCK_FILE)).unwrap();
        assert!(matches!(
            acquire(Some(dir.path()), Wait::Block),
            Acquired::Warn(_)
        ));
        assert!(matches!(acquire(None, Wait::Block), Acquired::Held(None)));
    }

    #[test]
    fn a_lock_file_that_cannot_be_opened_is_an_io_error() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join(COMMAND_LOCK_FILE)).unwrap();
        assert!(matches!(
            lock_shared(dir.path(), Wait::Block),
            Err(LockError::Io(_))
        ));
    }
}
