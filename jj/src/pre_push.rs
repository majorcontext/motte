use std::os::fd::AsFd as _;
use std::path::Path;
use std::process::{Command, Stdio};

use jj_cli::cli_util::CommandHelper;
use jj_lib::settings::UserSettings;
use motte_jj::process_env::caller_git_config;
use motte_jj::trace;

use crate::push::{Fail, Outcome};

const KEY: &str = "motte.pre-push";

/// A bare program name is a file in the root, not a `PATH` search, so a hook that a repo carries cannot be
/// shadowed by another program on the caller's `PATH`.
pub fn run(helper: &CommandHelper, root: &Path) -> Result<(), Fail> {
    let Some(argv) = program(helper.settings())? else {
        return Ok(());
    };
    if helper.global_args().at_operation.is_some() {
        return Err(Fail::new(
            Outcome::Refused,
            "the pre-push hook cannot check a push at another operation",
        ));
    }
    let _span = trace::span("jj.pre_push");
    let exe = root.join(&argv[0]);
    let stderr = std::io::stderr()
        .as_fd()
        .try_clone_to_owned()
        .map_err(|e| {
            Fail::new(
                Outcome::Refused,
                format!("pre-push: {e}; nothing was pushed"),
            )
        })?;
    let mut cmd = Command::new(&exe);
    cmd.args(&argv[1..])
        .current_dir(root)
        .stdin(Stdio::null())
        .stdout(Stdio::from(stderr.try_clone().map_err(|e| {
            Fail::new(
                Outcome::Refused,
                format!("pre-push: {e}; nothing was pushed"),
            )
        })?))
        .stderr(Stdio::from(stderr));
    caller_git_config(&mut cmd);
    let status = cmd.status().map_err(|e| {
        Fail::new(
            Outcome::Refused,
            format!(
                "pre-push failed to start {}: {e}; nothing was pushed",
                argv[0]
            ),
        )
    })?;
    if status.success() {
        return Ok(());
    }
    Err(Fail::new(
        Outcome::Refused,
        format!("pre-push failed ({status}); nothing was pushed"),
    ))
}

fn program(settings: &UserSettings) -> Result<Option<Vec<String>>, Fail> {
    let argv = match settings.get::<Vec<String>>(KEY) {
        Ok(argv) => argv,
        Err(jj_lib::config::ConfigGetError::NotFound { .. }) => return Ok(None),
        Err(e) => {
            return Err(Fail::new(
                Outcome::Refused,
                format!("{KEY} must be an array of strings: {e}; nothing was pushed"),
            ));
        }
    };
    if argv.first().is_none_or(String::is_empty) {
        return Err(Fail::new(
            Outcome::Refused,
            format!("{KEY} names no program; nothing was pushed"),
        ));
    }
    Ok(Some(argv))
}
