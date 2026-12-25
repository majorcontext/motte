//! The push of a native repo whose home is another server. The commit can take minutes to arrive
//! there, so the wait holds no command lock, and the record starts from the repo as it is after it.

use std::io::Write as _;
use std::time::{Duration, Instant};

use jj_cli::cli_util::{CommandHelper, WorkspaceCommandHelper};
use jj_cli::ui::Ui;
use jj_lib::object_id::ObjectId as _;
use jj_lib::ref_name::{RefName, RemoteName};
use motte_jj::context::stage;
use motte_jj::ctl::{Code, CtlClient, RefInfo, RefSwap, StoreError, StoreResult};

use crate::command_lock;
use crate::native_push;
use crate::push::{self, Fail, Outcome, REMOTE, Target, store_fail};

/// The time in which one push, of all its bookmarks together, may start requests.
const LIMIT: Duration = Duration::from_secs(600);
/// The shortest time from one request to the next, for an answer that comes at once.
const PACE: Duration = Duration::from_secs(1);
/// The requests in a row that may end with no answer of the store, as when the daemon restarts.
const UNANSWERED: u32 = 3;
/// The answers, beside the rejections, that a server gives only before it moves the ref.
const REFUSALS: [&str; 6] = [
    "vcs_home_ref_rewritten",
    "vcs_home_ref_changed",
    "vcs_not_found",
    "vcs_object_invalid",
    "vcs_object_too_large",
    "vcs_range_too_large",
];

pub(crate) struct Home<'a> {
    name: &'a str,
    ui: &'a Ui,
    deadline: Instant,
}

/// Moves the refs at the home and records them. A claim that changed during the wait records
/// nothing: the operation log belongs to another writer then.
pub(crate) async fn push(
    ui: &mut Ui,
    helper: &CommandHelper,
    ws: &WorkspaceCommandHelper,
    ctl: &CtlClient,
    targets: &[Target],
    stored: &[Option<RefInfo>],
    home: &str,
) -> Result<(), Fail> {
    let epoch = ctl.epoch().map_err(|e| store_fail(e, "pushed"))?;
    writeln!(
        ui.status(),
        "Sending to {home}, the home of this repository; this can take some minutes"
    )
    .map_err(jj_cli::command_error::CommandError::from)?;
    let to = Home {
        name: home,
        ui,
        deadline: Instant::now() + LIMIT,
    };
    let ((done, failure), locked) = command_lock::without(ws.repo_path(), || {
        native_push::swap_all(ctl, targets, stored, Some(&to))
    });
    stage("swap_done");
    if done.is_empty() {
        return failure.map_or(Ok(()), Err);
    }
    let moved = native_push::moved(&done);
    let mut ws = match reload(ui, helper, ctl, locked, epoch).await {
        Ok(ws) => ws,
        Err(fail) => return Err(fail.unrecorded_at(home, &moved, failure)),
    };
    let (recorded, fetched): (Vec<Target>, Vec<Target>) = done
        .iter()
        .map(|(t, _)| t.clone())
        .partition(|t| unchanged(&ws, t));
    for t in fetched {
        let _ = writeln!(
            ui.status(),
            "{} is at {home}; {}@{REMOTE} changed during the push and stays as it is",
            t.name,
            t.name
        );
    }
    native_push::record(ui, &mut ws, &recorded, &moved, failure).await
}

/// The repo as it is after the wait, when this command may still write to it.
async fn reload(
    ui: &mut Ui,
    helper: &CommandHelper,
    ctl: &CtlClient,
    locked: std::io::Result<()>,
    epoch: Option<u64>,
) -> Result<WorkspaceCommandHelper, Fail> {
    locked.map_err(|e| {
        Fail::new(
            Outcome::Refused,
            format!("cannot take the command lock again: {e}"),
        )
    })?;
    let now = ctl.epoch();
    push::claim(ctl, "recorded")?;
    let now = now.map_err(|e| {
        motte_jj::context::note_failure(&e);
        Fail::new(
            Outcome::Network,
            format!("cannot read the epoch of the claim: {e}"),
        )
    })?;
    if now != epoch {
        return Err(Fail::new(
            Outcome::ClaimLost,
            "the claim of this workspace changed during the push",
        ));
    }
    Ok(helper.workspace_helper_no_snapshot(ui).await?)
}

/// Whether `NAME@origin` is what it was before the wait. A fetch that ran meanwhile saw the home
/// later than this push did.
fn unchanged(ws: &WorkspaceCommandHelper, t: &Target) -> bool {
    let symbol = RefName::new(&t.name).to_remote_symbol(RemoteName::new(REMOTE));
    let now = &ws.repo().view().get_remote_bookmark(symbol).target;
    now.as_normal().map(|id| id.hex()) == t.lease && (t.lease.is_some() || now.is_absent())
}

impl Home<'_> {
    /// Sends the swap until the home has moved the ref or refuses it, or until the deadline. An
    /// attempt that ended with no answer may have moved the ref, so the next step reads it: a second
    /// swap of a fixed ref would be refused.
    pub(crate) fn swap(&self, ctl: &CtlClient, t: &Target, expect: i64) -> Result<RefSwap, Fail> {
        let commit = t.id.hex();
        let found = |now: Option<RefInfo>| match now {
            Some(r) if r.commit == commit && r.generation > expect => RefSwap::Swapped(Some(r)),
            now => RefSwap::Conflict(now),
        };
        self.repeat(&t.name, |ask| match ask {
            Ask::Swap => Ok(Some(
                match ctl.swap_ref_at_home(&t.name, expect, &commit)? {
                    RefSwap::Conflict(now) => found(now),
                    done @ RefSwap::Swapped(_) => done,
                },
            )),
            Ask::Read => match ctl.get_ref(&t.name) {
                Ok(r) if r.generation == expect => Ok(None),
                Ok(r) => Ok(Some(found(Some(r)))),
                Err(e) if e.is(&Code::NotFound) => Ok((expect > 0).then(|| found(None))),
                Err(e) => Err(e),
            },
        })
    }

    /// Asks until an answer settles the push of `name`; a read that finds the ref as it was gives
    /// `None`.
    fn repeat(
        &self,
        name: &str,
        mut send: impl FnMut(Ask) -> StoreResult<Option<RefSwap>>,
    ) -> Result<RefSwap, Fail> {
        let start = Instant::now();
        let mut unanswered = 0;
        let mut again = false;
        let mut lost = false;
        let mut ask = Ask::Swap;
        while Instant::now() < self.deadline {
            if again && ask == Ask::Swap {
                let _ = writeln!(
                    self.ui.status(),
                    "Still sending {name} to {} ({} s)",
                    self.name,
                    start.elapsed().as_secs()
                );
            }
            let sent = Instant::now();
            let failed = match send(ask) {
                Ok(Some(done)) => return Ok(done),
                Ok(None) => {
                    ask = Ask::Swap;
                    continue;
                }
                Err(e) => e,
            };
            match judge(&failed) {
                Next::Repeat => unanswered = 0,
                Next::Unanswered if unanswered < UNANSWERED => {
                    (unanswered, ask, lost) = (unanswered + 1, Ask::Read, true);
                }
                _ => return Err(self.failed(name, failed, lost)),
            }
            again = true;
            std::thread::sleep(PACE.saturating_sub(sent.elapsed()));
        }
        Err(Fail::new(
            Outcome::Network,
            format!(
                "the push of {name} to {} did not end in {} minutes; what arrived there stays, so run jj motte push again to go on",
                self.name,
                LIMIT.as_secs() / 60
            ),
        ))
    }

    /// The failure of an attempt, `lost` when an earlier one had no answer. A request whose answer
    /// is lost can move the ref even after a read, so only a refusal with none before it shows that
    /// the ref did not move.
    fn failed(&self, name: &str, e: StoreError, lost: bool) -> Fail {
        let code = e.code().map_or("", Code::as_str);
        let outcome = match code {
            "vcs_claim_lost" | "unknown_op" if !lost => return store_fail(e, "pushed"),
            "vcs_claim_lost" => Outcome::ClaimLost,
            "vcs_ref_protected" | "vcs_ref_fixed" | "vcs_ref_not_fast_forward" => Outcome::Rejected,
            _ => Outcome::Network,
        };
        motte_jj::context::note_failure(&e);
        let home = self.name;
        Fail::new(
            outcome,
            if !lost && (outcome == Outcome::Rejected || REFUSALS.contains(&code)) {
                format!("{name} did not move at {home}: {e}")
            } else {
                format!(
                    "it is not confirmed that {name} moved at {home}: {e}; run jj motte push again to find out"
                )
            },
        )
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Ask {
    Swap,
    Read,
}

enum Next {
    Repeat,
    Unanswered,
    Stop,
}

fn judge(e: &StoreError) -> Next {
    match e {
        StoreError::Io { .. } | StoreError::AnswerLost { .. } => Next::Unanswered,
        StoreError::Daemon { code, .. } => match code.as_str() {
            "vcs_home_pushing" | "vcs_home_copying" => Next::Repeat,
            "store_unavailable" | "vcs_busy" => Next::Unanswered,
            _ => Next::Stop,
        },
        _ => Next::Stop,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn error(code: &str) -> StoreError {
        StoreError::Daemon {
            code: Code::Other(code.into()),
            message: String::new(),
            coded: true,
        }
    }

    #[test]
    fn a_push_says_that_the_ref_stayed_only_when_no_request_can_have_moved_it() {
        let ui = Ui::null();
        let home = Home {
            name: "east",
            ui: &ui,
            deadline: Instant::now() + LIMIT,
        };
        let claim_lost = StoreError::Daemon {
            code: Code::ClaimLost,
            message: String::new(),
            coded: true,
        };
        let no_answer = StoreError::AnswerLost {
            path: String::new(),
            source: std::io::ErrorKind::BrokenPipe.into(),
        };
        let refused = |code| Err(error(code));
        let sending = || Err(error("vcs_home_pushing"));
        let (rejected, network) = (Outcome::Rejected, Outcome::Network);
        for (answers, outcome, text) in [
            (vec![refused("vcs_ref_fixed")], rejected, "did not move"),
            (
                vec![
                    Err(no_answer),
                    Ok(None),
                    sending(),
                    refused("vcs_ref_fixed"),
                ],
                rejected,
                "not confirmed",
            ),
            (
                vec![refused("vcs_home_ref_rewritten")],
                network,
                "did not move",
            ),
            (vec![refused("internal_error")], network, "not confirmed"),
            (
                vec![sending(), Err(claim_lost)],
                Outcome::ClaimLost,
                "nothing was pushed",
            ),
        ] {
            let mut answers = answers.into_iter();
            let Err(fail) = home.repeat("v1", |_| answers.next().unwrap()) else {
                panic!("a refused push succeeded");
            };
            assert_eq!(fail.outcome, outcome);
            let said = fail.into_error().error.to_string();
            assert!(said.contains(text), "{said}");
        }
    }

    #[test]
    fn the_bookmarks_of_a_push_share_one_deadline() {
        let ui = Ui::null();
        let home = Home {
            name: "east",
            ui: &ui,
            deadline: Instant::now() + Duration::from_millis(500),
        };
        let mut sent = 0;
        for name in ["first", "second"] {
            let ended = home.repeat(name, |_| {
                sent += 1;
                Err(error("vcs_home_pushing"))
            });
            assert!(ended.is_err_and(|f| f.outcome == Outcome::Network));
        }
        assert!(sent <= 1, "the second bookmark got a time limit of its own");
    }
}
