//! The push of a native repo that has to wait: for the commit to arrive at the home of the repo on
//! another server, or for a server that takes no ref write while it moves the repo. The wait holds no
//! command lock, and the record starts from the repo as it is after it.

use std::io::Write as _;
use std::time::{Duration, Instant};

use jj_cli::cli_util::{CommandHelper, WorkspaceCommandHelper};
use jj_cli::ui::Ui;
use jj_lib::object_id::ObjectId as _;
use jj_lib::ref_name::{RefName, RemoteName};
use motte_jj::context::stage;
use motte_jj::ctl::{Code, CtlClient, RefInfo, RefSwap, StoreError, StoreResult};

use crate::command_lock;
use crate::native_push::{self, Swaps};
use crate::push::{self, Fail, Outcome, REMOTE, Target, store_fail};

/// The time in which one push, of all its bookmarks together, may start requests to a home.
const HOME_LIMIT: Duration = Duration::from_secs(600);
/// The same for a busy server, which holds a repo that moves for at most a minute.
const BUSY_LIMIT: Duration = Duration::from_secs(90);
/// The shortest time from one request to the next. The daemon passes no `Retry-After` on; the server
/// asks for the same second.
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

/// What a push waits for.
#[derive(Clone, Copy)]
pub(crate) enum Place<'a> {
    /// The home of the repo.
    Home(&'a str),
    /// The server of this repo, which answered `vcs_busy`.
    Busy,
}

impl<'a> Place<'a> {
    fn name(self) -> &'a str {
        match self {
            Self::Home(name) => name,
            Self::Busy => REMOTE,
        }
    }

    fn limit(self) -> Duration {
        match self {
            Self::Home(_) => HOME_LIMIT,
            Self::Busy => BUSY_LIMIT,
        }
    }
}

pub(crate) struct Wait<'a> {
    place: Place<'a>,
    ui: &'a Ui,
    deadline: Instant,
}

/// Moves the refs that `swaps` has not moved yet and records them all. A claim that changed during
/// the wait records nothing: the operation log belongs to another writer then.
pub(crate) async fn push(
    ui: &mut Ui,
    helper: &CommandHelper,
    ws: &WorkspaceCommandHelper,
    mut swaps: Swaps<'_>,
    place: Place<'_>,
) -> Result<(), Fail> {
    let (ctl, home) = (swaps.ctl, place.name());
    let epoch = ctl.epoch().map_err(|e| {
        let fail = store_fail(e, "pushed");
        match native_push::moved(&swaps.done) {
            moved if moved.is_empty() => fail,
            moved => fail.after("pushed", &moved).unrecorded(),
        }
    })?;
    let say = match place {
        Place::Home(_) => {
            format!("Sending to {home}, the home of this repository; this can take some minutes")
        }
        Place::Busy => format!(
            "{home} takes no push now; starting retries for {} seconds; a request can finish later",
            BUSY_LIMIT.as_secs()
        ),
    };
    writeln!(ui.status(), "{say}").map_err(jj_cli::command_error::CommandError::from)?;
    let wait = Wait {
        place,
        ui,
        deadline: Instant::now() + place.limit(),
    };
    let (failure, locked) = command_lock::without(ws.repo_path(), || {
        if matches!(place, Place::Busy) {
            std::thread::sleep(PACE);
        }
        swaps.run(Some(&wait))
    });
    let done = swaps.done;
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

impl Wait<'_> {
    /// Sends the swap until the server has moved the ref or refuses it, or until the deadline. An
    /// attempt that ended with no answer may have moved the ref, so the next step reads it: a second
    /// swap of a fixed ref would be refused.
    pub(crate) fn swap(&self, ctl: &CtlClient, t: &Target, expect: i64) -> Result<RefSwap, Fail> {
        let commit = t.id.hex();
        let found = |now: Option<RefInfo>| match now {
            Some(r) if r.commit == commit && r.generation > expect => RefSwap::Swapped(Some(r)),
            now => RefSwap::Conflict(now),
        };
        let at_home = matches!(self.place, Place::Home(_));
        let mut left_for = None;
        let done = self.repeat(&t.name, |ask| match ask {
            Ask::Swap => Ok(Some(
                match ctl.swap_ref_once(&t.name, expect, &commit, at_home)? {
                    RefSwap::Conflict(now) => found(now),
                    done @ RefSwap::Swapped(_) => done,
                },
            )),
            Ask::Read => {
                let now = ctl.find_ref_again(&t.name)?;
                if !at_home && now.home.is_some() {
                    left_for = now.home;
                    return Ok(Some(match now.stored {
                        Some(r) if r.commit == commit => RefSwap::Swapped(Some(r)),
                        now => RefSwap::Conflict(now),
                    }));
                }
                match now.stored {
                    Some(r) if r.generation == expect => Ok(None),
                    None if expect == 0 => Ok(None),
                    now => Ok(Some(found(now))),
                }
            }
        })?;
        match (left_for, &done) {
            (Some(home), RefSwap::Conflict(_)) => Err(Fail::new(
                Outcome::Stale,
                format!(
                    "this repository moved to {home}, and {} is at another commit there; run jj motte push again to send it there",
                    t.name
                ),
            )),
            _ => Ok(done),
        }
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
        let mut ask = match self.place {
            Place::Home(_) => Ask::Swap,
            Place::Busy => Ask::Read,
        };
        while Instant::now() < self.deadline {
            if again && ask == Ask::Swap {
                let _ = writeln!(
                    self.ui.status(),
                    "Still sending {name} to {} ({} s)",
                    self.place.name(),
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
            match judge(&failed, self.place) {
                Next::Repeat => unanswered = 0,
                Next::Reread => (unanswered, ask) = (0, Ask::Read),
                Next::Unanswered if unanswered < UNANSWERED => {
                    (unanswered, ask, lost) = (unanswered + 1, Ask::Read, true);
                }
                _ => return Err(self.failed(name, failed, lost)),
            }
            again = true;
            std::thread::sleep(PACE.saturating_sub(sent.elapsed()));
        }
        let place = self.place.name();
        let limit = self.place.limit().as_secs();
        Err(Fail::new(
            Outcome::Network,
            match self.place {
                Place::Home(_) => format!(
                    "the push of {name} to {place} did not end in {} minutes; what arrived there stays, so run jj motte push again to go on",
                    limit / 60
                ),
                Place::Busy => format!(
                    "the push of {name} to {place} did not end in {limit} seconds; run jj motte push again later"
                ),
            },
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
        let home = self.place.name();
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
    /// Reads the ref before the next swap: a repo that moved meanwhile has generations of its new home.
    Reread,
    Unanswered,
    Stop,
}

fn judge(e: &StoreError, place: Place) -> Next {
    match e {
        StoreError::Io { .. } | StoreError::AnswerLost { .. } => Next::Unanswered,
        StoreError::Daemon { code, .. } => match code.as_str() {
            "vcs_busy" | "vcs_home_pushing" | "vcs_home_copying"
                if matches!(place, Place::Busy) =>
            {
                Next::Reread
            }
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
        let home = Wait {
            place: Place::Home("east"),
            ui: &ui,
            deadline: Instant::now() + HOME_LIMIT,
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
        let home = Wait {
            place: Place::Home("east"),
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
