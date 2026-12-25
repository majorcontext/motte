use std::collections::{BTreeSet, HashSet};

use jj_cli::cli_util::{CommandHelper, WorkspaceCommandHelper};
use jj_cli::ui::Ui;
use jj_lib::backend::CommitId;
use jj_lib::object_id::ObjectId as _;
use jj_lib::ref_name::RemoteName;
use jj_lib::repo::{ReadonlyRepo, Repo as _};
use motte_jj::ctl::{Code, CtlClient, RefInfo, RefSwap};

use crate::daemon;
use crate::home_push::{self, Home};
use crate::init_cmd::WALK_LIMIT;
use crate::native_check;
use crate::push::{self, Fail, Outcome, REMOTE, Target, store_fail};
use crate::push_objects::Plan;
use crate::repo_config::Native;
use motte_jj::context::{note, stage};

pub async fn push(
    ui: &mut Ui,
    helper: &CommandHelper,
    ws: &mut WorkspaceCommandHelper,
    names: &[String],
    native: &Native,
) -> Result<(), Fail> {
    stage("plan_start");
    let ctl = daemon(ws.repo_path()).map_err(|e| Fail::new(Outcome::Refused, e))?;
    push::hint_drain(&ctl);
    let repo = ws.repo().clone();
    let targets = push::targets(&repo, names).await?;
    let base = CommitId::try_from_hex(&native.base).ok_or_else(|| {
        Fail::new(
            Outcome::Refused,
            "the origin base commit is not a commit ID",
        )
    })?;
    let commits = new_commits(&repo, &targets, &base).await?;
    let plan = Plan {
        commits: commits.iter().map(push::to_oid).collect(),
        base: BTreeSet::new(),
    };
    push::check_new_commits(&repo, &plan).await?;
    stage("plan_done");
    note("commits", commits.len() as i64);

    stage("check_start");
    let mut stored = vec![];
    let mut home = None;
    for t in &targets {
        let found = ctl.find_ref(&t.name).map_err(|e| store_fail(e, "pushed"))?;
        stored.push(found.stored);
        home = home.or(found.home);
    }
    refuse_default_rewrite(&repo, &targets, &stored, native).await?;
    let moving: Vec<CommitId> = targets
        .iter()
        .zip(&stored)
        .filter(|(t, s)| s.as_ref().map(|r| r.commit.as_str()) != Some(t.id.hex().as_str()))
        .map(|(t, _)| t.id.clone())
        .collect();
    native_check::targets(&ctl, &moving)?;
    native_check::objects(&ctl, &commits)?;
    stage("check_done");

    stage("swap_start");
    push::claim(&ctl, "pushed")?;
    if let Some(home) = home {
        return home_push::push(ui, helper, ws, &ctl, &targets, &stored, &home).await;
    }
    let (done, failure) = swap_all(&ctl, &targets, &stored, None);
    stage("swap_done");
    let recorded: Vec<Target> = done.iter().map(|(t, _)| t.clone()).collect();
    record(ui, ws, &recorded, &moved(&done), failure).await
}

/// The targets that the store holds at the pushed commit, each with whether this call moved it, and
/// the failure that stopped the push.
pub(crate) type Swaps = (Vec<(Target, bool)>, Option<Fail>);

pub(crate) fn moved(done: &[(Target, bool)]) -> Vec<&str> {
    let moved = done.iter().filter(|(_, swapped)| *swapped);
    moved.map(|(t, _)| t.name.as_str()).collect()
}

/// Records `targets`, of which `moved` moved, and returns the failure of the push, or else the one
/// of the record.
pub(crate) async fn record(
    ui: &mut Ui,
    ws: &mut WorkspaceCommandHelper,
    targets: &[Target],
    moved: &[&str],
    failure: Option<Fail>,
) -> Result<(), Fail> {
    if !targets.is_empty()
        && let Err(e) = push::record(ui, ws, targets, moved.is_empty()).await
    {
        return Err(failure.unwrap_or(if moved.is_empty() {
            e
        } else {
            e.after("pushed", moved)
        }));
    }
    failure.map_or(Ok(()), Err)
}

/// The commits that the bookmarks add to the history that the store held at the start of the
/// workspace and to the commits of `NAME@origin`, which the store has.
async fn new_commits(
    repo: &ReadonlyRepo,
    targets: &[Target],
    base: &CommitId,
) -> Result<Vec<CommitId>, Fail> {
    let mut held = vec![base.clone()];
    for (_, remote) in repo.view().remote_bookmarks(RemoteName::new(REMOTE)) {
        held.extend(remote.target.as_normal().cloned());
    }
    let limit = WALK_LIMIT * targets.len();
    // Only a held commit that the index knows ends the walk above the root, which is no commit of
    // the store.
    let mut seen = HashSet::from([repo.store().root_commit_id().clone()]);
    let mut commits = vec![];
    let mut stack: Vec<CommitId> = targets.iter().map(|t| t.id.clone()).collect();
    'next: while let Some(id) = stack.pop() {
        if !seen.insert(id.clone()) {
            continue;
        }
        for h in &held {
            if repo.index().is_ancestor(&id, h).await.unwrap_or(false) {
                continue 'next;
            }
        }
        if commits.len() >= limit {
            return Err(Fail::new(
                Outcome::Refused,
                format!("more than {limit} new commits; push fewer bookmarks"),
            ));
        }
        let commit = repo
            .store()
            .get_commit_async(&id)
            .await
            .map_err(|e| Fail::new(Outcome::Refused, e.to_string()))?;
        stack.extend(commit.parent_ids().iter().cloned());
        commits.push(id);
    }
    Ok(commits)
}

pub(crate) fn read_ref(ctl: &CtlClient, name: &str, sent: &str) -> Result<Option<RefInfo>, Fail> {
    match ctl.get_ref(name) {
        Ok(r) => Ok(Some(r)),
        Err(e) if e.is(&Code::NotFound) => Ok(None),
        Err(e) => Err(store_fail(e, sent)),
    }
}

/// The default branch and the start branch may move forward only, as the default branch of a git
/// origin does.
async fn refuse_default_rewrite(
    repo: &ReadonlyRepo,
    targets: &[Target],
    stored: &[Option<RefInfo>],
    native: &Native,
) -> Result<(), Fail> {
    for (t, s) in targets.iter().zip(stored) {
        let kind = if t.name == native.default_branch {
            "default"
        } else if native.start_branch.as_deref() == Some(t.name.as_str()) {
            "start"
        } else {
            continue;
        };
        let tip = s.as_ref().map(|r| r.commit.as_str());
        push::refuse_rewrite(repo, t, kind, tip).await?;
    }
    Ok(())
}

/// Moves the refs one after another until one fails.
pub(crate) fn swap_all(
    ctl: &CtlClient,
    targets: &[Target],
    stored: &[Option<RefInfo>],
    home: Option<&Home>,
) -> Swaps {
    let mut done: Vec<(Target, bool)> = vec![];
    for (t, s) in targets.iter().zip(stored) {
        match swap(ctl, t, s.as_ref(), home) {
            Ok(swapped) => done.push((t.clone(), swapped)),
            Err(fail) => {
                let pushed: Vec<&str> = done
                    .iter()
                    .filter(|(_, swapped)| *swapped)
                    .map(|(t, _)| t.name.as_str())
                    .collect();
                let fail = if pushed.is_empty() {
                    fail
                } else {
                    fail.after("pushed", &pushed)
                };
                return (done, Some(fail));
            }
        }
    }
    (done, None)
}

/// Moves one ref when the store holds the commit that `NAME@origin` records. Returns false for a
/// ref that is at the commit already.
fn swap(
    ctl: &CtlClient,
    t: &Target,
    stored: Option<&RefInfo>,
    home: Option<&Home>,
) -> Result<bool, Fail> {
    let held = stored.map(|r| r.commit.as_str());
    if held == Some(t.id.hex().as_str()) {
        return Ok(false);
    }
    let stale = || {
        Fail::new(
            Outcome::Stale,
            format!("{REMOTE} moved {}; run jj motte fetch first", t.name),
        )
    };
    if held != t.lease.as_deref() {
        return Err(stale());
    }
    let expect = stored.map_or(0, |r| r.generation);
    let swapped = match home {
        Some(home) => home.swap(ctl, t, expect)?,
        None => ctl
            .swap_ref(&t.name, expect, &t.id.hex(), false)
            .map_err(|e| store_fail(e, "pushed"))?,
    };
    match swapped {
        RefSwap::Swapped(_) => Ok(true),
        RefSwap::Conflict(_) => Err(stale()),
    }
}
