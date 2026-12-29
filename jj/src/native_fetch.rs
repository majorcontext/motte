use std::collections::HashMap;

use gix::objs::Kind;
use jj_cli::cli_util::WorkspaceCommandHelper;
use jj_cli::ui::Ui;
use jj_lib::backend::CommitId;
use jj_lib::object_id::ObjectId as _;
use jj_lib::ref_name::RemoteName;
use jj_lib::repo::Repo as _;
use motte_jj::ctl::{ObjectStore as _, StoreError};

use motte_jj::trace;

use crate::daemon;
use crate::fetch::{self, Tip};
use crate::fetch_objects::{self, Rule, Walk};
use crate::push::{self, Fail, Outcome, REMOTE, store_fail};

/// The refs that are branches. The store keeps a tag and any other ref under its full name, which
/// starts with `refs/`, and none of them is a bookmark.
fn branches(stored: &HashMap<String, String>) -> HashMap<String, String> {
    stored
        .iter()
        .filter(|(name, _)| !name.starts_with("refs/"))
        .map(|(name, commit)| (name.clone(), commit.clone()))
        .collect()
}

fn choose(
    ui: &mut Ui,
    repo: &jj_lib::repo::ReadonlyRepo,
    names: &[String],
    named: &[String],
    stored: &HashMap<String, String>,
    default_branch: &str,
) -> Result<Vec<String>, Fail> {
    Ok(if !names.is_empty() && named.is_empty() {
        vec![]
    } else if names.is_empty() {
        let tracked = fetch::tracked(repo);
        fetch::wanted(
            ui,
            named,
            &branches(stored),
            Some(default_branch),
            &tracked,
            true,
        )?
        .names
    } else {
        fetch::wanted(ui, named, stored, Some(default_branch), &[], true)?.names
    })
}

fn landing<'a>(
    tips: &'a [Tip],
    shallow: &'a [gix::ObjectId],
    raw: Option<&'a HashMap<gix::ObjectId, Vec<u8>>>,
) -> fetch::Landing<'a> {
    fetch::Landing {
        tips,
        shallow,
        raw,
        settle: true,
    }
}

fn pending_tips(
    ctl: &motte_jj::ctl::CtlClient,
    pending: &[String],
    stored: &HashMap<String, String>,
) -> Result<Vec<Tip>, Fail> {
    let mut tips = vec![];
    for name in pending {
        let id = CommitId::try_from_hex(&stored[name]).ok_or_else(|| {
            Fail::new(
                Outcome::Refused,
                format!("the ref {name} does not name a commit"),
            )
        })?;
        match ctl.get(&push::to_oid(&id)) {
            Ok((Kind::Commit, _)) => tips.push(Tip {
                name: name.clone(),
                id,
            }),
            Ok(_) => {
                return Err(Fail::new(
                    Outcome::Refused,
                    format!("the ref {name} names {}, which is not a commit", id.hex()),
                ));
            }
            Err(StoreError::NotFound(_)) => {
                return Err(Fail::new(
                    Outcome::Refused,
                    format!("the store has no commit {} for bookmark {name}", id.hex()),
                ));
            }
            Err(e) => return Err(store_fail(e, "fetched")),
        }
    }
    Ok(tips)
}

pub async fn fetch(
    ui: &mut Ui,
    ws: &mut WorkspaceCommandHelper,
    names: &[String],
    default_branch: &str,
) -> Result<(), Fail> {
    let ctl = daemon(ws.repo_path()).map_err(|e| Fail::new(Outcome::Refused, e))?;
    let repo = ws.repo().clone();

    push::claim(&ctl, "fetched")?;
    let refs = ctl.refs().map_err(|e| store_fail(e, "fetched"))?;
    let stored: HashMap<String, String> = refs.into_iter().map(|r| (r.name, r.commit)).collect();
    let recorded: Vec<&str> = repo
        .view()
        .remote_bookmarks(RemoteName::new(REMOTE))
        .map(|(name, _)| name.as_str())
        .collect();
    let gone: Vec<String> = recorded
        .iter()
        .filter(|n| {
            !stored.contains_key(**n) && (names.is_empty() || names.iter().any(|m| m == **n))
        })
        .map(|n| (*n).to_owned())
        .collect();
    let named: Vec<String> = names
        .iter()
        .filter(|n| !gone.contains(n))
        .cloned()
        .collect();
    let wanted = choose(ui, &repo, names, &named, &stored, default_branch)?;
    let (old, pending) = fetch::compare(&repo, &wanted, &stored)?;
    if pending.is_empty() {
        if gone.is_empty() {
            return fetch::up_to_date(ui, &wanted);
        }
        push::claim(&ctl, "fetched")?;
        return fetch::record(ui, ws, &wanted, &old, &landing(&[], &[], None), &gone).await;
    }

    let tips = pending_tips(&ctl, &pending, &stored)?;
    let ids: Vec<gix::ObjectId> = tips.iter().map(|t| push::to_oid(&t.id)).collect();
    let known = fetch::known_roots(&repo)?;
    let walk_span = trace::span("jj.fetch.walk");
    let Walk::Done { shallow, raw, .. } =
        fetch_objects::walk(&ctl, None, repo.index(), &known, &ids, Rule::Store).await?
    else {
        return Err(Fail::new(
            Outcome::Refused,
            "the store does not hold the commits of the fetched bookmarks",
        ));
    };
    drop(walk_span);
    push::claim(&ctl, "fetched")?;
    fetch::record(
        ui,
        ws,
        &wanted,
        &old,
        &landing(&tips, &shallow, Some(&raw)),
        &gone,
    )
    .await
}
