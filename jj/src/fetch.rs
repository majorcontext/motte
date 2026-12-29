use std::collections::HashSet;
use std::io::Write as _;
use std::time::Duration;

use jj_cli::cli_util::CommandHelper;
use jj_cli::command_error::CommandError;
use jj_cli::ui::Ui;
use jj_lib::backend::CommitId;
use jj_lib::object_id::ObjectId as _;
use jj_lib::op_store::{RefTarget, RemoteRef, RemoteRefState};
use jj_lib::ref_name::{RefName, RemoteName};
use jj_lib::repo::Repo as _;
use motte_jj::ctl::CtlClient;
use motte_jj::trace;

use crate::daemon;
use crate::fetch_objects::{self, Rule, Walk};
use crate::held_fetch::{self, Miss};
use crate::init_cmd::WALK_LIMIT;
use crate::native_fetch;
use crate::push::{self, Fail, Outcome, REMOTE};
use crate::push_git::Git;
use crate::repo_config::{self, Origin};

/// Most bookmarks that a fetch with no `-b` takes from origin.
const MAX_BOOKMARKS: usize = 100;

const DEFAULT_FALLBACK: [&str; 2] = ["main", "master"];

const EXTRA_DEPTHS: [usize; 3] = [1, 20, 200];

const EXTRA_SECONDS: u64 = 60;

/// Commits of history per head that each attempt asks for, up to the walk limit.
const DEPTHS: [usize; 4] = [1, 20, 200, WALK_LIMIT];

#[derive(clap::Args, Clone, Debug)]
pub struct FetchArgs {
    /// Bookmark to fetch; repeat for several. Without it, a repository on a git origin takes the default branch and the bookmarks that you track, and a native repository takes those and then the others in name order
    #[arg(long, short = 'b')]
    bookmark: Vec<String>,
    /// Remote to fetch from
    #[arg(long, default_value = REMOTE)]
    remote: String,
}

/// Fetches the bookmark `branch` of origin as `jj motte fetch -b <branch>` does, with no snapshot
/// and no settling of landed commits, writing its lines to stderr.
pub(crate) async fn quietly(ui: &mut Ui, helper: &CommandHelper, branch: &str) -> Result<(), Fail> {
    let ctx = motte_jj::context::require().map_err(crate::cmd_err)?;
    ctx.quiet.store(true, std::sync::atomic::Ordering::Relaxed);
    let args = FetchArgs {
        bookmark: vec![branch.to_owned()],
        remote: REMOTE.to_owned(),
    };
    let result = traced(ui, helper, &args).await;
    ctx.quiet.store(false, std::sync::atomic::Ordering::Relaxed);
    result
}

fn is_quiet() -> bool {
    motte_jj::context::current()
        .quiet
        .load(std::sync::atomic::Ordering::Relaxed)
}

fn report(ui: &mut Ui, line: &str) -> Result<(), Fail> {
    let quiet = is_quiet();
    if quiet {
        writeln!(ui.status(), "{line}").map_err(CommandError::from)?;
    } else {
        writeln!(ui.stdout(), "{line}").map_err(CommandError::from)?;
    }
    Ok(())
}

type RawCommits = std::collections::HashMap<gix::ObjectId, Vec<u8>>;

#[derive(Clone)]
pub(crate) struct Tip {
    pub name: String,
    pub id: CommitId,
}

pub async fn run(ui: &mut Ui, helper: &CommandHelper, args: FetchArgs) -> Result<(), CommandError> {
    traced(ui, helper, &args).await.map_err(Fail::into_error)
}

async fn traced(ui: &mut Ui, helper: &CommandHelper, args: &FetchArgs) -> Result<(), Fail> {
    let mut span = trace::span("jj.fetch");
    span.set_str("remote", &args.remote);
    span.set("refs", args.bookmark.len() as i64);
    let result = fetch(ui, helper, args, &mut span).await;
    span.set_str(
        "outcome",
        result.as_ref().map_or_else(|f| f.outcome.name(), |()| "ok"),
    );
    result
}

fn list_missing(
    git: &Git,
    tracked: &[String],
    remote: &mut crate::push_git::Remote,
) -> Result<(), Fail> {
    let mut more: Vec<String> = tracked.to_vec();
    more.extend(remote.default_branch.clone());
    more.retain(|n| !remote.tips.contains_key(n));
    more.sort();
    more.dedup();
    if !more.is_empty() {
        remote.tips.extend(git.ls_remote(&more)?.tips);
    }
    Ok(())
}

fn start_listing(
    helper: &CommandHelper,
    names: &[String],
    native: bool,
) -> Option<std::thread::JoinHandle<Result<crate::push_git::Remote, Fail>>> {
    let asked: Vec<String> = if names.is_empty() {
        DEFAULT_FALLBACK.iter().map(|d| (*d).to_owned()).collect()
    } else {
        names.to_vec()
    };
    if native {
        return None;
    }
    Origin::from_settings(helper.settings())
        .map(|o| std::thread::spawn(move || Git::ls_remote_url(&o.url, &asked)))
}

async fn fetch(
    ui: &mut Ui,
    helper: &CommandHelper,
    args: &FetchArgs,
    span: &mut trace::Op,
) -> Result<(), Fail> {
    if args.remote != REMOTE {
        return Err(Fail::new(
            Outcome::Refused,
            "only the remote origin is configured",
        ));
    }
    let mut names = args.bookmark.clone();
    names.sort();
    names.dedup();
    let native =
        repo_config::native(helper.settings()).map_err(|e| Fail::new(Outcome::Refused, e))?;
    let early = start_listing(helper, &names, native.is_some());
    let mut ws = if is_quiet() {
        helper.workspace_helper_no_snapshot(ui).await?
    } else {
        helper.workspace_helper(ui).await?
    };
    if let Some(native) = native {
        return native_fetch::fetch(ui, &mut ws, &names, &native.default_branch).await;
    }
    let origin = Origin::from_settings(helper.settings()).ok_or_else(|| {
        Fail::new(
            Outcome::Refused,
            "this workspace has no origin; it has no GitHub repository",
        )
    })?;
    let ctl = daemon(ws.repo_path()).map_err(|e| Fail::new(Outcome::Refused, e))?;

    push::claim(&ctl, "fetched")?;
    let mut git = Git::open(ws.repo_path(), &origin.url)?;
    let ls_span = trace::span("jj.fetch.ls_remote");
    let mut remote = early
        .ok_or_else(|| Fail::new(Outcome::Refused, "the origin list was not started"))?
        .join()
        .map_err(|_| Fail::new(Outcome::Network, "git ls-remote stopped"))??;
    drop(ls_span);
    let tracked = tracked(ws.repo());
    if names.is_empty() {
        list_missing(&git, &tracked, &mut remote)?;
    }
    let wanted = wanted(
        ui,
        &names,
        &remote.tips,
        remote.default_branch.as_deref(),
        &tracked,
        false,
    )?;
    let mut landed = vec![];
    let from = Source {
        ctl: &ctl,
        tips: &remote.tips,
    };
    let held: Vec<CommitId> = ws.repo().view().heads().iter().cloned().collect();
    let mut outcome = Ok(());
    for stage in stages(&names, wanted) {
        if stage.extra {
            git.limit(Duration::from_secs(extra_seconds()));
        }
        match fetch_stage(ui, &mut ws, &from, &git, &stage, &mut landed, span).await {
            Err(_) if stage.extra && git.timed_out() => writeln!(
                ui.warning_default(),
                "stopped fetching the bookmarks that you track after {} seconds. Name the ones you need with -b",
                extra_seconds()
            )
            .map_err(CommandError::from)?,
            Err(f) => {
                outcome = Err(after(f, &landed));
                break;
            }
            Ok(()) => {}
        }
    }
    if matches!(&outcome, Err(f) if f.outcome == Outcome::ClaimLost) {
        return outcome;
    }
    let settled = settle_after(ui, &mut ws, &landed, &held).await;
    outcome.and(settled)
}

fn after(f: Fail, landed: &[(Tip, Option<CommitId>)]) -> Fail {
    if landed.is_empty() {
        return f;
    }
    let done: Vec<&str> = landed.iter().map(|(t, _)| t.name.as_str()).collect();
    f.after("fetched", &done)
}

struct Stage {
    names: Vec<String>,
    extra: bool,
    deferred: bool,
}

fn extra_seconds() -> u64 {
    std::env::var("MOTTE_FETCH_EXTRA_SECONDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(EXTRA_SECONDS)
}

fn stages(names: &[String], wanted: Wanted) -> Vec<Stage> {
    if !names.is_empty() {
        return vec![Stage {
            names: wanted.names,
            extra: false,
            deferred: false,
        }];
    }
    let mut names = wanted.names;
    let mut out = vec![];
    if wanted.default.is_some() {
        out.push(Stage {
            names: names.drain(..1).collect(),
            extra: false,
            deferred: true,
        });
    }
    if !names.is_empty() {
        out.push(Stage {
            names,
            extra: true,
            deferred: true,
        });
    }
    out
}

struct Source<'a> {
    ctl: &'a CtlClient,
    tips: &'a std::collections::HashMap<String, String>,
}

enum Taken {
    Held(Fetched, RawCommits),
    Git { whole: bool },
}

/// The fetched tips from the store alone, when it proves that it holds them.
async fn from_store(
    ui: &mut Ui,
    from: &Source<'_>,
    repo: &jj_lib::repo::ReadonlyRepo,
    pending: &[String],
    span: &mut trace::Op,
) -> Result<Taken, Fail> {
    let tried = match pending {
        [name] => {
            let id = CommitId::try_from_hex(&from.tips[name])
                .ok_or_else(|| Fail::new(Outcome::Network, format!("bad tip of {name}")))?;
            let tip = Tip {
                name: name.clone(),
                id,
            };
            held_fetch::take(from.ctl, repo, &tip)
                .await
                .map(|h| (tip, h))
        }
        _ => Err(Miss::Doubt("several")),
    };
    match tried {
        Err(Miss::Lost(f)) => Err(f),
        Err(Miss::Doubt(why)) => {
            span.set_str("path", "git");
            span.set_str("reason", why);
            Ok(Taken::Git {
                whole: why == held_fetch::MISSING,
            })
        }
        Ok((tip, held)) => {
            span.set_str("path", "store");
            span.set("trees", held.trees as i64);
            writeln!(
                ui.status(),
                "Fetched {} commits of {REMOTE} from the store",
                held.commits.len()
            )
            .map_err(CommandError::from)?;
            let got = Fetched {
                tips: vec![tip],
                commits: held.commits,
                shallow: vec![],
            };
            Ok(Taken::Held(got, held.raw))
        }
    }
}

async fn from_git(
    ui: &mut Ui,
    ctl: &CtlClient,
    git: &Git,
    repo: &jj_lib::repo::ReadonlyRepo,
    pending: &[String],
    ask: (&[usize], bool),
) -> Result<Fetched, Fail> {
    let obtain_span = trace::span("jj.fetch.obtain");
    let got = obtain(git, ctl, repo, pending, ask).await?;
    drop(obtain_span);
    git.check_time()?;
    push::claim(ctl, "fetched")?;
    let store_span = trace::span("jj.fetch.store");
    let stored = fetch_objects::store(ctl, git, &push::open_odb(git)?, &got.commits, &got.shallow)?;
    drop(store_span);
    writeln!(
        ui.status(),
        "Fetched {} commits ({} objects, {} bytes) from {REMOTE}",
        got.commits.len(),
        stored.objects,
        stored.bytes
    )
    .map_err(CommandError::from)?;
    git.check_time()?;
    Ok(got)
}

async fn fetch_stage(
    ui: &mut Ui,
    ws: &mut jj_cli::cli_util::WorkspaceCommandHelper,
    from: &Source<'_>,
    git: &Git,
    stage: &Stage,
    landed: &mut Vec<(Tip, Option<CommitId>)>,
    span: &mut trace::Op,
) -> Result<(), Fail> {
    let wanted = &stage.names;
    let depths: &[usize] = if stage.extra { &EXTRA_DEPTHS } else { &DEPTHS };
    let repo = ws.repo().clone();
    let (old, pending) = compare(&repo, wanted, from.tips)?;
    if pending.is_empty() {
        return up_to_date(ui, wanted);
    }
    let taken = if stage.extra {
        Taken::Git { whole: false }
    } else {
        from_store(ui, from, &repo, &pending, span).await?
    };
    let (
        Fetched {
            tips,
            shallow,
            commits,
        },
        raw,
    ) = match taken {
        Taken::Held(got, raw) => {
            git.check_time()?;
            push::claim(from.ctl, "fetched")?;
            (got, Some(raw))
        }
        Taken::Git { whole } => (
            from_git(ui, from.ctl, git, &repo, &pending, (depths, whole)).await?,
            None,
        ),
    };
    if !stage.extra {
        span.set("commits", commits.len() as i64);
    }
    let got = Landing {
        tips: &tips,
        shallow: &shallow,
        raw: raw.as_ref(),
        settle: !stage.deferred,
    };
    record(ui, ws, wanted, &old, &got, &[]).await?;
    if stage.deferred {
        let before = before_tips(&tips, wanted, &old);
        landed.extend(tips.into_iter().zip(before));
    }
    Ok(())
}

pub(crate) struct Landing<'a> {
    pub tips: &'a [Tip],
    pub shallow: &'a [gix::ObjectId],
    pub raw: Option<&'a RawCommits>,
    pub settle: bool,
}

fn before_tips(tips: &[Tip], wanted: &[String], old: &[RemoteRef]) -> Vec<Option<CommitId>> {
    tips.iter()
        .map(|t| {
            wanted
                .iter()
                .zip(old)
                .find(|(name, _)| **name == t.name)
                .and_then(|(_, r)| r.target.as_normal().cloned())
        })
        .collect()
}

async fn settle_after(
    ui: &mut Ui,
    ws: &mut jj_cli::cli_util::WorkspaceCommandHelper,
    landed: &[(Tip, Option<CommitId>)],
    held: &[CommitId],
) -> Result<(), Fail> {
    if landed.is_empty() || is_quiet() {
        return Ok(());
    }
    let (tips, before): (Vec<Tip>, Vec<Option<CommitId>>) = landed.iter().cloned().unzip();
    let held: Vec<CommitId> = before
        .into_iter()
        .flatten()
        .chain(held.iter().cloned())
        .collect();
    let mut tx = ws.start_transaction();
    let settled = settle_landed(&mut tx, &tips, &held).await?;
    if settled.is_empty() {
        return Ok(());
    }
    tx.finish(ui, "settle landed commits".to_owned()).await?;
    for (local, landed) in settled {
        report(
            ui,
            &format!(
                "{}: landed as {}",
                short(&local.hex()),
                short(&landed.hex())
            ),
        )?;
    }
    Ok(())
}

/// The recorded `NAME@origin` of each wanted bookmark, and the wanted bookmarks whose commit at
/// origin differs from it.
pub(crate) fn compare(
    repo: &jj_lib::repo::ReadonlyRepo,
    wanted: &[String],
    tips: &std::collections::HashMap<String, String>,
) -> Result<(Vec<RemoteRef>, Vec<String>), Fail> {
    let mut old = vec![];
    for name in wanted {
        let symbol = RefName::new(name).to_remote_symbol(RemoteName::new(REMOTE));
        let current = repo.view().get_remote_bookmark(symbol).clone();
        if !current.target.is_resolved() {
            return Err(Fail::new(
                Outcome::Refused,
                format!("{name}@{REMOTE} is conflicted"),
            ));
        }
        old.push(current);
    }
    let pending = wanted
        .iter()
        .zip(&old)
        .filter(|(n, o)| o.target.as_normal().map(|c| c.hex()) != tips.get(*n).cloned())
        .map(|(n, _)| n.clone())
        .collect();
    Ok((old, pending))
}

pub(crate) fn up_to_date(ui: &mut Ui, wanted: &[String]) -> Result<(), Fail> {
    for name in wanted {
        report(ui, &format!("{name}: up to date"))?;
    }
    Ok(())
}

/// The shallow roots that earlier fetches recorded in the backend.
pub(crate) fn known_roots(repo: &jj_lib::repo::ReadonlyRepo) -> Result<HashSet<CommitId>, Fail> {
    Ok(repo
        .store()
        .backend()
        .downcast_ref::<motte_jj::backend::NativeBackend>()
        .ok_or_else(|| Fail::new(Outcome::Refused, "this repo has no native backend"))?
        .shallow_roots()
        .map_err(|e| Fail::new(Outcome::Refused, format!("cannot read the roots: {e}")))?
        .into_iter()
        .collect())
}

pub(crate) struct Wanted {
    pub names: Vec<String>,
    pub default: Option<String>,
}

pub(crate) fn tracked(repo: &jj_lib::repo::ReadonlyRepo) -> Vec<String> {
    let mut names: Vec<String> = repo
        .view()
        .remote_bookmarks(RemoteName::new(REMOTE))
        .filter(|(_, r)| r.is_tracked())
        .map(|(name, _)| name.as_str().to_owned())
        .collect();
    names.sort();
    names
}

pub(crate) fn wanted(
    ui: &mut Ui,
    names: &[String],
    tips: &std::collections::HashMap<String, String>,
    default: Option<&str>,
    tracked: &[String],
    include_others: bool,
) -> Result<Wanted, Fail> {
    if !names.is_empty() {
        if let Some(missing) = names.iter().find(|n| !tips.contains_key(*n)) {
            return Err(Fail::new(
                Outcome::Refused,
                format!("{REMOTE} has no bookmark {missing}"),
            ));
        }
        return Ok(Wanted {
            names: names.to_vec(),
            default: None,
        });
    }
    let default = default
        .filter(|d| tips.contains_key(*d))
        .or_else(|| DEFAULT_FALLBACK.into_iter().find(|d| tips.contains_key(*d)))
        .map(str::to_owned);
    let mut out: Vec<String> = default.iter().cloned().collect();
    out.extend(
        tracked
            .iter()
            .filter(|n| tips.contains_key(*n) && !out.contains(n))
            .cloned()
            .collect::<Vec<_>>(),
    );
    if !include_others {
        out.truncate(MAX_BOOKMARKS);
        return Ok(Wanted {
            names: out,
            default,
        });
    }
    let lead = out.len();
    let mut others: Vec<String> = tips.keys().filter(|n| !out.contains(n)).cloned().collect();
    others.sort();
    let total = lead + others.len();
    if total > MAX_BOOKMARKS {
        writeln!(
            ui.warning_default(),
            "{REMOTE} has {total} bookmarks; fetching {MAX_BOOKMARKS}: the default branch, the ones you track, then others by name. Name the rest with -b",
        )
        .map_err(CommandError::from)?;
        out.truncate(MAX_BOOKMARKS);
        others.truncate(MAX_BOOKMARKS.saturating_sub(lead));
    }
    out.extend(others);
    Ok(Wanted {
        names: out,
        default,
    })
}

/// Fetches the heads with more history until the walk reaches commits that jj holds, or, at the
/// deepest attempt, the shallow boundary of origin. Returns the commit that each head has now,
/// which can differ from the one `ls-remote` showed, the commits to write, and those of them
/// that become roots.
struct Fetched {
    tips: Vec<Tip>,
    commits: Vec<gix::ObjectId>,
    shallow: Vec<gix::ObjectId>,
}

/// Whether the store holds the new commits that git did not send with all of their objects. A root
/// that an earlier fetch recorded is trusted, like a commit of the index.
fn proven(
    ctl: &CtlClient,
    odb: &gix::odb::Handle,
    known: &HashSet<CommitId>,
    commits: &[gix::ObjectId],
    raw: &RawCommits,
) -> Result<bool, Fail> {
    let mut held = commits.to_vec();
    held.retain(|id| {
        fetch_objects::absent(odb, id) && !known.contains(&CommitId::from_bytes(id.as_bytes()))
    });
    if held.is_empty() {
        return Ok(true);
    }
    match held_fetch::prove(ctl, &held, raw, held_fetch::proof_end()) {
        Ok(_) => Ok(true),
        Err(Miss::Doubt(_)) => Ok(false),
        Err(Miss::Lost(f)) => Err(f),
    }
}

async fn obtain(
    git: &Git,
    ctl: &CtlClient,
    repo: &jj_lib::repo::ReadonlyRepo,
    pending: &[String],
    (depths, mut whole): (&[usize], bool),
) -> Result<Fetched, Fail> {
    let known = known_roots(repo)?;
    for (n, depth) in depths.iter().copied().enumerate() {
        let mut span = trace::span("jj.fetch.git");
        span.set("depth", depth as i64);
        git.fetch_heads(pending, depth)?;
        drop(span);
        let fetched = git.fetched()?;
        let mut tips = vec![];
        for name in pending {
            let id = fetched
                .get(name)
                .and_then(|s| CommitId::try_from_hex(s.as_str()))
                .ok_or_else(|| Fail::new(Outcome::Network, format!("git did not fetch {name}")))?;
            tips.push(Tip {
                name: name.clone(),
                id,
            });
        }
        let ids: Vec<gix::ObjectId> = tips.iter().map(|t| push::to_oid(&t.id)).collect();
        let odb = push::open_odb(git)?;
        let last = n + 1 == depths.len();
        loop {
            let rule = Rule::Git { last, whole };
            let index = repo.index();
            let walked = fetch_objects::walk(ctl, Some(&odb), index, &known, &ids, rule).await?;
            let Walk::Done {
                commits,
                shallow,
                raw,
            } = walked
            else {
                break;
            };
            if proven(ctl, &odb, &known, &commits, &raw)? {
                return Ok(Fetched {
                    tips,
                    commits,
                    shallow,
                });
            }
            whole = true;
        }
    }
    Err(Fail::new(
        Outcome::Refused,
        "origin did not send the commits of the fetched bookmarks",
    ))
}

/// Records each fetched head as `NAME@origin` in one operation, and forgets the `NAME@origin` of
/// each `gone` bookmark, keeping its local bookmark. A tracked bookmark whose local target is the
/// old `NAME@origin` follows it when that is a fast-forward.
pub(crate) async fn record(
    ui: &mut Ui,
    ws: &mut jj_cli::cli_util::WorkspaceCommandHelper,
    wanted: &[String],
    old: &[RemoteRef],
    got: &Landing<'_>,
    gone: &[String],
) -> Result<(), Fail> {
    let (tips, shallow) = (got.tips, got.shallow);
    let mut tx = ws.start_transaction();
    add_tips(&mut tx, tips, shallow, got.raw).await?;
    let mut lines = vec![];
    for (name, previous) in wanted.iter().zip(old) {
        let Some(tip) = tips.iter().find(|t| &t.name == name) else {
            lines.push(format!("{name}: up to date"));
            continue;
        };
        let before = previous.target.as_normal();
        lines.push(format!(
            "{name}: {} -> {}",
            before.map_or_else(|| "new".to_owned(), |c| short(&c.hex())),
            short(&tip.id.hex())
        ));
        let state = if previous.target.is_absent() {
            RemoteRefState::Tracked
        } else {
            previous.state
        };
        let symbol = RefName::new(name).to_remote_symbol(RemoteName::new(REMOTE));
        tx.repo_mut().set_remote_bookmark(
            symbol,
            RemoteRef {
                target: RefTarget::normal(tip.id.clone()),
                state,
            },
        );
        if state == RemoteRefState::Tracked {
            follow_local(ui, &mut tx, name, tip, before).await?;
        }
    }
    let before = before_tips(tips, wanted, old);
    let settled = if is_quiet() || !got.settle {
        vec![]
    } else {
        let held: Vec<CommitId> = before
            .into_iter()
            .flatten()
            .chain(tx.base_repo().view().heads().iter().cloned())
            .collect();
        settle_landed(&mut tx, tips, &held).await?
    };
    for (local, landed) in settled {
        lines.push(format!(
            "{}: landed as {}",
            short(&local.hex()),
            short(&landed.hex())
        ));
    }
    for name in gone {
        let symbol = RefName::new(name).to_remote_symbol(RemoteName::new(REMOTE));
        tx.repo_mut().set_remote_bookmark(
            symbol,
            RemoteRef {
                target: RefTarget::absent(),
                state: RemoteRefState::New,
            },
        );
        lines.push(format!("{name}: deleted on {REMOTE}"));
    }
    let description = format!("fetch {} from {REMOTE}", names(tips, gone));
    if is_quiet() {
        // The refs only: finishing as a command would make a new working-copy commit when the
        // fetched branch reaches `@`, and check it out.
        tx.into_inner()
            .commit(description)
            .await
            .map_err(CommandError::from)?;
    } else {
        tx.finish(ui, description).await?;
    }
    for line in lines {
        report(ui, &line)?;
    }
    Ok(())
}

/// The most new commits on the first-parent chain of each fetched tip that `settle_landed` looks at.
const LANDED_WALK: usize = 64;

/// Records each visible local commit that a fetched commit landed as rewritten into it, so the two
/// do not show as divergent: a land that rebases a branch keeps the change ID and makes a new
/// commit. The walk of each tip stops at an ancestor of a commit of `held`, which names the commit
/// that the remote bookmark named before and the heads that the repository had before the fetch, so
/// it reads only the new commits. The local commit
/// qualifies when it shares the change ID of a commit on that walk, is neither its ancestor nor
/// its descendant, and its change applied to the parent
/// of the landed commit gives exactly the landed tree. A local commit that differs, such as one
/// amended after the push, stays, and the divergence shows. Descendants of a hidden commit move
/// onto the landed one. Returns each pair of local and landed commit.
pub(crate) async fn settle_landed(
    tx: &mut jj_cli::cli_util::WorkspaceCommandTransaction<'_>,
    tips: &[Tip],
    held: &[CommitId],
) -> Result<Vec<(CommitId, CommitId)>, Fail> {
    let mut settled: Vec<(CommitId, CommitId)> = vec![];
    let mut seen = HashSet::new();
    let walk = landed_walk(tx, tips, held).await?;
    for tip in tips {
        let mut next = Some(tip.id.clone());
        for _ in 0..LANDED_WALK {
            let Some(id) = next.take() else { break };
            if id == *tx.repo().store().root_commit_id()
                || !walk.contains(&id)
                || !seen.insert(id.clone())
            {
                break;
            }
            let landed = tx
                .repo()
                .store()
                .get_commit_async(&id)
                .await
                .map_err(refused)?;
            next = landed.parent_ids().first().cloned();
            let Some(targets) = tx
                .repo()
                .resolve_change_id(landed.change_id())
                .await
                .map_err(refused)?
            else {
                continue;
            };
            let locals: Vec<CommitId> = targets
                .visible_with_offsets()
                .map(|(_, c)| c.clone())
                .filter(|c| *c != id && !settled.iter().any(|(l, _)| l == c))
                .collect();
            for local_id in locals {
                if qualifies(tx, tips, &landed, &local_id).await? {
                    tx.repo_mut()
                        .set_rewritten_commit(local_id.clone(), id.clone());
                    settled.push((local_id, id.clone()));
                }
            }
        }
    }
    if !settled.is_empty() {
        tx.repo_mut().rebase_descendants().await.map_err(refused)?;
    }
    Ok(settled)
}

/// The commits that `settle_landed` may visit, read ahead so that the time does not grow with the
/// number of requests in series.
async fn landed_walk(
    tx: &jj_cli::cli_util::WorkspaceCommandTransaction<'_>,
    tips: &[Tip],
    held: &[CommitId],
) -> Result<HashSet<CommitId>, Fail> {
    use futures::TryStreamExt as _;
    use jj_lib::revset::ResolvedRevsetExpression as Expr;
    let heads = Expr::commits(tips.iter().map(|t| t.id.clone()).collect());
    let known = Expr::commits(held.to_vec()).ancestors();
    let chain = heads
        .first_ancestors_range(0..LANDED_WALK as u64)
        .minus(&known);
    let ids: Vec<CommitId> = chain
        .evaluate(tx.repo())
        .map_err(refused)?
        .stream()
        .try_collect()
        .await
        .map_err(refused)?;
    if let Some(native) = tx
        .repo()
        .store()
        .backend()
        .downcast_ref::<motte_jj::backend::NativeBackend>()
    {
        native.prefetch_commits(&ids, motte_jj::stores::prefetch_width());
    }
    Ok(ids.into_iter().collect())
}

fn refused(e: impl std::fmt::Display) -> Fail {
    Fail::new(Outcome::Refused, e.to_string())
}

/// Whether `local_id` is the commit that `landed` landed: a single-parent commit like it, not in
/// the fetched history, neither its ancestor nor its descendant, whose change applied to the parent
/// of `landed` gives exactly its tree, and whose descendants, itself included, are all rewritable.
/// A merge is never one, because its delta over the merged parents hides what the other parents
/// bring.
async fn qualifies(
    tx: &jj_cli::cli_util::WorkspaceCommandTransaction<'_>,
    tips: &[Tip],
    landed: &jj_lib::commit::Commit,
    local_id: &CommitId,
) -> Result<bool, Fail> {
    let index = tx.repo().index();
    for tip in tips {
        if index
            .is_ancestor(local_id, &tip.id)
            .await
            .map_err(refused)?
        {
            return Ok(false);
        }
    }
    if index
        .is_ancestor(landed.id(), local_id)
        .await
        .map_err(refused)?
    {
        return Ok(false);
    }
    let local = tx
        .repo()
        .store()
        .get_commit_async(local_id)
        .await
        .map_err(refused)?;
    if local.parent_ids().len() != 1 || landed.parent_ids().len() != 1 {
        return Ok(false);
    }
    let rebased = jj_lib::merged_tree::MergedTree::merge(jj_lib::merge::Merge::from_vec(vec![
        (
            landed.parent_tree(index).await.map_err(refused)?,
            String::new(),
        ),
        (
            local.parent_tree(index).await.map_err(refused)?,
            String::new(),
        ),
        (local.tree(), String::new()),
    ]))
    .await
    .map_err(refused)?;
    if rebased.tree_ids() != landed.tree_ids() {
        return Ok(false);
    }
    let rewritten =
        jj_lib::revset::ResolvedRevsetExpression::commits(vec![local_id.clone()]).descendants();
    Ok(tx
        .base_workspace_helper()
        .check_rewritable_expr(&rewritten)
        .await
        .is_ok())
}

/// Records the shallow roots and makes each fetched tip a head.
async fn add_tips(
    tx: &mut jj_cli::cli_util::WorkspaceCommandTransaction<'_>,
    tips: &[Tip],
    shallow: &[gix::ObjectId],
    raw: Option<&std::collections::HashMap<gix::ObjectId, Vec<u8>>>,
) -> Result<(), Fail> {
    if !shallow.is_empty() {
        let ids: Vec<CommitId> = shallow
            .iter()
            .map(|i| CommitId::from_bytes(i.as_bytes()))
            .collect();
        let backend = tx.repo().store().backend();
        let native = backend
            .downcast_ref::<motte_jj::backend::NativeBackend>()
            .ok_or_else(|| Fail::new(Outcome::Refused, "this repo has no native backend"))?;
        native
            .add_shallow(&ids)
            .map_err(|e| Fail::new(Outcome::Refused, format!("cannot record the roots: {e}")))?;
    }
    if let Some(raw) = raw
        && let Some(native) = tx
            .repo()
            .store()
            .backend()
            .downcast_ref::<motte_jj::backend::NativeBackend>()
    {
        let held: Vec<(CommitId, &[u8])> = raw
            .iter()
            .map(|(id, data)| (CommitId::from_bytes(id.as_bytes()), data.as_slice()))
            .collect();
        native.seed_commits(held.iter().map(|(id, data)| (id, *data)));
    }
    let mut commits = vec![];
    for t in tips {
        commits.push(
            tx.repo()
                .store()
                .get_commit_async(&t.id)
                .await
                .map_err(|e| Fail::new(Outcome::Refused, format!("{}: {e}", t.name)))?,
        );
    }
    tx.repo_mut()
        .add_heads(&commits)
        .await
        .map_err(|e| Fail::new(Outcome::Refused, e.to_string()))?;
    Ok(())
}

/// Moves the local bookmark of a tracked `NAME@origin` to the tip when its target is the old
/// `NAME@origin` and the move is a fast-forward, and warns when it stays elsewhere.
async fn follow_local(
    ui: &mut Ui,
    tx: &mut jj_cli::cli_util::WorkspaceCommandTransaction<'_>,
    name: &str,
    tip: &Tip,
    before: Option<&CommitId>,
) -> Result<(), Fail> {
    let local = tx
        .repo()
        .view()
        .get_local_bookmark(RefName::new(name))
        .clone();
    let follows = match (before, local.as_normal()) {
        (None, _) => local.is_absent(),
        (Some(b), Some(l)) if b == l => tx
            .repo()
            .index()
            .is_ancestor(b, &tip.id)
            .await
            .unwrap_or(false),
        _ => false,
    };
    if follows {
        tx.repo_mut()
            .set_local_bookmark_target(RefName::new(name), RefTarget::normal(tip.id.clone()));
    } else if local.as_normal() != Some(&tip.id) {
        writeln!(
            ui.warning_default(),
            "bookmark {name} is not at {name}@{REMOTE}; run jj rebase -d {name}@{REMOTE} or jj bookmark set"
        )
        .map_err(CommandError::from)?;
    }
    Ok(())
}

fn names(tips: &[Tip], gone: &[String]) -> String {
    tips.iter()
        .map(|t| t.name.as_str())
        .chain(gone.iter().map(String::as_str))
        .collect::<Vec<_>>()
        .join(", ")
}

fn short(hex: &str) -> String {
    hex[..12.min(hex.len())].to_owned()
}

#[cfg(test)]
mod quiet_tests {
    use super::is_quiet;

    #[test]
    fn quiet_of_one_command_is_not_quiet_of_the_next() {
        let (first, first_guard) = motte_jj::context::begin();
        first
            .quiet
            .store(true, std::sync::atomic::Ordering::Relaxed);
        assert!(is_quiet());
        drop(first_guard);
        let (_second, _guard) = motte_jj::context::begin();
        assert!(!is_quiet());
    }
}
