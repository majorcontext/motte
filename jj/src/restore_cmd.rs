use std::collections::{HashMap, HashSet};
use std::io::Write as _;
use std::path::{Path, PathBuf};

use jj_cli::cli_util::CommandHelper;
use jj_cli::command_error::CommandError;
use jj_cli::ui::Ui;
use jj_lib::backend::CommitId;
use jj_lib::content_hash::blake2b_hash;
use jj_lib::object_id::ObjectId as _;
use jj_lib::op_store::{OperationId, View, ViewId};
use jj_lib::ref_name::WorkspaceName;
use jj_lib::repo::{ReadonlyRepo, Repo as _};
use jj_lib::workspace::Workspace;
use motte_jj::backend::NativeBackend;
use motte_jj::ctl::{Code, CtlClient, ObjectStore as _, StoreError};
use motte_jj::head_index;
use motte_jj::stores::{
    FLUSHED_FILE, LocalOnly, RESTORE_LIST_MAX, get_restore_list, get_shallow, prefetch_ops,
};
use motte_jj::trace::span;
use motte_jj::wc::{LockedVfsWorkingCopy, conflict_markers};

use crate::init_cmd::{
    OriginArgs, WALK_LIMIT, check_mount_tree, init_on, link_jj, new_workspace, shallow_boundary,
};
use crate::{cmd_err, repo_config, snapshot_cmd};

#[derive(clap::Args, Clone, Debug)]
pub(crate) struct AttachArgs {
    /// Daemon control socket
    #[arg(long)]
    sock: PathBuf,
    /// Mount point of the lazy file system, which shows the working-copy commit of the operation
    #[arg(long)]
    mount: PathBuf,
    /// Directory outside the mount that holds .jj
    #[arg(long)]
    jj_root: PathBuf,
    /// Commit that the mount serves, which a flush named for the working-copy commit
    #[arg(long)]
    commit: String,
    /// Operation that the op log must be at
    #[arg(long)]
    op: String,
}

#[derive(clap::Args, Clone, Debug)]
pub(crate) struct RestoreArgs {
    /// Daemon control socket
    #[arg(long)]
    sock: PathBuf,
    /// Mount point of the lazy file system, which shows the working-copy commit of the operation
    #[arg(long)]
    mount: PathBuf,
    /// Directory outside the mount that holds .jj (linked into the mount as a symlink)
    #[arg(long)]
    jj_root: PathBuf,
    /// Commit that the mount serves, which a flush named for the working-copy commit
    #[arg(long)]
    commit: String,
    /// Operation to restore
    #[arg(long)]
    op: String,
    /// Commit that the workspace was initialized on, whose parents the store does not serve
    #[arg(long)]
    base: String,
    /// Daemon connections that the restore reads on at once [default: $MOTTE_RESTORE_PREFETCH, or
    /// 64]
    #[arg(long)]
    prefetch_width: Option<usize>,
    #[command(flatten)]
    origin: OriginArgs,
}

/// The daemon connections that a restore reads on at once: the flag, else the width of the
/// stores, and 0 counts as 1.
fn prefetch_width(flag: Option<usize>) -> usize {
    flag.map_or_else(motte_jj::stores::prefetch_width, |w| w.max(1))
}

pub(crate) async fn restore(
    ui: &mut Ui,
    helper: &CommandHelper,
    args: RestoreArgs,
) -> Result<(), CommandError> {
    let mount = std::fs::canonicalize(&args.mount).map_err(cmd_err)?;
    if std::fs::symlink_metadata(mount.join(".jj")).is_ok() {
        return Err(cmd_err("the mount already has a .jj"));
    }
    std::fs::create_dir_all(&args.jj_root).map_err(cmd_err)?;
    let jj_root = std::fs::canonicalize(&args.jj_root).map_err(cmd_err)?;
    let sock = std::fs::canonicalize(&args.sock).map_err(cmd_err)?;
    let head = OperationId::try_from_hex(&args.op).ok_or_else(|| cmd_err("bad operation id"))?;
    let ctl = CtlClient::new(&sock);
    let width = prefetch_width(args.prefetch_width);
    // The record of the head needs only the head, like the shallow roots of init, so it is read
    // at the same time on a second connection when the width allows one; its phase then waits.
    let record = (width > 1).then(|| {
        let (sock, head, ctx) = (sock.clone(), head.hex(), ctl.context().clone());
        std::thread::spawn(motte_jj::context::bound_with(
            Some(ctx.clone()),
            move || head_index::get(&CtlClient::new_in(ctx, sock), &head),
        ))
    });
    let phase = span("jj.restore.init");
    let base_oid = gix::ObjectId::from_hex(args.base.as_bytes()).map_err(cmd_err)?;
    let shallow = match get_shallow(&ctl, &head.hex()).map_err(cmd_err)? {
        Some(roots) => roots,
        None => shallow_boundary(&ctl, base_oid, WALK_LIMIT)?,
    };
    let local = LocalOnly::enter();
    let (mut workspace, repo) = new_workspace(ui, helper, &mount, &jj_root, &sock, shallow).await?;
    drop(local);
    args.origin
        .write(ui, helper, workspace.repo_path(), &args.base)?;

    drop(phase);
    // The mount reader takes one connection of the width while it runs.
    let op_width = width - usize::from(width > 1);
    let mount_reads = (width > 1).then(|| {
        let (repo, sock, commit) = (repo.clone(), sock.clone(), args.commit.clone());
        let ctx = ctl.context().clone();
        std::thread::spawn(motte_jj::context::bound_with(
            Some(ctx.clone()),
            move || read_mount_commit(&repo, &CtlClient::new_in(ctx, sock), &commit),
        ))
    });

    let repo_path = workspace.repo_path().to_owned();
    let (fetched, view_heads) =
        restore_op_log(ui, &ctl, &repo, &repo_path, &head, record, op_width).await?;
    settle_head(&repo, &repo_path, &head, fetched, view_heads, op_width)?;

    let phase = span("jj.restore.adopt");
    let raw = mount_reads.and_then(|reads| reads.join().ok().flatten());
    let wc_id = adopt_mount(
        &mut workspace,
        &ctl,
        &head,
        &args.commit,
        raw,
        &mount,
        &jj_root,
    )
    .await?;
    drop(phase);
    if let Some(branch) = args.origin.branch()? {
        let _phase = span("jj.restore.branch");
        let base = CommitId::try_from_hex(&args.base).ok_or_else(|| cmd_err("bad commit id"))?;
        branch.restore(ui, &mut workspace, &base).await?;
    }
    writeln!(
        ui.status(),
        "Restored motte workspace at operation {} (working copy {})",
        head.hex(),
        wc_id.hex()
    )?;
    Ok(())
}

fn settle_head(
    repo: &ReadonlyRepo,
    repo_path: &Path,
    head: &OperationId,
    fetched: String,
    view_heads: HashSet<CommitId>,
    width: usize,
) -> Result<(), CommandError> {
    let view_heads: Vec<CommitId> = view_heads.into_iter().collect();
    let phase = span("jj.restore.view_heads");
    native(repo)?.prefetch_commits(&view_heads, width);
    drop(phase);
    let heads = repo_path.join("op_heads").join("heads");
    for entry in std::fs::read_dir(&heads).map_err(cmd_err)? {
        std::fs::remove_file(entry.map_err(cmd_err)?.path()).map_err(cmd_err)?;
    }
    std::fs::write(heads.join(head.hex()), b"").map_err(cmd_err)?;
    std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(repo_path.join(FLUSHED_FILE))
        .and_then(|mut f| f.write_all(fetched.as_bytes()))
        .map_err(cmd_err)?;
    Ok(())
}

/// Rebuilds the `.jj` of the mount and returns the held marker file. The caller removes the
/// marker when it has published the rebuilt repo, so a crash before that rebuilds again.
pub(crate) async fn recover(
    ui: &mut Ui,
    helper: &CommandHelper,
    mount: &Path,
    jj_root: &Path,
    sock: &Path,
    op: Option<&str>,
    accept_lost: bool,
) -> Result<std::fs::File, CommandError> {
    refuse_legacy_unsynced(mount, accept_lost)?;
    let running = begin_rebuild(mount, jj_root)?;
    rebuild(ui, helper, mount, jj_root, sock, op).await?;
    Ok(running)
}

/// A mount that a v0.40.0 shim wrote to can hold a marker that lists operations that never reached
/// the remote op heads, and a rebuild drops them. It fails with `unsynced_ops_lost` unless
/// `accept_lost` is set, and then it names them on stderr. An empty marker is removed.
fn refuse_legacy_unsynced(mount: &Path, accept_lost: bool) -> Result<(), CommandError> {
    let heads = motte_jj::stores::legacy_heads_in_mount(mount).map_err(|e| {
        cmd_err(format!(
            "unsynced_ops_unreadable: the legacy marker of the mount cannot be read ({e}); a rebuild would drop what it lists"
        ))
    })?;
    if !heads.is_empty() {
        let named = heads.join(",");
        if !accept_lost {
            return Err(cmd_err(format!(
                "unsynced_ops_lost: the operations {named} never reached the remote op heads and a rebuild drops them; pass --accept-lost-ops to rebuild without them"
            )));
        }
        eprintln!("motte: lost-ops {named}");
    }
    motte_jj::stores::remove_legacy_in_mount(mount).map_err(cmd_err)
}

/// Rebuilds the `.jj` that a mount lost, from the store and the daemon alone: the repo is the op
/// log at `op`, else at the single remote op head, and the working-copy state is the working-copy
/// commit of that head, as it was after the last snapshot of a live workspace. The next snapshot
/// then holds every edit of the mount. A store with no op head starts a workspace on a commit of
/// the base tree. More than one head is an error, because the store cannot say which one the
/// mount belongs to.
async fn rebuild(
    ui: &mut Ui,
    helper: &CommandHelper,
    mount: &Path,
    jj_root: &Path,
    sock: &Path,
    op: Option<&str>,
) -> Result<(), CommandError> {
    let ctl = CtlClient::new(sock);
    let Some(head) = pick_head(&ctl, op)? else {
        return start_fresh(ui, helper, &ctl, mount, jj_root, sock).await;
    };
    let width = prefetch_width(None);
    let recorded = get_shallow(&ctl, &head.hex()).map_err(cmd_err)?;
    let shallow = recorded.clone().unwrap_or_default();
    let local = LocalOnly::enter();
    let (mut workspace, repo) = new_workspace(ui, helper, mount, jj_root, sock, shallow).await?;
    drop(local);
    repo_config::write(ui, helper, workspace.repo_path(), None, None, None, None)?;
    let repo_path = workspace.repo_path().to_owned();
    let (fetched, view_heads) =
        restore_op_log(ui, &ctl, &repo, &repo_path, &head, None, width).await?;
    if recorded.is_none() {
        let roots = boundary_of(&ctl, repo.store().root_commit_id(), &view_heads)?;
        native(&repo)?.add_shallow(&roots).map_err(cmd_err)?;
    }
    settle_head(&repo, &repo_path, &head, fetched, view_heads, width)?;
    let wc_id = adopt(
        &mut workspace,
        &ctl,
        &head,
        TreeSource::Head,
        mount,
        jj_root,
    )
    .await?;
    writeln!(
        ui.status(),
        "Recovered motte workspace at operation {} (working copy {})",
        head.hex(),
        wc_id.hex()
    )?;
    Ok(())
}

/// The file of `jj_root` that exists while a rebuild runs. A flush that finds it rebuilds again,
/// because the `.jj` beside it may be half built.
pub(crate) const REBUILDING: &str = ".jj.rebuilding";

pub(crate) fn mount_root(cwd: &Path) -> Option<&Path> {
    cwd.ancestors()
        .find(|dir| std::fs::symlink_metadata(dir.join(".jj")).is_ok())
}

pub(crate) fn linked_root(cwd: &Path) -> Option<PathBuf> {
    std::fs::read_link(mount_root(cwd)?.join(".jj"))
        .ok()?
        .parent()
        .map(Path::to_owned)
}

/// Sets a broken `.jj` of `jj_root` aside, and marks the rebuild as running. The link of the mount
/// stays until the new `.jj` is complete, so a crash leaves the way to `jj_root`.
fn begin_rebuild(mount: &Path, jj_root: &Path) -> Result<std::fs::File, CommandError> {
    if let Ok(meta) = std::fs::symlink_metadata(mount.join(".jj"))
        && !meta.file_type().is_symlink()
    {
        return Err(cmd_err("the mount has a .jj that is no link"));
    }
    std::fs::create_dir_all(jj_root).map_err(cmd_err)?;
    let marker = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(jj_root.join(REBUILDING))
        .map_err(cmd_err)?;
    marker.try_lock().map_err(|e| match e {
        std::fs::TryLockError::WouldBlock => cmd_err("another rebuild of the .jj is running"),
        std::fs::TryLockError::Error(e) => cmd_err(e),
    })?;
    scrub_staged_links(mount, jj_root);
    let broken = jj_root.join(".jj");
    if std::fs::symlink_metadata(&broken).is_ok() {
        let stamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        std::fs::rename(&broken, jj_root.join(format!(".jj.lost-{stamp}"))).map_err(cmd_err)?;
    }
    Ok(marker)
}

/// The most bytes of op log objects that a restore holds before it writes them.
const PREFETCH_BYTES: usize = 64 << 20;

fn native(repo: &ReadonlyRepo) -> Result<&NativeBackend, CommandError> {
    repo.store()
        .backend_impl::<NativeBackend>()
        .ok_or_else(|| cmd_err("this repo has no native backend"))
}

type Early = HashMap<(&'static str, String), Vec<u8>>;

/// Brings the op log of `head` into the repo: from the commit index record of the head when it
/// fits, else by the walk. Returns the IDs of the operations it wrote, one for each line, and the
/// heads and working-copy commits of the views that it read.
type Record =
    std::thread::JoinHandle<Result<Option<head_index::HeadIndex>, motte_jj::ctl::StoreError>>;

async fn restore_op_log(
    ui: &mut Ui,
    ctl: &CtlClient,
    repo: &ReadonlyRepo,
    repo_path: &Path,
    head: &OperationId,
    record: Option<Record>,
    width: usize,
) -> Result<(String, HashSet<CommitId>), CommandError> {
    let index_dir = repo_path.join("index");
    let phase = span("jj.restore.record");
    let index = match record {
        Some(read) => read
            .join()
            .map_err(|_| cmd_err("the read of the index record panicked"))?,
        None => head_index::get(ctl, &head.hex()),
    }
    .map_err(cmd_err)?
    .filter(|i| Some(i.version) == head_index::local_version(&index_dir));
    drop(phase);
    let mut view_heads = HashSet::new();
    let mut fetched = None;
    if let Some(index) = &index {
        let phase = span("jj.restore.head");
        match head_only(ctl, repo, repo_path, head, index, width, &mut view_heads).await {
            Ok(f) => fetched = Some(f),
            Err(e) => {
                writeln!(
                    ui.warning_default(),
                    "the commit index of the head is unusable, so the restore walks the op log: {}",
                    e.error
                )?;
                forget_head(repo_path, head, index);
                view_heads.clear();
            }
        }
        drop(phase);
    }
    let fetched = match fetched {
        Some(f) => f,
        None => {
            let mut early = prefetch(ctl, repo, head, width)?;
            let _phase = span("jj.restore.op_walk");
            fetch_op_log(
                ctl,
                repo,
                repo_path,
                head,
                &mut early,
                &mut view_heads,
                true,
            )
            .await?
        }
    };
    Ok((fetched, view_heads))
}

/// Restores the head alone from its index record: reads the head operation, its view and the
/// segments, then checks that the record belongs to this head and that the index holds every head
/// and working-copy commit of its view. Returns the IDs of the operations it wrote.
async fn head_only(
    ctl: &CtlClient,
    repo: &ReadonlyRepo,
    repo_path: &Path,
    head: &OperationId,
    index: &head_index::HeadIndex,
    width: usize,
    view_heads: &mut HashSet<CommitId>,
) -> Result<String, CommandError> {
    let index_dir = repo_path.join("index");
    let mut early = fetch_head(ctl, &index_dir, repo_path, head, index, width)?;
    let fetched = fetch_op_log(ctl, repo, repo_path, head, &mut early, view_heads, false).await?;
    let op = repo.loader().load_operation(head).await.map_err(cmd_err)?;
    if op.view_id().hex() != index.view {
        return Err(cmd_err("the record names another view than the head"));
    }
    let at_head = repo.loader().load_at(&op).await.map_err(cmd_err)?;
    let view = at_head.view().store_view();
    for id in view.head_ids.iter().chain(view.wc_commit_ids.values()) {
        if !at_head.index().has_id(id).await.map_err(cmd_err)? {
            return Err(cmd_err(format!("the index lacks commit {}", id.hex())));
        }
    }
    Ok(fetched)
}

/// Removes what a failed `head_only` wrote, so the op log walk fetches the head again and jj
/// builds the index from the op log.
fn forget_head(repo_path: &Path, head: &OperationId, index: &head_index::HeadIndex) {
    head_index::forget(&repo_path.join("index"), &head.hex());
    let ops = repo_path.join("op_store");
    let _ = std::fs::remove_file(ops.join("operations").join(head.hex()));
    let _ = std::fs::remove_file(ops.join("views").join(&index.view));
}

/// Reads the head operation and its view into the returned map and the commit index of the head
/// into the index store, on `width` connections at once between them. The op log walk then
/// stops at the head, and the op store reads an older operation from the daemon when a command
/// reaches it.
fn fetch_head(
    ctl: &CtlClient,
    index_dir: &Path,
    repo_path: &Path,
    head: &OperationId,
    index: &head_index::HeadIndex,
    width: usize,
) -> Result<Early, CommandError> {
    let ops = [(head.hex(), index.view.clone())];
    let download = |w| head_index::download(ctl, index_dir, repo_path, &head.hex(), index, w);
    if width < 2 {
        download(1).map_err(cmd_err)?;
        return Ok(prefetch_ops(ctl, &ops, 1, PREFETCH_BYTES, None));
    }
    let op_width = if width < 4 { 1 } else { 2 };
    std::thread::scope(|scope| {
        let segments = scope.spawn(motte_jj::context::bound_with(
            Some(ctl.context().clone()),
            || download(width - op_width),
        ));
        let early = prefetch_ops(ctl, &ops, op_width, PREFETCH_BYTES, None);
        segments
            .join()
            .unwrap_or_else(|_| Err(StoreError::Local("the index download panicked".into())))
            .map(|()| early)
    })
    .map_err(cmd_err)
}

/// Reads the restore list of `head`, then its commits into the commit cache of the backend and
/// its op log objects into the returned map, all at once, on `width` connections between them. A head flushed without a list reads
/// nothing here.
fn prefetch(
    ctl: &CtlClient,
    repo: &ReadonlyRepo,
    head: &OperationId,
    width: usize,
) -> Result<Early, CommandError> {
    let phase = span("jj.restore.list");
    let Some(list) = get_restore_list(ctl, &head.hex()).map_err(cmd_err)? else {
        return Ok(Early::new());
    };
    drop(phase);
    let _phase = span("jj.restore.prefetch");
    let backend = native(repo)?;
    if width < 2 {
        backend.prefetch_commits(&list.commits, 1);
        return Ok(prefetch_ops(ctl, &list.ops, 1, PREFETCH_BYTES, None));
    }
    Ok(std::thread::scope(|scope| {
        scope.spawn(motte_jj::context::bound_with(
            Some(ctl.context().clone()),
            || backend.prefetch_commits(&list.commits, width / 2),
        ));
        prefetch_ops(ctl, &list.ops, width - width / 2, PREFETCH_BYTES, None)
    }))
}

/// Reads the operations from `head` back to the ones that the repo holds, with their views, into
/// the op store of the repo, and returns the IDs of the operations, one for each line. It adds the
/// heads and working-copy commits of each view to `view_heads`, which the index build reads, up to
/// `RESTORE_LIST_MAX` distinct commits. An
/// object is taken from `early` when it is there. An object whose content does not hash to its ID
/// is refused.
async fn fetch_op_log(
    ctl: &CtlClient,
    repo: &ReadonlyRepo,
    repo_path: &Path,
    head: &OperationId,
    early: &mut Early,
    view_heads: &mut HashSet<CommitId>,
    walk: bool,
) -> Result<String, CommandError> {
    let op_store = repo_path.join("op_store");
    let root = repo.op_store().root_operation_id().clone();
    let mut fetched = String::new();
    let mut todo = vec![head.clone()];
    while let Some(id) = todo.pop() {
        let hex = id.hex();
        let path = op_store.join("operations").join(&hex);
        if id == root || path.exists() {
            continue;
        }
        fetched.push_str(&hex);
        fetched.push('\n');
        let data = match early.remove(&("operations", hex.clone())) {
            Some(data) => data,
            None => ctl.getop("operations", &hex).map_err(cmd_err)?,
        };
        std::fs::write(&path, data).map_err(cmd_err)?;
        let op = match repo.loader().load_operation(&id).await {
            Ok(op) if blake2b_hash(op.store_operation()).to_vec() == id.as_bytes() => op,
            other => {
                std::fs::remove_file(&path).map_err(cmd_err)?;
                other.map_err(cmd_err)?;
                return Err(cmd_err(format!(
                    "the daemon sent bytes that are not operation {hex}"
                )));
            }
        };
        let view = match fetch_view(ctl, repo, &op_store, op.view_id(), early).await {
            Ok(view) => view,
            Err(e) => {
                std::fs::remove_file(&path).map_err(cmd_err)?;
                return Err(e);
            }
        };
        for id in view.head_ids.iter().chain(view.wc_commit_ids.values()) {
            if view_heads.len() < RESTORE_LIST_MAX {
                view_heads.insert(id.clone());
            }
        }
        if walk {
            todo.extend(op.parent_ids().iter().cloned());
        }
    }
    Ok(fetched)
}

async fn fetch_view(
    ctl: &CtlClient,
    repo: &ReadonlyRepo,
    op_store: &Path,
    id: &ViewId,
    early: &mut Early,
) -> Result<View, CommandError> {
    let hex = id.hex();
    let path = op_store.join("views").join(&hex);
    let data = match early.remove(&("views", hex.clone())) {
        Some(data) => data,
        None => ctl.getop("views", &hex).map_err(cmd_err)?,
    };
    std::fs::write(&path, data).map_err(cmd_err)?;
    let view = repo.op_store().read_view(id).await;
    if let Ok(v) = view.as_ref()
        && blake2b_hash(v).to_vec() == id.as_bytes()
    {
        return view.map_err(cmd_err);
    }
    std::fs::remove_file(&path).map_err(cmd_err)?;
    view.map_err(cmd_err)?;
    Err(cmd_err(format!(
        "the daemon sent bytes that are not view {hex}"
    )))
}

pub(crate) async fn attach(
    ui: &mut Ui,
    helper: &CommandHelper,
    args: AttachArgs,
) -> Result<(), CommandError> {
    let mount = std::fs::canonicalize(&args.mount).map_err(cmd_err)?;
    if std::fs::symlink_metadata(mount.join(".jj")).is_ok() {
        return Err(cmd_err("the mount already has a .jj"));
    }
    let jj_root = std::fs::canonicalize(&args.jj_root).map_err(cmd_err)?;
    let head = OperationId::try_from_hex(&args.op).ok_or_else(|| cmd_err("bad operation id"))?;
    let mut workspace = helper.load_workspace_at(&jj_root, helper.settings())?;
    let ctl = CtlClient::new(&args.sock);
    let wc_id = adopt_mount(
        &mut workspace,
        &ctl,
        &head,
        &args.commit,
        None,
        &mount,
        &jj_root,
    )
    .await?;
    repo_config::write(ui, helper, workspace.repo_path(), None, None, None, None)?;
    writeln!(
        ui.status(),
        "Attached motte workspace at operation {} (working copy {})",
        head.hex(),
        wc_id.hex()
    )?;
    Ok(())
}

/// Checks that the op log is at `head`, that `mounted` is the commit that a flush named for its
/// working-copy commit and that the daemon shows its tree; records the working-copy tree, with the
/// marker length of each conflicted file, and links `.jj` into the mount.
/// Reads the mount commit, the working-copy commit that its message names when it is a
/// materialized one, and the root trees of both into the caches of the backend, and returns the
/// bytes of the mount commit. Adopt reads them one after another at the end of a restore; they
/// need only `--commit`, so they are read while the op log is read. `None` leaves every read to
/// adopt.
fn read_mount_commit(repo: &ReadonlyRepo, ctl: &CtlClient, mounted: &str) -> Option<Vec<u8>> {
    use jj_lib::backend::Backend as _;
    let backend = native(repo).ok()?;
    let (_, raw) = ctl
        .get(&gix::ObjectId::from_hex(mounted.as_bytes()).ok()?)
        .ok()?;
    let named = materialized_wc(&raw);
    let ids: Vec<CommitId> = CommitId::try_from_hex(mounted)
        .into_iter()
        .chain(named)
        .collect();
    backend.prefetch_commits(&ids, 1);
    for id in &ids {
        let Ok(commit) = pollster::block_on(backend.read_commit(id)) else {
            continue;
        };
        for tree in commit.root_tree.iter() {
            let _ =
                pollster::block_on(backend.read_tree(jj_lib::repo_path::RepoPath::root(), tree));
        }
    }
    Some(raw)
}

/// The working-copy commit that the last line of a materialized mount commit names.
fn materialized_wc(raw: &[u8]) -> Option<CommitId> {
    let text = std::str::from_utf8(raw.strip_suffix(b"\n")?).ok()?;
    CommitId::try_from_hex(
        text.rsplit('\n')
            .next()?
            .strip_prefix("materialized working copy ")?,
    )
}

#[cfg(test)]
#[test]
fn a_materialized_commit_names_its_working_copy_commit_and_another_commit_none() {
    let id = "0123456789abcdef0123456789abcdef01234567";
    let raw = format!("tree x\n\nwc\n\nmaterialized working copy {id}\n");
    assert_eq!(materialized_wc(raw.as_bytes()), CommitId::try_from_hex(id));
    assert_eq!(
        materialized_wc(format!("tree x\n\n{id}\n").as_bytes()),
        None
    );
}

async fn adopt_mount(
    workspace: &mut Workspace,
    ctl: &CtlClient,
    head: &OperationId,
    mounted: &str,
    raw: Option<Vec<u8>>,
    mount: &Path,
    jj_root: &Path,
) -> Result<CommitId, CommandError> {
    adopt(
        workspace,
        ctl,
        head,
        TreeSource::Mounted { mounted, raw },
        mount,
        jj_root,
    )
    .await
}

enum TreeSource<'a> {
    /// The working-copy commit of the head, which the mount commit `mounted` must name.
    Mounted {
        mounted: &'a str,
        raw: Option<Vec<u8>>,
    },
    /// The working-copy commit of the head, as a live workspace holds it after its last snapshot:
    /// the mount may serve an older commit, and the dirty set of the daemon is relative to that.
    Head,
}

async fn adopt(
    workspace: &mut Workspace,
    ctl: &CtlClient,
    head: &OperationId,
    source: TreeSource<'_>,
    mount: &Path,
    jj_root: &Path,
) -> Result<CommitId, CommandError> {
    let phase = span("jj.restore.index");
    let local = LocalOnly::enter();
    let repo = workspace
        .repo_loader()
        .load_at_head(Some(workspace.workspace_name()))
        .await
        .map_err(cmd_err)?;
    drop(local);
    drop(phase);
    if repo.op_id() != head {
        return Err(cmd_err(format!(
            "the op log is at {}, not {}",
            repo.op_id().hex(),
            head.hex()
        )));
    }
    let wc_id = repo
        .view()
        .get_wc_commit_id(WorkspaceName::DEFAULT)
        .ok_or_else(|| cmd_err("the operation has no working-copy commit"))?
        .clone();
    let wc_commit = repo
        .store()
        .get_commit_async(&wc_id)
        .await
        .map_err(cmd_err)?;
    if let TreeSource::Mounted { mounted, raw } = source {
        check_names_wc(ctl, &wc_commit, mounted, raw)?;
    }
    let tree = wc_commit.tree();
    let markers = conflict_markers(repo.store(), &tree)
        .await
        .map_err(cmd_err)?;
    let published = workspace.repo_path().join(snapshot_cmd::PUBLISHED_FILE);
    let mut locked = workspace
        .start_working_copy_mutation()
        .await
        .map_err(cmd_err)?;
    let wc = locked
        .locked_wc()
        .downcast_mut::<LockedVfsWorkingCopy>()
        .ok_or_else(|| cmd_err("not a motte-vfs working copy"))?;
    wc.adopt_tree(tree);
    wc.adopt_conflict_markers(markers);
    match std::fs::remove_file(published) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(cmd_err(e)),
        _ => {}
    }
    locked.finish(head.clone()).await.map_err(cmd_err)?;
    link_jj(mount, jj_root)?;
    Ok(wc_id)
}

fn check_names_wc(
    ctl: &CtlClient,
    wc_commit: &jj_lib::commit::Commit,
    mounted: &str,
    raw: Option<Vec<u8>>,
) -> Result<(), CommandError> {
    let wc_id = wc_commit.id();
    let oid = gix::ObjectId::from_hex(mounted.as_bytes()).map_err(cmd_err)?;
    let raw = match raw {
        Some(raw) => raw,
        None => ctl.get(&oid).map_err(cmd_err)?.1,
    };
    let names_wc = mounted == wc_id.hex()
        || (!wc_commit.tree().tree_ids().is_resolved()
            && raw.ends_with(format!("materialized working copy {}\n", wc_id.hex()).as_bytes()));
    if !names_wc {
        return Err(cmd_err(format!(
            "the mount serves commit {mounted}, which no flush named for the working-copy commit {}",
            wc_id.hex()
        )));
    }
    check_mount_tree(ctl, &raw, mounted)
}

/// Removes the staged links that a crashed `link_jj` left in the mount: the entries named
/// `.jj.link-*` that point at the `.jj` of `jj_root`.
fn scrub_staged_links(mount: &Path, jj_root: &Path) {
    let Ok(entries) = std::fs::read_dir(mount) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let ours = entry.file_name().to_string_lossy().starts_with(".jj.link-")
            && std::fs::read_link(&path).is_ok_and(|t| t == jj_root.join(".jj"));
        if ours {
            let _ = std::fs::remove_file(path);
        }
    }
}

/// The commits that have a parent the store lacks, in the history of `heads`. A head that only a
/// command advanced, with no publish after it, has no record of them.
fn boundary_of(
    ctl: &CtlClient,
    root: &CommitId,
    heads: &HashSet<CommitId>,
) -> Result<Vec<CommitId>, CommandError> {
    let mut roots = HashSet::new();
    for id in heads.iter().filter(|id| *id != root) {
        let oid = gix::ObjectId::from_bytes_or_panic(id.as_bytes());
        roots.extend(shallow_boundary(ctl, oid, WALK_LIMIT)?);
    }
    Ok(roots.into_iter().collect())
}

/// The operation to rebuild at: `op`, else the single remote op head. `None` means to start
/// fresh: the store has no head. More than one head, or a head whose operation the store lacks,
/// is an error.
fn pick_head(ctl: &CtlClient, op: Option<&str>) -> Result<Option<OperationId>, CommandError> {
    let (_, heads) = ctl.opheads(None).map_err(cmd_err)?;
    let named = match (op, heads.as_slice()) {
        (Some(op), _) => op,
        (None, []) => return Ok(None),
        (None, [head]) => head,
        (None, many) => {
            return Err(cmd_err(format!(
                "the store has {} op heads ({}); `jj motte restore` one of them",
                many.len(),
                many.join(", ")
            )));
        }
    };
    let head = OperationId::try_from_hex(named).ok_or_else(|| cmd_err("bad operation id"))?;
    match ctl.getop("operations", named) {
        Ok(_) => Ok(Some(head)),
        Err(e) if e.is(&Code::NotFound) => Err(cmd_err(format!(
            "the store lacks operation {named}; pass --op with another operation"
        ))),
        Err(e) => Err(cmd_err(e)),
    }
}

async fn start_fresh(
    ui: &mut Ui,
    helper: &CommandHelper,
    ctl: &CtlClient,
    mount: &Path,
    jj_root: &Path,
    sock: &Path,
) -> Result<(), CommandError> {
    let base = ctl.dirty(&[], None).map_err(cmd_err)?.base_tree;
    let body = format!(
        "tree {base}\nauthor motte <motte@invalid> 0 +0000\ncommitter motte <motte@invalid> 0 +0000\n\nrecovered mount\n"
    );
    let commit = ctl
        .put(gix::objs::Kind::Commit, body.as_bytes())
        .map_err(cmd_err)?;
    init_on(
        ui,
        helper,
        mount,
        jj_root,
        sock,
        &commit.to_string(),
        false,
        None,
    )
    .await
}
