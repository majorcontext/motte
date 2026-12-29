//! Op log stores: jj's simple file-based op store and op-heads store registered under motte names.
//! The remote op heads are the truth and the local ones are a cache: an update stores the new
//! operations, swaps the remote heads by compare and swap, and only then writes the local head.

use std::collections::HashSet;
use std::os::unix::ffi::OsStringExt as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use async_trait::async_trait;
use jj_lib::backend::{BackendInitError, BackendLoadError, CommitId};
use jj_lib::object_id::HexPrefix;
use jj_lib::object_id::ObjectId as _;
use jj_lib::object_id::PrefixResolution;
use jj_lib::op_heads_store::{OpHeadsStore, OpHeadsStoreError, OpHeadsStoreLock};
use jj_lib::op_store::{
    OpStore, OpStoreError, OpStoreResult, Operation, OperationId, RootOperationData, View, ViewId,
};
use jj_lib::repo::StoreFactories;
use jj_lib::simple_op_heads_store::SimpleOpHeadsStore;
use jj_lib::simple_op_store::SimpleOpStore;

use crate::backend::{BACKEND_NAME, NativeBackend};
use crate::context::CommandContext;
use crate::ctl::{Code, CtlClient, ObjectStore, StoreError, socket_path};

pub const OP_STORE_NAME: &str = "motte-op-store";

/// The operations that the op log of `head` reaches and the flushed file does not list, each with
/// its view, read from the op store files in the repo directory. A head that a command names
/// without writing it, such as `op integrate` of an operation that an earlier command wrote,
/// still has its whole unstored ancestry uploaded. An operation that the repo directory lacks came
/// from the store, as the ancestry of a head-only restore does, and stops the walk.
fn unstored_closure(
    ctx: &CommandContext,
    repo: &Path,
    head: &OperationId,
) -> Result<Vec<(String, String)>, StoreError> {
    let store = SimpleOpStore::load(
        &repo.join("op_store"),
        RootOperationData {
            root_commit_id: CommitId::from_bytes(&[0; 20]),
        },
    );
    let root = store.root_operation_id().clone();
    let (mut seen, mut out, mut todo) = (HashSet::new(), Vec::new(), vec![head.clone()]);
    while let Some(id) = todo.pop() {
        let hex = id.hex();
        if id == root || is_flushed(ctx, repo, &hex) || !seen.insert(hex.clone()) {
            continue;
        }
        let op = match pollster::block_on(store.read_operation(&id)) {
            Ok(op) => op,
            Err(OpStoreError::ObjectNotFound { .. }) => continue,
            Err(e) => {
                return Err(StoreError::Local(format!(
                    "cannot read operation {hex}: {e}"
                )));
            }
        };
        out.push((hex, op.view_id.hex()));
        todo.extend(op.parents);
    }
    Ok(out)
}

/// The id that the simple op store gives an operation. A test holds it equal to the id of a write,
/// so that a change of the rule in a new jj-lib fails there.
fn operation_id(operation: &Operation) -> OperationId {
    OperationId::new(jj_lib::content_hash::blake2b_hash(operation).to_vec())
}

fn view_has_id(view: &View, id: &ViewId) -> bool {
    jj_lib::content_hash::blake2b_hash(view).as_slice() == id.as_bytes()
}

/// A view file from before the migration of Git-tracking tags reads as a migrated view, so its ID
/// is not the hash of what a read returns and no check can tell it from a damaged file.
fn view_is_stored_as(view: &View, id: &ViewId, file: &[u8]) -> bool {
    use prost::Message as _;
    view_has_id(view, id)
        || (!file.is_empty()
            && jj_lib::protos::simple_op_store::View::decode(file)
                .is_ok_and(|p| !p.has_git_refs_migrated_to_remote_tags))
}

/// An operation of a repo that predates the root operation has no parent on disk, and reads with
/// the root as its parent: its ID is the hash of the operation without that parent.
fn operation_has_id(op: &Operation, id: &OperationId, root: &OperationId) -> bool {
    let hash = |op: &Operation| jj_lib::content_hash::blake2b_hash(op);
    if hash(op).as_slice() == id.as_bytes() {
        return true;
    }
    if op.parents.as_slice() != std::slice::from_ref(root) {
        return false;
    }
    let mut bare = op.clone();
    bare.parents.clear();
    hash(&bare).as_slice() == id.as_bytes()
}

/// Logs once per command that the op heads stay local because the daemon channel has no remote
/// op log. A production workspace never takes this path: its daemon serves op heads.
fn warn_local_only(ctx: &CommandContext, why: &str) {
    if !ctx
        .warned_local_only
        .swap(true, std::sync::atomic::Ordering::SeqCst)
    {
        eprintln!("warning: the op heads stay local: {why}");
    }
}

/// While it lives, the op store sends no deferred objects and the op heads store mirrors no
/// update: the stores of the command stay local. A restore holds it while it creates the repo,
/// whose first operation and working-copy commit it replaces at once with the op log of the store;
/// sending them would cost a pack write and a swap of the remote op heads at every wake. Dropping
/// it discards the objects that the backend deferred meanwhile.
pub struct LocalOnly(Arc<CommandContext>);

impl LocalOnly {
    pub fn enter() -> Self {
        let ctx = crate::context::current();
        ctx.local_only
            .store(true, std::sync::atomic::Ordering::SeqCst);
        Self(ctx)
    }
}

impl Drop for LocalOnly {
    fn drop(&mut self) {
        crate::ctl::discard_deferred(&self.0);
        self.0
            .local_only
            .store(false, std::sync::atomic::Ordering::SeqCst);
    }
}

fn local_only(ctx: &CommandContext) -> bool {
    ctx.local_only.load(std::sync::atomic::Ordering::SeqCst)
}
pub const OP_HEADS_NAME: &str = "motte-op-heads";

/// An op log object that the daemon sent, in a scratch op store of its own until it is checked:
/// bytes that fail the checks of the op store never reach it.
struct Scratch {
    store: SimpleOpStore,
    file: PathBuf,
    target: PathBuf,
    _dir: tempfile::TempDir,
}

impl Scratch {
    fn view_is_stored(&self, view: &View, id: &ViewId) -> bool {
        std::fs::read(&self.file).is_ok_and(|file| view_is_stored_as(view, id, &file))
    }

    /// Moves the file into the op store when `valid`, the result of the checks of the object decoded from it.
    fn publish(&self, valid: bool) -> OpStoreResult<()> {
        if !valid {
            return Err(OpStoreError::Other(
                format!(
                    "the daemon sent bytes that are not {}",
                    self.target.display()
                )
                .into(),
            ));
        }
        std::fs::rename(&self.file, &self.target).map_err(|e| OpStoreError::Other(e.into()))
    }
}

#[derive(Debug)]
pub struct MotteOpStore(
    SimpleOpStore,
    PathBuf,
    RootOperationData,
    std::sync::atomic::AtomicBool,
    Arc<CommandContext>,
);

/// The memory of the prefetch of the op log behind a restore of the head, and the most rounds it
/// makes: a round reads the restore lists at the boundary of the local op log, so a list written
/// before its flush took the lists of the restores behind it covers one wake.
const PREFETCH_BYTES: usize = 64 << 20;
const PREFETCH_ROUNDS: usize = 16;

/// The daemon connections that a restore and the prefetch of the op log read on at once: the
/// environment variable `MOTTE_RESTORE_PREFETCH`, else 64. A variable that is no number counts as
/// unset, and 0 counts as 1. The caller lowers it without a release when many workspaces wake at
/// once and the store needs the load spread out.
pub fn prefetch_width() -> usize {
    std::env::var("MOTTE_RESTORE_PREFETCH")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(64usize)
        .max(1)
}

/// How long the speculative reads of the op log may take in all, and each read of an answer.
pub const SPECULATIVE: Duration = Duration::from_secs(5);

impl MotteOpStore {
    pub fn init(path: &Path, root: RootOperationData) -> Result<Self, BackendInitError> {
        let ctx = crate::context::require().map_err(|e| BackendInitError(e.into()))?;
        Ok(Self(
            SimpleOpStore::init(path, root.clone())?,
            path.to_owned(),
            root,
            Default::default(),
            ctx,
        ))
    }
    pub fn load(path: &Path, root: RootOperationData) -> Self {
        Self::load_in(path, root, crate::context::current())
    }
    pub fn load_in(path: &Path, root: RootOperationData, ctx: Arc<CommandContext>) -> Self {
        Self(
            SimpleOpStore::load(path, root.clone()),
            path.to_owned(),
            root,
            Default::default(),
            ctx,
        )
    }

    fn ctl(&self) -> Option<CtlClient> {
        let repo = self.1.parent()?;
        Some(CtlClient::new_in(
            self.4.clone(),
            socket_path(&self.4, &repo.join("store")).ok()?,
        ))
    }

    /// At the first object that the store lacks, reads the op log behind each restore of the head
    /// into the store at once: the walk would read it one object after another, because each
    /// operation names the next. The restore lists of the boundary of the local op log name those
    /// objects. An object that fails to read or to check is left to the read of one object.
    async fn prefetch(&self) {
        if self.3.swap(true, std::sync::atomic::Ordering::SeqCst) || local_only(&self.4) {
            return;
        }
        let Some(sock) = self.ctl().map(|c| c.path().to_owned()) else {
            return;
        };
        let ctl = CtlClient::speculative_in(self.4.clone(), sock, SPECULATIVE);
        let deadline = Instant::now() + SPECULATIVE;
        let heads = self.1.parent().map(|r| r.join("op_heads").join("heads"));
        let mut todo: Vec<OperationId> = std::fs::read_dir(heads.unwrap_or_default())
            .into_iter()
            .flatten()
            .filter_map(|e| OperationId::try_from_hex(e.ok()?.file_name().to_str()?))
            .collect();
        let mut seen = std::collections::HashSet::new();
        for _ in 0..PREFETCH_ROUNDS {
            if Instant::now() > deadline {
                return;
            }
            let mut edge = std::collections::BTreeSet::new();
            let mut missing = Vec::new();
            while let Some(id) = todo.pop() {
                if id == *self.root_operation_id() || !seen.insert(id.clone()) {
                    continue;
                }
                let Ok(op) = self.0.read_operation(&id).await else {
                    continue;
                };
                for parent in op.parents {
                    if self.has("operations", &parent.hex()) || parent == *self.root_operation_id()
                    {
                        todo.push(parent);
                    } else {
                        edge.insert(id.hex());
                        missing.push(parent);
                    }
                }
            }
            let ops: Vec<(String, String)> = edge
                .iter()
                .take_while(|_| Instant::now() < deadline)
                .filter_map(|head| get_restore_list(&ctl, head).ok().flatten())
                .flat_map(|list| list.ops)
                .filter(|(op, _)| !self.has("operations", op))
                .collect();
            if ops.is_empty() {
                return;
            }
            self.publish_all(prefetch_ops(
                &ctl,
                &ops,
                prefetch_width(),
                PREFETCH_BYTES,
                Some(deadline),
            ))
            .await;
            todo = missing;
        }
    }

    fn has(&self, kind: &str, hex: &str) -> bool {
        self.1.join(kind).join(hex).exists()
    }

    /// Moves each object of `got` that passes the checks of the op store into it.
    async fn publish_all(&self, got: std::collections::HashMap<(&'static str, String), Vec<u8>>) {
        let Ok(dir) = tempfile::Builder::new()
            .prefix(".motte-fetch")
            .tempdir_in(&self.1)
        else {
            return;
        };
        let scratch = SimpleOpStore::load(dir.path(), self.2.clone());
        let mut checked = Vec::new();
        for ((kind, hex), data) in got {
            let file = dir.path().join(kind).join(&hex);
            let written = std::fs::create_dir_all(dir.path().join(kind))
                .and_then(|()| std::fs::write(&file, data));
            let (Ok(()), Ok(bytes)) = (written, hex::decode(&hex)) else {
                continue;
            };
            let valid = match kind {
                "operations" => {
                    let id = OperationId::new(bytes);
                    scratch
                        .read_operation(&id)
                        .await
                        .is_ok_and(|o| operation_has_id(&o, &id, scratch.root_operation_id()))
                }
                _ => {
                    let id = ViewId::new(bytes);
                    let view = scratch.read_view(&id).await;
                    view.is_ok_and(|v| {
                        std::fs::read(&file).is_ok_and(|f| view_is_stored_as(&v, &id, &f))
                    })
                }
            };
            if valid {
                checked.push((kind, hex, file));
            }
        }
        let ops = checked.iter().filter(|(kind, ..)| *kind == "operations");
        if self
            .list_stored(ops.map(|(_, hex, _)| hex.as_str()))
            .is_err()
        {
            checked.retain(|(kind, ..)| *kind != "operations");
        }
        for (kind, hex, file) in checked {
            let _ = std::fs::rename(&file, self.1.join(kind).join(&hex));
        }
    }

    fn list_stored<'a>(&self, ops: impl IntoIterator<Item = &'a str>) -> OpStoreResult<()> {
        let Some(repo) = self.1.parent() else {
            return Ok(());
        };
        record_flushed(&self.4, repo, ops).map_err(|e| OpStoreError::Other(e.to_string().into()))
    }

    fn publish_operation(
        &self,
        scratch: &Scratch,
        id: &OperationId,
        op: &Operation,
    ) -> OpStoreResult<()> {
        let valid = operation_has_id(op, id, scratch.store.root_operation_id());
        if valid {
            self.list_stored([id.hex().as_str()])?;
        }
        scratch.publish(valid)
    }

    /// Reads an object of the op log that this repo lacks from the daemon into a scratch op store
    /// beside this one: a restore of the head only fetches the head, and a command that walks the op
    /// log, such as `jj op log`, reads the older operations and views here when it reaches them.
    /// `None` when there is no daemon or it lacks the object; the caller then reads the local store,
    /// which reports the absence.
    fn fetch(&self, kind: &'static str, hex: &str) -> OpStoreResult<Option<Scratch>> {
        let Some(sock) = self
            .1
            .parent()
            .and_then(|repo| socket_path(&self.4, &repo.join("store")).ok())
        else {
            return Ok(None);
        };
        let other = |e: String| OpStoreError::Other(e.into());
        let data = match CtlClient::new_in(self.4.clone(), sock).getop(kind, hex) {
            Ok(data) => data,
            Err(e) if e.is(&Code::NotFound) => return Ok(None),
            Err(e) => {
                return Err(other(format!(
                    "cannot read {kind}/{hex} from the daemon: {e}"
                )));
            }
        };
        let dir = tempfile::Builder::new()
            .prefix(".motte-fetch")
            .tempdir_in(&self.1)
            .map_err(|e| other(e.to_string()))?;
        for sub in ["operations", "views"] {
            std::fs::create_dir(dir.path().join(sub)).map_err(|e| other(e.to_string()))?;
        }
        let file = dir.path().join(kind).join(hex);
        std::fs::write(&file, data).map_err(|e| other(e.to_string()))?;
        Ok(Some(Scratch {
            store: SimpleOpStore::load(dir.path(), self.2.clone()),
            file,
            target: self.1.join(kind).join(hex),
            _dir: dir,
        }))
    }

    async fn view_is_valid(&self, view: &View, id: &ViewId) -> bool {
        if view_has_id(view, id) {
            return true;
        }
        let root = self.0.read_operation(self.0.root_operation_id()).await;
        if root.is_ok_and(|op| op.view_id == *id) {
            return true;
        }
        std::fs::read(self.1.join("views").join(id.hex()))
            .is_ok_and(|file| view_is_stored_as(view, id, &file))
    }

    /// The daemon's copy of a local file that fails the checks of the op store. The local
    /// file stays until `Scratch::publish` has checked the copy and renamed it over: it may be the
    /// only copy of an operation that was never sent.
    fn copy_of_damaged(&self, kind: &'static str, hex: &str) -> OpStoreResult<Scratch> {
        let damaged = |why: &str| {
            OpStoreError::Other(
                format!(
                    "{} is damaged and {why}",
                    self.1.join(kind).join(hex).display()
                )
                .into(),
            )
        };
        self.fetch(kind, hex)?
            .ok_or_else(|| damaged("the daemon has no copy"))
    }

    /// Records on disk, before the operation file exists, that the operation is written and its
    /// objects may not be stored. The id is the hash of the operation, as the simple op store
    /// takes it, so that the marker is there at every moment that the operation file is.
    async fn mark_pending(&self, contents: &Operation) -> OpStoreResult<()> {
        let other = |e: String| OpStoreError::Other(e.into());
        let id = operation_id(contents).hex();
        let Some(repo) = self.1.parent() else {
            return Ok(());
        };
        let (marker, held) = write_pending(repo, &id).map_err(|e| other(e.to_string()))?;
        note_written(&self.4, repo, &id);
        self.4
            .unswapped
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(Pending {
                op: self.1.join("operations").join(id),
                marker,
                _held: held,
            });
        Ok(())
    }

    /// Starts to send the objects that the backend deferred. It runs before a view or an operation
    /// is written, and the update of the op heads waits for it before the swap, because the daemon
    /// must hold every object that a remote op head names.
    fn flush_objects(&self) -> OpStoreResult<bool> {
        let lost = |e: crate::ctl::StoreError| OpStoreError::Other(e.into());
        self.4.uploads.settle().map_err(lost)?;
        if local_only(&self.4) {
            return Ok(false);
        }
        let Some(repo) = self.1.parent() else {
            return Ok(false);
        };
        let Ok(sock) = socket_path(&self.4, &repo.join("store")) else {
            return Ok(false);
        };
        if !small_commit_on(&self.4) {
            crate::ctl::flush_in_background(&self.4, sock);
        }
        Ok(true)
    }
}

#[async_trait]
impl OpStore for MotteOpStore {
    fn name(&self) -> &str {
        OP_STORE_NAME
    }
    fn root_operation_id(&self) -> &OperationId {
        self.0.root_operation_id()
    }
    async fn read_view(&self, id: &ViewId) -> OpStoreResult<View> {
        let view = async {
            let mut local = self.0.read_view(id).await;
            if matches!(local, Err(OpStoreError::ObjectNotFound { .. })) {
                self.prefetch().await;
                local = self.0.read_view(id).await;
            }
            match local {
                Ok(view) if self.view_is_valid(&view, id).await => Ok(view),
                Err(OpStoreError::ObjectNotFound { .. }) => {
                    let Some(scratch) = self.fetch("views", &id.hex())? else {
                        return self.0.read_view(id).await;
                    };
                    let view = scratch.store.read_view(id).await?;
                    scratch.publish(scratch.view_is_stored(&view, id))?;
                    Ok(view)
                }
                Ok(_) | Err(OpStoreError::ReadObject { .. }) => {
                    let scratch = self.copy_of_damaged("views", &id.hex())?;
                    let view = scratch.store.read_view(id).await?;
                    scratch.publish(scratch.view_is_stored(&view, id))?;
                    Ok(view)
                }
                Err(e) => Err(e),
            }
        }
        .await?;
        self.4.note_view(
            view.local_bookmarks.len() as u64,
            view.remote_views
                .values()
                .map(|r| r.bookmarks.len() as u64)
                .sum(),
        );
        Ok(view)
    }
    async fn write_view(&self, contents: &View) -> OpStoreResult<ViewId> {
        self.flush_objects()?;
        self.0.write_view(contents).await
    }
    async fn read_operation(&self, id: &OperationId) -> OpStoreResult<Operation> {
        let mut local = self.0.read_operation(id).await;
        if matches!(local, Err(OpStoreError::ObjectNotFound { .. })) {
            self.prefetch().await;
            local = self.0.read_operation(id).await;
        }
        match local {
            Ok(op)
                if id == self.root_operation_id()
                    || operation_has_id(&op, id, self.root_operation_id()) =>
            {
                Ok(op)
            }
            Err(OpStoreError::ObjectNotFound { .. }) => {
                let Some(scratch) = self.fetch("operations", &id.hex())? else {
                    return self.0.read_operation(id).await;
                };
                let op = scratch.store.read_operation(id).await?;
                self.publish_operation(&scratch, id, &op)?;
                Ok(op)
            }
            Ok(_) | Err(OpStoreError::ReadObject { .. }) => {
                let scratch = self.copy_of_damaged("operations", &id.hex())?;
                let op = scratch.store.read_operation(id).await?;
                self.publish_operation(&scratch, id, &op)?;
                Ok(op)
            }
            Err(e) => Err(e),
        }
    }
    async fn write_operation(&self, contents: &Operation) -> OpStoreResult<OperationId> {
        if self.4.ended.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(OpStoreError::Other(
                "this op store belongs to a command that has ended".into(),
            ));
        }
        if self.flush_objects()? {
            self.mark_pending(contents).await?;
        }
        self.0.write_operation(contents).await
    }
    async fn resolve_operation_id_prefix(
        &self,
        prefix: &HexPrefix,
    ) -> OpStoreResult<PrefixResolution<OperationId>> {
        self.0.resolve_operation_id_prefix(prefix).await
    }
    async fn gc(&self, head_ids: &[OperationId], keep_newer: SystemTime) -> OpStoreResult<()> {
        // The collector of the simple store walks the reachable operations with local reads
        // only, and a restore of the head alone left the older ones in the store.
        let root = self.root_operation_id().clone();
        let mut seen = std::collections::HashSet::new();
        let mut todo = head_ids.to_vec();
        while let Some(id) = todo.pop() {
            if id == root || !seen.insert(id.clone()) {
                continue;
            }
            let op = self.read_operation(&id).await?;
            self.read_view(&op.view_id).await?;
            todo.extend(op.parents);
        }
        self.0.gc(head_ids, keep_newer).await
    }
}

#[derive(Debug)]
pub struct MotteOpHeadsStore {
    local: SimpleOpHeadsStore,
    dir: PathBuf,
    ctx: Arc<CommandContext>,
}

impl MotteOpHeadsStore {
    pub fn init(dir: &Path, root_op_id: &OperationId) -> Result<Self, BackendInitError> {
        let ctx = crate::context::require().map_err(|e| BackendInitError(e.into()))?;
        Ok(Self {
            local: SimpleOpHeadsStore::init(dir, root_op_id)?,
            dir: dir.to_owned(),
            ctx,
        })
    }
    pub fn load(dir: &Path) -> Self {
        Self::load_in(dir, crate::context::current())
    }
    pub fn load_in(dir: &Path, ctx: Arc<CommandContext>) -> Self {
        Self {
            local: SimpleOpHeadsStore::load(dir),
            dir: dir.to_owned(),
            ctx,
        }
    }

    /// The daemon socket. Without one the update goes on with the local heads only and marks
    /// nothing as unsynced.
    fn ctl(&self) -> Option<CtlClient> {
        if local_only(&self.ctx) {
            return None;
        }
        match socket_path(&self.ctx, &self.dir.parent()?.join("store")) {
            Ok(sock) => Some(CtlClient::new_in(self.ctx.clone(), sock)),
            Err(e) => {
                warn_local_only(
                    &self.ctx,
                    &format!("no daemon socket for the remote op heads: {e}"),
                );
                None
            }
        }
    }

    async fn merged_op_heads(&self) -> Result<Vec<OperationId>, OpHeadsStoreError> {
        let local = self.local.get_op_heads().await?;
        let Some(ctl) = self.ctl() else {
            return Ok(local);
        };
        if let Some(repo) = self.repo_dir()
            && let Err(e) = drain_legacy_within(&self.ctx, repo, Instant::now() + MIRROR_BUDGET)
        {
            eprintln!(
                "warning: cannot carry the legacy unsynced operations to the remote op heads: {e}"
            );
        }
        let Ok(read) = ctl.opheads_cached() else {
            return Ok(local);
        };
        let remote = read.1.clone();
        if let Some(repo) = self.repo_dir() {
            self.finish_intents(repo, &remote).await?;
        }
        let local = self.local.get_op_heads().await?;
        self.ctx
            .loaded
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(self.dir.clone(), read);
        let mut heads = local;
        for id in remote.iter().filter_map(OperationId::try_from_hex) {
            if !heads.contains(&id) {
                self.local.update_op_heads(&[], &id).await?;
                heads.push(id);
            }
        }
        Ok(heads)
    }
    fn repo_dir(&self) -> Option<&Path> {
        self.dir.parent()
    }
}

#[derive(Clone, PartialEq, prost::Message)]
struct SegmentControl {
    #[prost(bytes = "vec", tag = "1")]
    commit_segment_id: Vec<u8>,
    #[prost(uint32, optional, tag = "2")]
    changed_path_start_commit_pos: Option<u32>,
    #[prost(bytes = "vec", repeated, tag = "3")]
    changed_path_segment_ids: Vec<Vec<u8>>,
}

fn index_link_is_usable(link: &Path) -> bool {
    use prost::Message as _;
    std::fs::read(link).is_ok_and(|data| {
        SegmentControl::decode(&*data).is_ok_and(|c| !c.commit_segment_id.is_empty())
    })
}

/// Removes the links from operations to their index that are empty or do not decode. An empty
/// link decodes and then fails every load of the repo; with no link, jj builds the index again
/// from the op log. A head whose link is usable loads at once. Otherwise jj builds from the links
/// of its ancestors, so then every link is checked. Only a file named by an operation ID is a
/// link: another command writes its link to a temporary file in the same directory first, and
/// removing that file would fail the command.
fn drop_unusable_index_links(repo: &Path, heads: &[OperationId]) {
    let dir = repo.join("index").join("op_links");
    let all_usable = heads
        .iter()
        .all(|head| index_link_is_usable(&dir.join(head.hex())));
    if all_usable {
        return;
    }
    let Ok(entries) = std::fs::read_dir(&dir) else {
        return;
    };
    for link in entries
        .flatten()
        .filter(|e| {
            e.file_name().to_str().is_some_and(|name| {
                name.len() == 128 && name.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
            })
        })
        .map(|e| e.path())
    {
        if !index_link_is_usable(&link) {
            let _ = std::fs::remove_file(&link);
        }
    }
}

/// The marker files that v0.40.0 shims wrote in the mount root. They are reserved names that the
/// daemon scan, the snapshot, the verify walk and a checkout skip, and they are read only to carry
/// the heads that they list into the remote op heads once.
pub const LEGACY_MARKER: &str = ".jj-unsynced";
const LEGACY_MARKER_TMP: &str = ".jj-unsynced.new";
const LEGACY_PLAIN: &str = "motte_unsynced";
const LEGACY_FORMAT: &str = "v1";

pub fn is_reserved_root(name: &str) -> bool {
    [".jj", ".git", LEGACY_MARKER, LEGACY_MARKER_TMP].contains(&name)
}

fn bad(what: String) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, what)
}

fn legacy_mount(repo: &Path) -> std::io::Result<Option<PathBuf>> {
    match std::fs::read(repo.join("store").join("mount")) {
        Ok(bytes) => {
            let mount = PathBuf::from(std::ffi::OsString::from_vec(bytes));
            if mount.is_absolute() {
                Ok(Some(mount))
            } else {
                Err(bad("the mount pointer of the repo is not a path".into()))
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

fn op_ids(path: &Path, text: &str, skip: usize) -> std::io::Result<Vec<String>> {
    text.lines()
        .skip(skip)
        .filter(|h| !h.is_empty())
        .map(|h| {
            if h.bytes().all(|b| b.is_ascii_hexdigit()) {
                Ok(h.to_owned())
            } else {
                Err(bad(format!(
                    "{} lists {h:?}, not an operation",
                    path.display()
                )))
            }
        })
        .collect()
}

fn require_regular(path: &Path) -> std::io::Result<()> {
    match std::fs::symlink_metadata(path) {
        Ok(md) if !md.is_file() => Err(bad(format!("{} is not a regular file", path.display()))),
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

/// The heads that the legacy marker file of `mount` lists. A file that cannot be read, or does not
/// have the format, is an error and stays where it is, because dropping it would drop heads.
pub fn legacy_heads_in_mount(mount: &Path) -> std::io::Result<Vec<String>> {
    let path = mount.join(LEGACY_MARKER);
    require_regular(&path)?;
    match std::fs::read_to_string(&path) {
        Ok(text) if text.lines().next() == Some(LEGACY_FORMAT) => op_ids(&path, &text, 1),
        Ok(_) => Err(bad(format!("{} is not a legacy marker", path.display()))),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(e) => Err(e),
    }
}

/// The heads that the legacy markers of the repo dir and its mount list, without repeats.
pub fn legacy_heads(repo: &Path) -> std::io::Result<Vec<String>> {
    let mut heads = match legacy_mount(repo)? {
        Some(mount) => legacy_heads_in_mount(&mount)?,
        None => Vec::new(),
    };
    let plain = repo.join(LEGACY_PLAIN);
    require_regular(&plain)?;
    match std::fs::read_to_string(&plain) {
        Ok(text) => {
            for h in op_ids(&plain, &text, 0)? {
                if !heads.contains(&h) {
                    heads.push(h);
                }
            }
        }
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e),
        Err(_) => {}
    }
    Ok(heads)
}

/// Removes the legacy marker files of the repo dir and of its mount.
fn remove_legacy(repo: &Path) -> std::io::Result<()> {
    remove_files(&[repo.join(LEGACY_PLAIN)])?;
    match legacy_mount(repo)? {
        Some(mount) => remove_legacy_in_mount(&mount),
        None => Ok(()),
    }
}

pub fn remove_legacy_in_mount(mount: &Path) -> std::io::Result<()> {
    remove_files(&[mount.join(LEGACY_MARKER), mount.join(LEGACY_MARKER_TMP)])
}

fn remove_files(files: &[PathBuf]) -> std::io::Result<()> {
    for f in files {
        match std::fs::remove_file(f) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e),
            _ => {}
        }
    }
    Ok(())
}

/// Takes an exclusive lock for the whole drain, so that a drain that read a head cannot add it
/// back after another command replaced it.
fn legacy_lock(repo: &Path) -> std::io::Result<std::fs::File> {
    let file = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(repo.join("motte_legacy.lock"))?;
    let _step = crate::context::step("legacy_lock", repo.display().to_string());
    if unsafe { libc::flock(std::os::fd::AsRawFd::as_raw_fd(&file), libc::LOCK_EX) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(file)
}

/// Whether a legacy marker file exists at all, so that a repo without one takes no lock.
pub fn has_legacy_marker(repo: &Path) -> std::io::Result<bool> {
    let mut files = vec![repo.join(LEGACY_PLAIN)];
    if let Some(mount) = legacy_mount(repo)? {
        files.push(mount.join(LEGACY_MARKER));
        files.push(mount.join(LEGACY_MARKER_TMP));
    }
    for f in &files {
        match std::fs::symlink_metadata(f) {
            Ok(_) => return Ok(true),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
    }
    Ok(false)
}

/// Carries the heads of a legacy marker into the remote op heads: it stores the operations that
/// they reach, merges them into the remote heads and removes the marker. An empty marker is only
/// removed. It returns the last head that it moved, or `None` when there was none. A marker that
/// cannot be read, and a head that the repo dir and the flushed file both lack, fail and leave
/// the marker. The whole sequence runs under one lock and reads the marker after taking it.
pub fn drain_legacy(
    ctl: &CtlClient,
    repo: &Path,
    deadline: Instant,
) -> Result<Option<String>, StoreError> {
    let local = |e: std::io::Error| StoreError::Local(format!("legacy unsynced marker: {e}"));
    if !has_legacy_marker(repo).map_err(local)? {
        return Ok(None);
    }
    let _lock = legacy_lock(repo).map_err(local)?;
    let heads = legacy_heads(repo).map_err(local)?;
    if heads.is_empty() {
        remove_legacy(repo).map_err(local)?;
        return Ok(None);
    }
    for head in &heads {
        let held = repo.join("op_store").join("operations").join(head).exists();
        if !held && !is_flushed(ctl.context(), repo, head) {
            return Err(StoreError::Local(format!(
                "the legacy unsynced operation {head} is in no op store: pass --op with the operation of the workspace record to rebuild"
            )));
        }
    }
    for head in &heads {
        let id = OperationId::try_from_hex(head)
            .ok_or_else(|| StoreError::Local(format!("bad operation id {head}")))?;
        refuse_pending_ops(ctl.context(), repo, std::slice::from_ref(&id))?;
        put_ops(
            ctl,
            repo,
            &unstored_closure(ctl.context(), repo, &id)?,
            Some(deadline),
        )?;
    }
    in_budget(deadline)?;
    mirror(ctl, ctl.opheads(None)?, &[], &heads, deadline)?;
    remove_legacy(repo).map_err(local)?;
    Ok(heads.last().cloned())
}

const PENDING_DIR: &str = "motte_pending";

static STAGED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// An operation that this command wrote and no swap has stored yet. Its objects go up in the
/// background, so until they are stored a file in `motte_pending`, named after the operation and
/// held by this command, says that the operation must not be published. The kernel drops the
/// lock when the process dies, and a file that no process locks is a command that ended before its
/// objects were stored.
pub(crate) struct Pending {
    op: PathBuf,
    marker: PathBuf,
    _held: std::fs::File,
}

fn write_pending(repo: &Path, op: &str) -> std::io::Result<(PathBuf, std::fs::File)> {
    let dir = repo.join(PENDING_DIR);
    std::fs::create_dir_all(&dir)?;
    let staged = dir.join(format!(
        "{op}.{}.{}.tmp",
        std::process::id(),
        STAGED.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    std::fs::write(&staged, op)?;
    let held = std::fs::File::open(&staged)?;
    held.sync_all()?;
    flock(&held, libc::LOCK_EX)?;
    let marker = dir.join(op);
    std::fs::rename(&staged, &marker)?;
    std::fs::File::open(&dir)?.sync_all()?;
    Ok((marker, held))
}

/// Whether the command wrote an operation that no swap stored and whose marker still stands.
pub fn has_unswapped(ctx: &CommandContext) -> bool {
    let unswapped = ctx.unswapped.lock().unwrap_or_else(|e| e.into_inner());
    !unswapped.is_empty()
}

/// Ends the markers of the operations whose objects are stored. It runs before the swap, so a
/// process that dies after the swap leaves no marker that blocks history that the remote holds.
pub fn settle_unswapped(ctx: &CommandContext) {
    for pending in std::mem::take(&mut *ctx.unswapped.lock().unwrap_or_else(|e| e.into_inner())) {
        let _ = std::fs::remove_file(pending.marker);
    }
}

/// Removes the operation files that no swap stored, and their markers, because their objects may
/// be lost. A marker stays when its operation file cannot be removed.
pub fn discard_unswapped_ops(ctx: &CommandContext) {
    for pending in std::mem::take(&mut *ctx.unswapped.lock().unwrap_or_else(|e| e.into_inner())) {
        match std::fs::remove_file(&pending.op) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(_) => continue,
        }
        let _ = std::fs::remove_file(pending.marker);
    }
}

/// Fails when `heads` reach an operation that has a marker and that this command did not write:
/// its writer either ended before its objects were stored or still sends them, and this command
/// has no flush of those objects to wait for, so publishing it could name objects that the store
/// lacks. The operations of this command are safe because its swap waits for its own flush. A
/// marker that cannot be inspected fails the check. Every path that publishes a head runs it, also
/// for operations that the flushed file lists.
pub fn refuse_pending_ops(
    ctx: &CommandContext,
    repo: &Path,
    heads: &[OperationId],
) -> Result<(), StoreError> {
    let local = |e: std::io::Error| StoreError::Local(format!("cannot inspect {PENDING_DIR}: {e}"));
    let entries = match std::fs::read_dir(repo.join(PENDING_DIR)) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(local(e)),
    };
    let own: HashSet<std::ffi::OsString> = ctx
        .unswapped
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .iter()
        .filter_map(|p| p.marker.file_name().map(ToOwned::to_owned))
        .collect();
    let mut foreign: std::collections::HashMap<String, bool> = std::collections::HashMap::new();
    for entry in entries {
        let entry = entry.map_err(local)?;
        let name = entry.file_name();
        if name.to_string_lossy().ends_with(".tmp") || own.contains(&name) {
            continue;
        }
        let file = match std::fs::File::open(entry.path()) {
            Ok(file) => file,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(local(e)),
        };
        let ended = match flock(&file, libc::LOCK_EX | libc::LOCK_NB) {
            Ok(()) => true,
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => false,
            Err(e) => return Err(local(e)),
        };
        foreign.insert(name.to_string_lossy().into_owned(), ended);
    }
    if foreign.is_empty() {
        return Ok(());
    }
    let store = SimpleOpStore::load(
        &repo.join("op_store"),
        RootOperationData {
            root_commit_id: CommitId::from_bytes(&[0; 20]),
        },
    );
    let (mut seen, mut todo) = (HashSet::new(), heads.to_vec());
    while let Some(id) = todo.pop() {
        let hex = id.hex();
        if !seen.insert(hex.clone()) {
            continue;
        }
        if let Some(ended) = foreign.get(&hex) {
            let state = if *ended {
                "was written by a command that ended before its objects were stored"
            } else {
                "is written by a command that has not stored its objects yet"
            };
            return Err(StoreError::Local(format!(
                "the operation {hex} {state}, so it is not published; remove the file {PENDING_DIR}/{hex} in the repo directory only when the store holds its commits"
            )));
        }
        if let Ok(op) = pollster::block_on(store.read_operation(&id)) {
            todo.extend(op.parents);
        }
    }
    Ok(())
}

/// The time that an update of the op heads may spend on the remote: the upload of its operations,
/// the read of the remote heads and the swap. A command whose update spends it fails.
pub const MIRROR_BUDGET: Duration = Duration::from_secs(10);

const RETRY_BUDGET: Duration = Duration::from_secs(5);

/// Lets one op heads update of the command run once more after its budget ran out, with a shorter
/// one, while the permit lives. A push asks for it around the record of its bookmarks, which have
/// moved at the remote before the update starts.
pub fn allow_a_retry(ctx: &Arc<crate::context::CommandContext>) -> RetryPermit {
    ctx.retry_stalled_update.store(true, Ordering::SeqCst);
    RetryPermit(ctx.clone())
}

pub struct RetryPermit(Arc<crate::context::CommandContext>);

impl Drop for RetryPermit {
    fn drop(&mut self) {
        self.0.retry_stalled_update.store(false, Ordering::SeqCst);
    }
}

/// The budget of an update; `MOTTE_OPHEADS_BUDGET_MS` replaces both the first and the retry budget.
fn update_budget(retry: bool) -> Duration {
    std::env::var("MOTTE_OPHEADS_BUDGET_MS")
        .ok()
        .and_then(|v| v.parse().ok())
        .map(Duration::from_millis)
        .unwrap_or(if retry { RETRY_BUDGET } else { MIRROR_BUDGET })
}

/// The step of an update that is running and when it began, for the span of a stalled update.
#[derive(Default)]
struct Progress(Mutex<(&'static str, Option<Instant>)>);

impl Progress {
    fn step(&self, name: &'static str) {
        *self.0.lock().unwrap_or_else(|e| e.into_inner()) = (name, Some(Instant::now()));
    }

    fn running(&self) -> (&'static str, i64) {
        let (name, since) = *self.0.lock().unwrap_or_else(|e| e.into_inner());
        (name, since.map_or(0, |t| t.elapsed().as_millis() as i64))
    }
}

/// Each try keeps its own flag, because an abandoned worker can clear its flag when its late answer
/// refuses or conflicts, and that says nothing about the swap of the other try.
fn a_swap_may_have_taken_effect(first: &AtomicBool, retry: Option<&AtomicBool>) -> bool {
    first.load(Ordering::SeqCst) || retry.is_some_and(|r| r.load(Ordering::SeqCst))
}

fn budget_ran_out(e: &StoreError) -> bool {
    matches!(e, StoreError::Local(m) if m.contains("budget ran out") || m.contains("did not finish in time"))
}

/// Runs `call` on a thread and waits until `deadline`, because a daemon call has no timeout of
/// its own. A call that answers nothing in time fails, and the context records that a thread was
/// abandoned.
pub fn within<T: Send + 'static>(
    ctx: &Arc<CommandContext>,
    deadline: Instant,
    call: impl FnOnce() -> Result<T, StoreError> + Send + 'static,
) -> Result<T, StoreError> {
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(crate::context::bound_with(Some(ctx.clone()), move || {
        let _ = tx.send(call());
    }));
    rx.recv_timeout(deadline.saturating_duration_since(Instant::now()))
        .unwrap_or_else(|_| {
            ctx.abandoned
                .store(true, std::sync::atomic::Ordering::SeqCst);
            Err(StoreError::Local("the op heads budget ran out".into()))
        })
}

/// `drain_legacy` on a thread that the budget bounds, the lock wait and the daemon calls included.
/// An abandoned drain keeps its lock until the command ends, and the marker stays.
pub fn drain_legacy_within(
    ctx: &Arc<CommandContext>,
    repo: &Path,
    deadline: Instant,
) -> Result<Option<String>, StoreError> {
    let repo = repo.to_owned();
    let owner = ctx.clone();
    within(ctx, deadline, move || {
        let ctx = owner;
        let sock = socket_path(&ctx, &repo.join("store"))
            .map_err(|e| StoreError::Local(format!("no daemon socket: {e}")))?;
        drain_legacy(&CtlClient::new_in(ctx, sock), &repo, deadline)
    })
}

/// Fails once `deadline` has passed. A worker that `within` stopped waiting for calls it before
/// every daemon call.
fn in_budget(deadline: Instant) -> Result<(), StoreError> {
    if Instant::now() >= deadline {
        return Err(StoreError::Local("the op heads budget ran out".into()));
    }
    Ok(())
}

impl MotteOpHeadsStore {
    /// Stores the pending operations and views, then swaps the remote op heads by merge and retry,
    /// before the local head is written. The daemon is the truth: a failure here fails the update
    /// and leaves the local heads where they are.
    fn update_remote(
        &self,
        ctl: CtlClient,
        old_ids: &[OperationId],
        new_id: &OperationId,
        sent: Arc<AtomicBool>,
        progress: Arc<Progress>,
        budget: Duration,
    ) -> Result<(), StoreError> {
        let repo = self
            .repo_dir()
            .ok_or_else(|| StoreError::Local("the op heads have no repo dir".into()))?
            .to_owned();
        let new = new_id.hex();
        let new_id = new_id.clone();
        let old: Vec<String> = old_ids.iter().map(|id| id.hex()).collect();
        let deadline = Instant::now() + budget;
        let ctx = self.ctx.clone();
        let outer = ctx.clone();
        let loaded = ctx
            .loaded
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.dir);
        let dir = self.dir.clone();
        within(&outer, deadline, move || {
            progress.step("drain_legacy");
            drain_legacy(&ctl, &repo, deadline)?;
            refuse_pending_ops(&ctx, &repo, std::slice::from_ref(&new_id))?;
            if small_commit_on(&ctx) {
                progress.step("small_commit");
                let swapped = small_attempt(
                    &ctx,
                    &ctl,
                    &repo,
                    &new_id,
                    &old,
                    loaded.clone(),
                    deadline,
                    &sent,
                )?;
                if let Some(now) = swapped {
                    settle_unswapped(&ctx);
                    ctx.loaded
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .insert(dir, now);
                    return Ok(());
                }
                ctl.flush_deferred()?;
            } else {
                crate::trace::small_skipped(&ctx, off_reason());
            }
            progress.step("put_ops");
            let put = put_ops(
                &ctl,
                &repo,
                &unstored_closure(&ctx, &repo, &new_id)?,
                Some(deadline),
            );
            progress.step("join_background");
            if let Err(e) = crate::ctl::join_background(
                &ctx,
                deadline.saturating_duration_since(Instant::now()),
            ) {
                discard_unswapped_ops(&ctx);
                return Err(e);
            }
            settle_unswapped(&ctx);
            put?;
            progress.step("opheads_read");
            let remote = match loaded {
                Some(remote) => remote,
                None => ctl.opheads(None)?,
            };
            progress.step("swap");
            mirror_noting(&ctl, remote, &old, &[new], deadline, &sent)?;
            if let Some(now) = ctl.last_opheads() {
                ctx.loaded
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .insert(dir, now);
            }
            Ok(())
        })
    }
}

const INTENT_DIR: &str = "motte_intents";

/// Records, before the remote swap, the heads that the update replaces, in a file named after the
/// new head, and holds a lock on it. A crash after the swap and before the local write leaves it, and the next load
/// finishes the local write; without it the local head and the remote head would meet as two
/// unrelated heads and the replaced history would return. An update that cannot record it fails
/// before the swap.
fn write_intent(
    repo: &Path,
    old: &[OperationId],
    new: &OperationId,
) -> std::io::Result<Option<Intent>> {
    if old.is_empty() {
        return Ok(None);
    }
    let dir = repo.join(INTENT_DIR);
    let nanos = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let name = format!("{}.{}.{nanos}", new.hex(), std::process::id());
    let path = dir.join(&name);
    let text: String = old.iter().map(|id| format!("{}\n", id.hex())).collect();
    let staged = dir.join(format!("{name}.tmp"));
    std::fs::create_dir_all(&dir)?;
    std::fs::write(&staged, text)?;
    let held = std::fs::File::open(&staged)?;
    flock(&held, libc::LOCK_EX)?;
    std::fs::rename(&staged, &path)?;
    Ok(Some(Intent { path, _held: held }))
}

/// The record of a running update. The writer holds a flock on the file until it removes it, so a
/// load that cannot take the lock leaves the update to its writer, and the kernel drops the lock
/// when the writer dies.
struct Intent {
    path: PathBuf,
    _held: std::fs::File,
}

fn flock(file: &std::fs::File, op: i32) -> std::io::Result<()> {
    if unsafe { libc::flock(std::os::fd::AsRawFd::as_raw_fd(file), op) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

impl MotteOpHeadsStore {
    /// Finishes the local write of an update whose remote swap took effect and whose writer is gone,
    /// and drops its record. The record of a running update, and of one that the remote lacks,
    /// stays.
    async fn finish_intents(
        &self,
        repo: &Path,
        remote: &[String],
    ) -> Result<(), OpHeadsStoreError> {
        let entries = match std::fs::read_dir(repo.join(INTENT_DIR)) {
            Ok(entries) => entries,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) => {
                eprintln!("warning: cannot read the op heads updates that a crash cut: {e}");
                return Ok(());
            }
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let Some(new) = path
                .file_name()
                .and_then(|n| n.to_str())
                .and_then(|n| {
                    let mut parts = n.split('.');
                    let new = parts.next()?;
                    (parts.count() == 2).then_some(new)
                })
                .and_then(OperationId::try_from_hex)
            else {
                continue;
            };
            let file = match std::fs::File::open(&path) {
                Ok(file) => file,
                Err(e) => {
                    eprintln!("warning: cannot read {}: {e}", path.display());
                    continue;
                }
            };
            if flock(&file, libc::LOCK_EX | libc::LOCK_NB).is_err() {
                continue;
            }
            let text = match std::fs::read_to_string(&path) {
                Ok(text) => text,
                Err(e) => {
                    eprintln!("warning: cannot read {}: {e}", path.display());
                    continue;
                }
            };
            if remote.contains(&new.hex()) {
                let old: Vec<OperationId> =
                    text.lines().filter_map(OperationId::try_from_hex).collect();
                self.local.update_op_heads(&old, &new).await?;
                let _ = std::fs::remove_file(&path);
            }
        }
        Ok(())
    }
}

#[async_trait]
impl OpHeadsStore for MotteOpHeadsStore {
    fn name(&self) -> &str {
        OP_HEADS_NAME
    }
    async fn update_op_heads(
        &self,
        old_ids: &[OperationId],
        new_id: &OperationId,
    ) -> Result<(), OpHeadsStoreError> {
        let mut _op = crate::trace::span("jj.op_heads.update");
        let mut intent = None;
        if let Some(ctl) = self.ctl() {
            intent = match self
                .repo_dir()
                .map(|repo| write_intent(repo, old_ids, new_id))
            {
                Some(Err(e)) => {
                    return Err(OpHeadsStoreError::Write {
                        new_op_id: new_id.clone(),
                        source: Box::new(e),
                    });
                }
                Some(Ok(intent)) => intent,
                None => None,
            };
            let sent = Arc::new(AtomicBool::new(false));
            let progress = Arc::new(Progress::default());
            let mut retry_sent = None;
            let mut result = self.update_remote(
                CtlClient::new_in(self.ctx.clone(), ctl.path().to_owned()),
                old_ids,
                new_id,
                sent.clone(),
                progress.clone(),
                update_budget(false),
            );
            if let Err(e) = &result
                && budget_ran_out(e)
            {
                let (step, ms) = progress.running();
                _op.set_str("stalled_step", step);
                _op.set("stalled_ms", ms);
                _op.set("swap_sent", i64::from(sent.load(Ordering::SeqCst)));
                if matches!(step, "opheads_read" | "swap")
                    && self.ctx.retry_stalled_update.swap(false, Ordering::SeqCst)
                {
                    _op.set("retried", 1);
                    let again = Arc::new(AtomicBool::new(sent.load(Ordering::SeqCst)));
                    retry_sent = Some(again.clone());
                    result = self.update_remote(
                        self.ctl().unwrap_or(ctl),
                        old_ids,
                        new_id,
                        again,
                        Arc::new(Progress::default()),
                        update_budget(true),
                    );
                }
            }
            let swapped = a_swap_may_have_taken_effect(&sent, retry_sent.as_deref());
            if let (Err(_), Some(intent)) = (&result, &intent)
                && !swapped
            {
                let _ = std::fs::remove_file(&intent.path);
            }
            match result {
                Err(e) if e.is(&Code::UnknownOp) => {
                    warn_local_only(&self.ctx, "the daemon has no op heads");
                }
                other => other.map_err(|e| OpHeadsStoreError::Write {
                    new_op_id: new_id.clone(),
                    source: e.into(),
                })?,
            }
        }
        self.local.update_op_heads(old_ids, new_id).await?;
        if let Some(intent) = intent {
            let _ = std::fs::remove_file(&intent.path);
        }
        Ok(())
    }
    async fn get_op_heads(&self) -> Result<Vec<OperationId>, OpHeadsStoreError> {
        let heads = self.merged_op_heads().await?;
        if let Some(repo) = self.repo_dir() {
            drop_unusable_index_links(repo, &heads);
        }
        Ok(heads)
    }
    async fn lock(&self) -> Result<Box<dyn OpHeadsStoreLock + '_>, OpHeadsStoreError> {
        let _step = crate::context::step("op_heads_lock", self.dir.display().to_string());
        self.local.lock().await
    }
}

/// Applies the update to the remote op heads, starting from the read `remote`: it drops `old`,
/// which holds the replaced operations and the remote heads that this op log superseded, and adds
/// the heads `new`. A writer that loses the race reads the winner's heads and applies its update again.
/// Every daemon call checks the deadline first, and the swap checks it after the read: a worker
/// that `within` abandoned has not read the heads of a writer that took the lock after it, so it
/// never swaps the remote back. A call already sent can still finish.
pub fn mirror(
    ctl: &CtlClient,
    remote: (i64, Vec<String>),
    old: &[String],
    new: &[String],
    deadline: Instant,
) -> Result<(), StoreError> {
    mirror_noting(ctl, remote, old, new, deadline, &AtomicBool::new(false))
}

/// A failure of the store behind the daemon may come after a write, and an answer without a wire
/// code gives no proof either, whatever its text says, so neither is a refusal.
fn refused(e: &StoreError) -> bool {
    match e {
        StoreError::Daemon {
            code, coded: true, ..
        } => match code {
            Code::StoreUnavailable | Code::InternalError => false,
            Code::Other(wire) => !wire.is_empty(),
            _ => true,
        },
        _ => false,
    }
}

/// A swap is never pooled-resent, so a bare `Io` error comes from the connect, before any byte left
/// the client. A failure after the write is `AnswerLost`.
fn unsent(e: &StoreError) -> bool {
    matches!(e, StoreError::Io { .. })
}

/// `sent` is true from before a swap is attempted until the swap is known not to have taken effect.
/// A flag that is already true says that an earlier try may have swapped, and it stays true.
/// An abandoned worker checks the budget after it sets the flag and before it sends, so a caller
/// that reads it false after a failure knows that no swap took effect and none will.
pub fn mirror_noting(
    ctl: &CtlClient,
    mut remote: (i64, Vec<String>),
    old: &[String],
    new: &[String],
    deadline: Instant,
    sent: &AtomicBool,
) -> Result<(), StoreError> {
    let mut doubt = sent.load(Ordering::SeqCst);
    loop {
        let (generation, current) = remote;
        let heads = merged(current, old, new);
        sent.store(true, Ordering::SeqCst);
        if let Err(e) = in_budget(deadline) {
            sent.store(doubt, Ordering::SeqCst);
            return Err(e);
        }
        match ctl.opheads(Some((generation, &heads))) {
            Ok(_) => return Ok(()),
            Err(StoreError::Daemon {
                code: Code::GenerationConflict,
                coded: false,
                ..
            }) => doubt = true,
            Err(e) if e.is(&Code::GenerationConflict) => sent.store(doubt, Ordering::SeqCst),
            Err(e) => {
                if !doubt && (refused(&e) || unsent(&e)) {
                    sent.store(false, Ordering::SeqCst);
                }
                return Err(e);
            }
        }
        in_budget(deadline)?;
        remote = ctl.opheads(None)?;
    }
}

/// The remote heads without `old` and `new`, then `new`.
fn merged(current: Vec<String>, old: &[String], new: &[String]) -> Vec<String> {
    let mut heads: Vec<String> = current
        .into_iter()
        .filter(|h| !old.contains(h) && !new.contains(h))
        .collect();
    heads.extend_from_slice(new);
    heads
}

/// The local op heads of the repo dir, sorted, read as `get_op_heads` does.
pub fn read_heads(repo: &Path) -> Result<Vec<String>, StoreError> {
    let unreadable =
        |e: std::io::Error| StoreError::Local(format!("cannot read the local op heads: {e}"));
    let mut heads = Vec::new();
    for entry in std::fs::read_dir(repo.join("op_heads").join("heads")).map_err(unreadable)? {
        let name = entry.map_err(unreadable)?.file_name();
        if let Some(n) = name
            .to_str()
            .filter(|n| n.bytes().all(|b| b.is_ascii_hexdigit()))
        {
            heads.push(n.to_owned());
        }
    }
    if heads.is_empty() {
        return Err(StoreError::Local("the op log has no local head".into()));
    }
    heads.sort();
    Ok(heads)
}

/// The ops of this op log that an earlier flush uploaded, one ID per line under the repo dir.
pub const FLUSHED_FILE: &str = "motte_flushed";

/// The bytes of the flushed file that one read takes, from its end.
const FLUSHED_CHUNK: u64 = 64 * 1024;

/// The length of a line of the flushed file: an operation ID of 128 hexadecimal digits and a
/// newline.
const FLUSHED_LINE: u64 = 129;

fn with_flushed<T>(
    ctx: &CommandContext,
    repo_path: &Path,
    f: impl FnOnce(&mut crate::context::Flushed) -> T,
) -> T {
    let mut state = ctx.flushed.lock().unwrap_or_else(|e| e.into_inner());
    if state.repo.as_deref() != Some(repo_path) {
        let len = std::fs::metadata(repo_path.join(FLUSHED_FILE)).map_or(0, |m| m.len());
        ctx.note_flushed(len.div_ceil(FLUSHED_LINE));
        *state = crate::context::Flushed {
            repo: Some(repo_path.to_owned()),
            ..Default::default()
        };
    }
    f(&mut state)
}

/// Whether a line of the file is `id`, reading the file from its end in chunks. A chunk reaches
/// back over the length of a line, so that a line that crosses a chunk boundary is whole in one
/// of them. A line that the flush wrote last is the first found, and only an ID that the file does
/// not list reads all of it.
fn file_lists(path: &Path, id: &str) -> bool {
    use std::io::{Read, Seek, SeekFrom};
    let needle = format!("\n{id}\n");
    let Ok(mut file) = std::fs::File::open(path) else {
        return false;
    };
    let Ok(len) = file.metadata().map(|m| m.len()) else {
        return false;
    };
    let mut end = len;
    while end > 0 {
        let start = end.saturating_sub(FLUSHED_CHUNK);
        let from = start.saturating_sub(needle.len() as u64);
        let mut buf = vec![0; (end - from) as usize];
        if file.seek(SeekFrom::Start(from)).is_err() || file.read_exact(&mut buf).is_err() {
            return false;
        }
        let mut text = String::new();
        if from == 0 {
            text.push('\n');
        }
        text.push_str(&String::from_utf8_lossy(&buf));
        if text.contains(needle.as_str()) {
            return true;
        }
        end = start;
    }
    false
}

/// Whether the flushed file lists `id`, or this command appended it. An operation that this
/// command wrote is not listed, so the answer for it does not read the file.
pub fn is_flushed(ctx: &CommandContext, repo_path: &Path, id: &str) -> bool {
    let needle = format!("\n{id}\n");
    let written = with_flushed(ctx, repo_path, |state| {
        if state.appended.contains(&needle) {
            return Some(true);
        }
        state.written.contains(id).then_some(false)
    });
    written.unwrap_or_else(|| file_lists(&repo_path.join(FLUSHED_FILE), id))
}

/// Notes that this command wrote operation `id`, which no flushed file lists yet.
fn note_written(ctx: &CommandContext, repo_path: &Path, id: &str) {
    with_flushed(ctx, repo_path, |state| {
        state.written.insert(id.to_owned());
    });
}

const PUT_PARALLEL: usize = 8;

/// Uploads the operations and views of `pending`, at most `PUT_PARALLEL` at once, then lists the operations in the flushed file.
/// It reads the payloads of one round at a time, sends each view once, and makes no daemon call
/// after a `deadline`.
pub fn put_ops(
    ctl: &CtlClient,
    repo_path: &Path,
    pending: &[(String, String)],
    deadline: Option<Instant>,
) -> Result<(), StoreError> {
    let op_store = repo_path.join("op_store");
    let mut seen = HashSet::new();
    let mut jobs: Vec<(&'static str, &str)> = Vec::new();
    for (op, view) in pending {
        for (kind, obj) in [("views", view), ("operations", op)] {
            if seen.insert((kind, obj.as_str())) {
                jobs.push((kind, obj.as_str()));
            }
        }
    }
    for round in jobs.chunks(PUT_PARALLEL) {
        deadline.map_or(Ok(()), in_budget)?;
        let mut payloads = Vec::new();
        for (kind, obj) in round {
            let data = std::fs::read(op_store.join(kind).join(obj)).map_err(|e| {
                StoreError::Local(format!("cannot read {kind}/{obj} of the op log: {e}"))
            })?;
            payloads.push((*kind, *obj, data));
        }
        std::thread::scope(|scope| {
            let calls: Vec<_> = payloads
                .iter()
                .map(|(kind, obj, data)| {
                    scope.spawn(crate::context::bound_with(
                        Some(ctl.context().clone()),
                        move || {
                            deadline.map_or(Ok(()), in_budget)?;
                            ctl.putop(kind, obj, data)
                        },
                    ))
                })
                .collect();
            calls.into_iter().try_for_each(|c| {
                c.join()
                    .unwrap_or_else(|_| Err(StoreError::Local("an op upload panicked".into())))
            })
        })?;
    }
    record_flushed(
        ctl.context(),
        repo_path,
        pending.iter().map(|(op, _)| op.as_str()),
    )
}

fn record_flushed<'a>(
    ctx: &CommandContext,
    repo_path: &Path,
    ops: impl IntoIterator<Item = &'a str>,
) -> Result<(), StoreError> {
    let sent: String = ops.into_iter().map(|op| format!("{op}\n")).collect();
    std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(repo_path.join(FLUSHED_FILE))
        .and_then(|mut f| std::io::Write::write_all(&mut f, sent.as_bytes()))
        .map_err(|e| StoreError::Local(format!("cannot list the uploaded operations: {e}")))?;
    note_appended(ctx, repo_path, &sent);
    Ok(())
}

fn switch_on() -> bool {
    std::env::var("MOTTE_SMALL_COMMIT").is_ok_and(|v| v == "1")
}

pub fn small_commit_on(ctx: &CommandContext) -> bool {
    switch_on() && !ctx.small_refused.load(Ordering::SeqCst)
}

fn off_reason() -> &'static str {
    if switch_on() {
        "unknown_op"
    } else {
        "switch_off"
    }
}

type OpPayloads = Vec<(&'static str, String, Vec<u8>)>;

fn read_op_payloads(
    repo_path: &Path,
    pending: &[(String, String)],
) -> Result<OpPayloads, StoreError> {
    let op_store = repo_path.join("op_store");
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for (op, view) in pending {
        for (kind, obj) in [("views", view), ("operations", op)] {
            if seen.insert((kind, obj.as_str())) {
                let data = std::fs::read(op_store.join(kind).join(obj)).map_err(|e| {
                    StoreError::Local(format!("cannot read {kind}/{obj} of the op log: {e}"))
                })?;
                out.push((kind, obj.clone(), data));
            }
        }
    }
    Ok(out)
}

fn decided_earlier(e: &StoreError) -> bool {
    matches!(e, StoreError::Daemon { code: Code::Other(wire), .. }
        if wire == "vcs_small_refused" || wire == "vcs_small_expired")
}

fn wire_is(e: &StoreError, name: &str) -> bool {
    matches!(e, StoreError::Daemon { code: Code::Other(wire), .. } if wire == name)
}

fn skip_reason(e: &StoreError, in_doubt: bool, over_bounds: bool) -> &'static str {
    if e.is(&Code::UnknownOp) {
        "unknown_op"
    } else if over_bounds || e.is(&Code::ObjectTooLarge) {
        "bounds"
    } else if in_doubt {
        "doubt"
    } else if wire_is(e, "vcs_small_full") {
        "quota_full"
    } else if wire_is(e, "vcs_small_epoch") {
        "epoch_mismatch"
    } else if refused(e) || decided_earlier(e) {
        "rejected"
    } else {
        "other"
    }
}

/// A lost answer counts as a swap that may have taken effect, as in `mirror_noting`; so does a
/// refusal that names an earlier decision of the same request id.
#[allow(clippy::too_many_arguments)]
fn small_attempt(
    ctx: &Arc<CommandContext>,
    ctl: &CtlClient,
    repo: &Path,
    new_id: &OperationId,
    old: &[String],
    loaded: Option<(i64, Vec<String>)>,
    deadline: Instant,
    sent: &AtomicBool,
) -> Result<Option<(i64, Vec<String>)>, StoreError> {
    if let Err(e) =
        crate::ctl::join_background(ctx, deadline.saturating_duration_since(Instant::now()))
    {
        discard_unswapped_ops(ctx);
        return Err(e);
    }
    let pending = unstored_closure(ctx, repo, new_id)?;
    let Ok(ops) = read_op_payloads(repo, &pending) else {
        crate::trace::small_skipped(ctx, "other");
        return Ok(None);
    };
    let remote = match loaded {
        Some(remote) => remote,
        None => match ctl.opheads(None) {
            // The local head moves alone then, and the strict path stores its objects first.
            Err(e) if e.is(&Code::UnknownOp) => {
                crate::trace::small_skipped(ctx, "unknown_op");
                return Ok(None);
            }
            read => read?,
        },
    };
    let new = new_id.hex();
    let heads = merged(remote.1, old, std::slice::from_ref(&new));
    let doubt = sent.load(Ordering::SeqCst);
    sent.store(true, Ordering::SeqCst);
    if let Err(e) = in_budget(deadline) {
        sent.store(doubt, Ordering::SeqCst);
        return Err(e);
    }
    match ctl.commit_small(&new, remote.0, &heads, &ops) {
        Ok(now) => {
            let _ = record_flushed(ctx, repo, pending.iter().map(|(op, _)| op.as_str()));
            Ok(Some(now))
        }
        Err(e) => {
            if e.is(&Code::UnknownOp) {
                ctx.small_refused.store(true, Ordering::SeqCst);
            }
            if !doubt && !decided_earlier(&e) && (refused(&e) || unsent(&e)) {
                sent.store(false, Ordering::SeqCst);
            }
            let over = crate::ctl::small_over_bounds(&ops);
            crate::trace::small_skipped(ctx, skip_reason(&e, sent.load(Ordering::SeqCst), over));
            Ok(None)
        }
    }
}

/// Notes the lines that this command appended to the flushed file. A lookup tries them before the
/// operations that the command wrote, because an operation that it wrote and then uploaded is listed.
fn note_appended(ctx: &CommandContext, repo_path: &Path, lines: &str) {
    with_flushed(ctx, repo_path, |state| {
        state.appended.push('\n');
        state.appended.push_str(lines);
    });
}

/// Stores the shallow roots in use at op log head `head` as a "views" object named after the head
/// (a view is named by a hash of its content, so the two never meet). A restore of that head reads
/// them back verbatim. Each id ends in a newline, so the body of an empty set is one newline and
/// the object is never empty.
pub fn put_shallow(ctl: &CtlClient, head: &str, roots: &[CommitId]) -> Result<(), StoreError> {
    let mut hex: Vec<String> = roots.iter().map(|r| r.hex()).collect();
    hex.sort();
    let body: String = if hex.is_empty() {
        "\n".to_owned()
    } else {
        hex.iter().map(|h| format!("{h}\n")).collect()
    };
    ctl.putop("views", head, body.as_bytes())
}

/// The roots that `put_shallow` stored for `head`; `None` when the head was flushed without them.
pub fn get_shallow(ctl: &CtlClient, head: &str) -> Result<Option<Vec<CommitId>>, StoreError> {
    match ctl.getop("views", head) {
        Ok(data) => Ok(Some(
            String::from_utf8_lossy(&data)
                .lines()
                .filter_map(|l| CommitId::try_from_hex(l.trim()))
                .collect(),
        )),
        Err(e) if e.is(&Code::NotFound) => Ok(None),
        Err(e) => Err(e),
    }
}

/// Registers the motte store types so that `.jj/repo/*/type` files naming them can be loaded.
pub fn store_factories() -> StoreFactories {
    let mut f = StoreFactories::empty();
    f.add_backend(
        BACKEND_NAME,
        Box::new(|settings, store_path| Ok(Box::new(NativeBackend::load(settings, store_path)?))),
    );
    f.add_op_store(
        OP_STORE_NAME,
        Box::new(|_settings, store_path, root| {
            let ctx = crate::context::require().map_err(|e| BackendLoadError(e.into()))?;
            Ok(Box::new(MotteOpStore::load_in(store_path, root, ctx)))
        }),
    );
    f.add_op_heads_store(
        OP_HEADS_NAME,
        Box::new(|_settings, store_path| {
            let ctx = crate::context::require().map_err(|e| BackendLoadError(e.into()))?;
            Ok(Box::new(MotteOpHeadsStore::load_in(store_path, ctx)))
        }),
    );
    f
}

/// The most entries of each kind that a restore list carries.
pub const RESTORE_LIST_MAX: usize = 4096;

/// What a restore of an op log head reads before it walks the op log and builds the index: the
/// operations with their views, and the commits of the index. Each walk reads one object after
/// another, because an object names the next one; with the list a restore reads them all at once
/// first. An entry that the walk does not need costs one read and nothing else.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct RestoreList {
    /// Operation and view IDs, as hex.
    pub ops: Vec<(String, String)>,
    pub commits: Vec<CommitId>,
}

impl RestoreList {
    fn encode(&self) -> String {
        let mut body = String::new();
        for (op, view) in &self.ops {
            body.push_str(&format!("op {op} {view}\n"));
        }
        for c in &self.commits {
            body.push_str(&format!("commit {}\n", c.hex()));
        }
        body.push('\n');
        body
    }

    fn decode(data: &[u8]) -> Self {
        let mut list = Self::default();
        for line in String::from_utf8_lossy(data).lines() {
            let mut words = line.split(' ');
            match (words.next(), words.next(), words.next()) {
                (Some("op"), Some(op), Some(view)) if is_hex(op) && is_hex(view) => {
                    list.ops.push((op.to_owned(), view.to_owned()));
                }
                (Some("commit"), Some(id), None) => list.commits.extend(CommitId::try_from_hex(id)),
                _ => {}
            }
        }
        list
    }
}

fn is_hex(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|b| b.is_ascii_hexdigit())
}

/// The name of the restore list of `head`: a "views" object, like the shallow roots, under a hash
/// that no view and no head has.
pub fn restore_list_name(head: &str) -> String {
    jj_lib::content_hash::blake2b_hash(&format!("motte restore list {head}"))
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

pub fn put_restore_list(ctl: &CtlClient, head: &str, list: &RestoreList) -> Result<(), StoreError> {
    ctl.putop("views", &restore_list_name(head), list.encode().as_bytes())
}

/// The restore list of `head`; `None` when the head was flushed without one.
pub fn get_restore_list(ctl: &CtlClient, head: &str) -> Result<Option<RestoreList>, StoreError> {
    match ctl.getop("views", &restore_list_name(head)) {
        Ok(data) => Ok(Some(RestoreList::decode(&data))),
        Err(e) if e.is(&Code::NotFound) => Ok(None),
        Err(e) => Err(e),
    }
}

/// Reads the op log objects of `ops` on `workers` daemon connections at once, keyed by kind and
/// ID, and keeps at most `max_bytes` of them. An object that fails to read, or that would pass the
/// budget, is absent, and the walk reads it again.
pub fn prefetch_ops(
    ctl: &CtlClient,
    ops: &[(String, String)],
    workers: usize,
    max_bytes: usize,
    deadline: Option<Instant>,
) -> std::collections::HashMap<(&'static str, String), Vec<u8>> {
    let jobs: Vec<(&'static str, &str)> = ops
        .iter()
        .take(RESTORE_LIST_MAX)
        .flat_map(|(op, view)| [("operations", op.as_str()), ("views", view.as_str())])
        .collect();
    let next = std::sync::atomic::AtomicUsize::new(0);
    let got = std::sync::Mutex::new((std::collections::HashMap::new(), 0usize));
    std::thread::scope(|scope| {
        for _ in 0..workers.min(jobs.len()) {
            scope.spawn(crate::context::bound_with(
                Some(ctl.context().clone()),
                || {
                    // A worker takes no new read after the deadline; one read and its retry can run past it.
                    while let Some((kind, id)) = deadline
                        .is_none_or(|d| Instant::now() < d)
                        .then(|| jobs.get(next.fetch_add(1, std::sync::atomic::Ordering::Relaxed)))
                        .flatten()
                    {
                        if let Ok(data) = ctl.getop(kind, id) {
                            let (map, size) = &mut *got.lock().unwrap();
                            if *size + data.len() <= max_bytes {
                                *size += data.len();
                                map.insert((*kind, (*id).to_owned()), data);
                            }
                        }
                    }
                },
            ));
        }
    });
    got.into_inner().unwrap().0
}

#[cfg(test)]
mod restore_list_tests {
    use super::*;

    /// Catches a list that does not survive its own encoding, and an unknown line that breaks the
    /// read of a list from a newer writer.
    #[test]
    fn a_restore_list_reads_back_and_skips_unknown_lines() {
        let list = RestoreList {
            ops: vec![("ab".into(), "cd".into())],
            commits: vec![CommitId::from_hex(
                "0123456789abcdef0123456789abcdef01234567",
            )],
        };
        let mut body = list.encode();
        body.push_str("future 1 2\nop zz cd\n");
        assert_eq!(RestoreList::decode(body.as_bytes()), list);
    }

    #[test]
    fn a_line_of_the_flushed_file_is_found_across_chunks() {
        let (ctx, _guard) = crate::context::begin();
        let dir = tempfile::tempdir().unwrap();
        let id = |i: u64| format!("{i:0128x}");
        let text: String = (0..3000).map(|i| format!("{}\n", id(i))).collect();
        std::fs::write(dir.path().join(FLUSHED_FILE), &text).unwrap();
        assert!(text.len() as u64 > 4 * FLUSHED_CHUNK);
        for i in 0..3000 {
            assert!(is_flushed(&ctx, dir.path(), &id(i)), "{i}");
        }
        assert!(!is_flushed(&ctx, dir.path(), &id(3000)));
    }

    #[test]
    fn only_a_whole_line_that_ends_in_a_newline_matches() {
        let (ctx, _guard) = crate::context::begin();
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join(FLUSHED_FILE);
        std::fs::write(&file, "abc\nxyz\nlas").unwrap();
        assert!(is_flushed(&ctx, dir.path(), "abc") && is_flushed(&ctx, dir.path(), "xyz"));
        assert!(!is_flushed(&ctx, dir.path(), "ab") && !is_flushed(&ctx, dir.path(), "bc"));
        assert!(!is_flushed(&ctx, dir.path(), "las") && !is_flushed(&ctx, dir.path(), ""));
        std::fs::write(&file, "abc\nxyz\nlast\n").unwrap();
        assert!(is_flushed(&ctx, dir.path(), "last") && !is_flushed(&ctx, dir.path(), "las"));
    }

    #[test]
    fn the_flushed_count_is_the_length_over_a_line_duplicates_included() {
        let (ctx, _guard) = crate::context::begin();
        let dir = tempfile::tempdir().unwrap();
        let line = format!("{:0>128}\n", "a");
        std::fs::write(dir.path().join(FLUSHED_FILE), line.repeat(3)).unwrap();
        is_flushed(&ctx, dir.path(), "a");
        assert_eq!(ctx.flushed_lines(), Some(3));
    }

    #[test]
    fn an_operation_that_the_command_wrote_is_not_found_in_the_file() {
        let (ctx, _guard) = crate::context::begin();
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join(FLUSHED_FILE), "a\n").unwrap();
        note_written(&ctx, dir.path(), "a");
        assert!(!is_flushed(&ctx, dir.path(), "a"));
    }

    #[test]
    fn an_operation_that_the_command_wrote_and_then_uploaded_is_flushed() {
        let (ctx, _guard) = crate::context::begin();
        let dir = tempfile::tempdir().unwrap();
        note_written(&ctx, dir.path(), "a");
        assert!(!is_flushed(&ctx, dir.path(), "a"));
        note_appended(&ctx, dir.path(), "a\n");
        assert!(is_flushed(&ctx, dir.path(), "a"));
    }

    #[test]
    fn the_flushed_file_is_read_again_by_the_next_command() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join(FLUSHED_FILE);
        std::fs::write(&file, "a\n").unwrap();
        let (first, first_guard) = crate::context::begin();
        is_flushed(&first, dir.path(), "a");
        drop(first_guard);
        std::fs::write(&file, "b\n").unwrap();
        let (second, _guard) = crate::context::begin();
        assert!(is_flushed(&second, dir.path(), "b") && !is_flushed(&second, dir.path(), "a"));
    }
}

#[cfg(test)]
mod closure_tests {
    use super::*;

    #[test]
    fn the_closure_of_a_head_stops_at_an_operation_that_the_repo_lacks() {
        let (ctx, _guard) = crate::context::begin();
        let dir = tempfile::tempdir().unwrap();
        let root = RootOperationData {
            root_commit_id: CommitId::from_bytes(&[0; 20]),
        };
        let ops = dir.path().join("op_store");
        for sub in ["operations", "views"] {
            std::fs::create_dir_all(ops.join(sub)).unwrap();
        }
        let store = SimpleOpStore::load(&ops, root);
        let write = |parents: Vec<OperationId>, view: &View| {
            pollster::block_on(async {
                let view_id = store.write_view(view).await.unwrap();
                let mut op = Operation::make_root(view_id);
                op.parents = parents;
                store.write_operation(&op).await.unwrap()
            })
        };
        let view = View::make_root(CommitId::from_bytes(&[0; 20]));
        let a = write(vec![store.root_operation_id().clone()], &view);
        let b = write(vec![a.clone()], &view);
        std::fs::remove_file(ops.join("operations").join(a.hex())).unwrap();
        let found = unstored_closure(&ctx, dir.path(), &b).unwrap();
        assert_eq!(
            found.iter().map(|(op, _)| op.as_str()).collect::<Vec<_>>(),
            [b.hex()]
        );
    }

    #[test]
    fn an_operation_from_the_daemon_without_its_view_is_not_uploaded_again() {
        let (ctx, _guard) = crate::context::begin();
        let (dir, daemon) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (ops, root) = (
            dir.path().join("op_store"),
            RootOperationData {
                root_commit_id: CommitId::from_bytes(&[0; 20]),
            },
        );
        std::fs::create_dir_all(&ops).unwrap();
        let (local, remote) = (
            SimpleOpStore::init(&ops, root.clone()).unwrap(),
            SimpleOpStore::init(daemon.path(), root.clone()).unwrap(),
        );
        let write = |store: &SimpleOpStore, parents: Vec<OperationId>, seed: u8| {
            pollster::block_on(async {
                let mut op = Operation::make_root(
                    store
                        .write_view(&View::make_root(CommitId::from_bytes(&[seed; 20])))
                        .await
                        .unwrap(),
                );
                op.parents = parents
                    .into_iter()
                    .chain([store.root_operation_id().clone()])
                    .take(2)
                    .collect();
                store.write_operation(&op).await.unwrap()
            })
        };
        let (older, head) = (write(&remote, vec![], 1), write(&local, vec![], 2));
        std::fs::write(dir.path().join(FLUSHED_FILE), format!("{}\n", head.hex())).unwrap();
        let bytes = std::fs::read(daemon.path().join("operations").join(older.hex())).unwrap();
        pollster::block_on(
            MotteOpStore::load_in(&ops, root, ctx.clone())
                .publish_all([(("operations", older.hex()), bytes)].into()),
        );
        let pending =
            unstored_closure(&ctx, dir.path(), &write(&local, vec![head, older], 3)).unwrap();
        read_op_payloads(dir.path(), &pending).unwrap();
    }
}

#[cfg(test)]
mod ended_tests {
    use super::*;

    /// Catches a check that rejects an operation of a repo from before the root operation: its file
    /// has no parent, it reads with the root as parent, and its ID is the hash of the file's struct.
    #[test]
    fn an_operation_without_a_parent_on_disk_has_the_hash_of_that_struct() {
        let root = OperationId::new(vec![0; 64]);
        let bare = Operation::make_root(ViewId::new(vec![1; 64]));
        let id = OperationId::new(jj_lib::content_hash::blake2b_hash(&bare).to_vec());
        let mut read = bare.clone();
        read.parents.push(root.clone());
        assert!(operation_has_id(&read, &id, &root));
        assert!(!operation_has_id(
            &read,
            &OperationId::new(vec![2; 64]),
            &root
        ));
    }

    #[test]
    fn an_op_store_of_an_ended_command_writes_no_operation() {
        let (ctx, guard) = crate::context::begin();
        let dir = tempfile::tempdir().unwrap();
        let ops = dir.path().join("op_store");
        let root = RootOperationData {
            root_commit_id: CommitId::from_bytes(&[0; 20]),
        };
        std::fs::create_dir_all(&ops).unwrap();
        let store = MotteOpStore::init(&ops, root).unwrap();
        let view_id =
            pollster::block_on(store.write_view(&View::make_root(CommitId::from_bytes(&[0; 20]))))
                .unwrap();
        let op = Operation::make_root(view_id);
        ctx.finish().unwrap();
        drop(guard);
        assert!(pollster::block_on(store.write_operation(&op)).is_err());
        assert_eq!(
            std::fs::read_dir(ops.join("operations")).unwrap().count(),
            0
        );
    }

    #[test]
    fn the_computed_operation_id_is_the_id_of_the_write() {
        let (_ctx, _guard) = crate::context::begin();
        let dir = tempfile::tempdir().unwrap();
        let ops = dir.path().join("op_store");
        let root = RootOperationData {
            root_commit_id: CommitId::from_bytes(&[0; 20]),
        };
        std::fs::create_dir_all(&ops).unwrap();
        let store = MotteOpStore::init(&ops, root).unwrap();
        let view =
            pollster::block_on(store.write_view(&View::make_root(CommitId::from_bytes(&[0; 20]))))
                .unwrap();
        let mut op = Operation::make_root(view);
        op.parents = vec![store.root_operation_id().clone()];
        let written = pollster::block_on(store.write_operation(&op)).unwrap();
        assert_eq!(operation_id(&op), written);
    }

    /// Catches a check that fails a view file from before the migration of Git-tracking tags: it
    /// reads as a migrated view, so it does not hash to its ID, and with no daemon it has no copy.
    #[test]
    fn a_view_file_in_the_format_before_the_tag_migration_is_read_without_a_daemon() {
        use prost::Message as _;
        let (_ctx, _guard) = crate::context::begin();
        let dir = tempfile::tempdir().unwrap();
        let ops = dir.path().join("op_store");
        let root = RootOperationData {
            root_commit_id: CommitId::from_bytes(&[0; 20]),
        };
        std::fs::create_dir_all(&ops).unwrap();
        let store = MotteOpStore::init(&ops, root).unwrap();
        let mut proto = jj_lib::protos::simple_op_store::View::default();
        #[expect(deprecated)]
        proto
            .git_refs
            .push(jj_lib::protos::simple_op_store::GitRef {
                name: "refs/tags/v1".into(),
                commit_id: vec![1; 20],
                target: None,
            });
        let id = ViewId::new(vec![9; 64]);
        let file = ops.join("views").join(id.hex());
        std::fs::write(&file, proto.encode_to_vec()).unwrap();
        let view = pollster::block_on(store.read_view(&id)).unwrap();
        assert_eq!(view.remote_views.values().next().unwrap().tags.len(), 1);
        std::fs::write(&file, b"").unwrap();
        assert!(pollster::block_on(store.read_view(&id)).is_err());
    }

    #[test]
    fn reading_a_view_counts_its_bookmarks_for_the_command() {
        let (ctx, _guard) = crate::context::begin();
        let dir = tempfile::tempdir().unwrap();
        let ops = dir.path().join("op_store");
        let root = RootOperationData {
            root_commit_id: CommitId::from_bytes(&[0; 20]),
        };
        std::fs::create_dir_all(&ops).unwrap();
        let store = MotteOpStore::init(&ops, root).unwrap();
        let mut view = View::make_root(CommitId::from_bytes(&[0; 20]));
        view.local_bookmarks.insert(
            "main".into(),
            jj_lib::op_store::RefTarget::normal(CommitId::from_bytes(&[1; 20])),
        );
        let id = pollster::block_on(store.write_view(&view)).unwrap();
        pollster::block_on(store.read_view(&id)).unwrap();
        assert_eq!(ctx.store_counts().1, Some((1, 0)));
    }
}

#[cfg(test)]
mod intent_tests {
    use super::*;

    fn id(byte: u8) -> OperationId {
        OperationId::new(vec![byte; 64])
    }

    /// Catches a load that drops the record of a dead writer because the local heads hold its new head,
    /// when a reader only added that head and the replaced head is still there.
    #[test]
    fn a_load_finishes_the_update_of_a_dead_writer_whose_new_head_a_reader_added() {
        let (_ctx, _guard) = crate::context::begin();
        let repo = tempfile::tempdir().unwrap();
        let heads_dir = repo.path().join("op_heads");
        std::fs::create_dir(&heads_dir).unwrap();
        let store = MotteOpHeadsStore::init(&heads_dir, &id(0)).unwrap();
        pollster::block_on(store.local.update_op_heads(&[], &id(1))).unwrap();
        let intent = write_intent(repo.path(), &[id(0)], &id(1))
            .unwrap()
            .unwrap();
        let path = intent.path.clone();
        drop(intent);
        pollster::block_on(store.finish_intents(repo.path(), &[id(1).hex()])).unwrap();
        assert_eq!(
            pollster::block_on(store.local.get_op_heads()).unwrap(),
            [id(1)]
        );
        assert!(!path.exists());
    }

    /// Catches a load that finishes the update of a writer that is still running, which the writer
    /// then undoes with its own local write.
    #[test]
    fn a_load_leaves_the_intent_of_a_running_writer_and_finishes_that_of_a_dead_one() {
        let (_ctx, _guard) = crate::context::begin();
        let repo = tempfile::tempdir().unwrap();
        let heads_dir = repo.path().join("op_heads");
        std::fs::create_dir(&heads_dir).unwrap();
        let store = MotteOpHeadsStore::init(&heads_dir, &id(0)).unwrap();
        let (old, new) = (id(1), id(2));
        pollster::block_on(store.local.update_op_heads(&[id(0)], &old)).unwrap();
        let intent = write_intent(repo.path(), std::slice::from_ref(&old), &new)
            .unwrap()
            .unwrap();
        let twin = write_intent(repo.path(), std::slice::from_ref(&old), &new)
            .unwrap()
            .unwrap();
        assert_ne!(twin.path, intent.path);
        std::fs::remove_file(&twin.path).unwrap();
        let remote = [new.hex()];
        pollster::block_on(store.finish_intents(repo.path(), &remote)).unwrap();
        let heads = pollster::block_on(store.local.get_op_heads()).unwrap();
        assert_eq!(heads, std::slice::from_ref(&old));
        assert!(intent.path.exists());
        let path = intent.path.clone();
        drop(intent);
        pollster::block_on(store.finish_intents(repo.path(), &remote)).unwrap();
        let heads = pollster::block_on(store.local.get_op_heads()).unwrap();
        assert_eq!(heads, [new]);
        assert!(!path.exists());
    }
}

#[cfg(test)]
mod swap_flag_tests {
    use super::*;

    #[test]
    fn a_retry_permit_belongs_to_the_context_that_took_it() {
        let a = Arc::<crate::context::CommandContext>::default();
        let b = Arc::<crate::context::CommandContext>::default();
        let permit = allow_a_retry(&a);
        assert!(!b.retry_stalled_update.load(Ordering::SeqCst));
        let _other = allow_a_retry(&b);
        drop(permit);
        assert!(!a.retry_stalled_update.load(Ordering::SeqCst));
        assert!(b.retry_stalled_update.load(Ordering::SeqCst));
    }

    #[test]
    fn a_late_clear_of_the_first_flag_keeps_the_swap_of_the_retry_possible() {
        let first = AtomicBool::new(true);
        let retry = AtomicBool::new(true);
        first.store(false, Ordering::SeqCst);
        assert!(a_swap_may_have_taken_effect(&first, Some(&retry)));
        retry.store(false, Ordering::SeqCst);
        assert!(!a_swap_may_have_taken_effect(&first, Some(&retry)));
    }
}

#[cfg(test)]
mod skip_tests {
    use super::*;

    #[test]
    fn a_request_over_the_local_bounds_is_counted_as_bounds_and_not_as_doubt() {
        let local = StoreError::Local("an object passes the limit".into());
        assert_eq!(skip_reason(&local, true, true), "bounds");
        assert_eq!(skip_reason(&local, true, false), "doubt");
    }

    #[test]
    fn a_full_small_commit_quota_is_not_counted_as_a_rejection() {
        let full = StoreError::Daemon {
            code: Code::Other("vcs_small_full".into()),
            message: "the small commit quota is full".into(),
            coded: true,
        };
        assert_eq!(skip_reason(&full, false, false), "quota_full");
    }

    #[test]
    fn an_unknown_coded_refusal_stays_rejected() {
        let other = StoreError::Daemon {
            code: Code::Other("vcs_small_unheard".into()),
            message: "a code that this shim does not know".into(),
            coded: true,
        };
        assert_eq!(skip_reason(&other, false, false), "rejected");
    }

    #[test]
    fn an_epoch_of_another_grant_is_counted_as_its_own_reason() {
        let epoch = StoreError::Daemon {
            code: Code::Other("vcs_small_epoch".into()),
            message: "the epoch of the small commit is not the epoch of the grant".into(),
            coded: true,
        };
        assert_eq!(skip_reason(&epoch, false, false), "epoch_mismatch");
    }
}
