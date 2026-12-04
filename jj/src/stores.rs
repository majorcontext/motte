//! Op log stores: jj's simple file-based op store and op-heads store registered under motte names.
//! The local op heads are the truth of the writer; each update is mirrored to the remote op heads
//! through the daemon's compare-and-swap.

use std::collections::HashSet;
use std::os::unix::ffi::OsStringExt as _;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use async_trait::async_trait;
use jj_lib::backend::{BackendInitError, CommitId};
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
use crate::ctl::{Code, CtlClient, StoreError, socket_path};

pub const OP_STORE_NAME: &str = "motte-op-store";

static LOCAL_ONLY: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// While it lives, the op store sends no deferred objects and the op heads store mirrors no
/// update: the stores of the process stay local. A restore holds it while it creates the repo,
/// whose first operation and working-copy commit it replaces at once with the op log of the store;
/// sending them would cost a pack write and a swap of the remote op heads at every wake. Dropping
/// it discards the objects that the backend deferred meanwhile.
pub struct LocalOnly(());

impl LocalOnly {
    pub fn enter() -> Self {
        LOCAL_ONLY.store(true, std::sync::atomic::Ordering::SeqCst);
        Self(())
    }
}

impl Drop for LocalOnly {
    fn drop(&mut self) {
        crate::ctl::discard_deferred();
        LOCAL_ONLY.store(false, std::sync::atomic::Ordering::SeqCst);
    }
}

fn local_only() -> bool {
    LOCAL_ONLY.load(std::sync::atomic::Ordering::SeqCst)
}
pub const OP_HEADS_NAME: &str = "motte-op-heads";

/// An op log object that the daemon sent, in a scratch op store of its own until it is checked:
/// bytes that do not decode, or do not hash to their ID, never reach the op store.
struct Scratch {
    store: SimpleOpStore,
    file: PathBuf,
    target: PathBuf,
    _dir: tempfile::TempDir,
}

impl Scratch {
    /// Moves the file into the op store when `object`, decoded from it, hashes to `id`.
    fn publish<T: jj_lib::content_hash::ContentHash>(
        &self,
        object: &T,
        id: &[u8],
    ) -> OpStoreResult<()> {
        if jj_lib::content_hash::blake2b_hash(object).as_slice() != id {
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
        Ok(Self(
            SimpleOpStore::init(path, root.clone())?,
            path.to_owned(),
            root,
            Default::default(),
        ))
    }
    pub fn load(path: &Path, root: RootOperationData) -> Self {
        Self(
            SimpleOpStore::load(path, root.clone()),
            path.to_owned(),
            root,
            Default::default(),
        )
    }

    fn ctl(&self) -> Option<CtlClient> {
        let repo = self.1.parent()?;
        Some(CtlClient::new(socket_path(&repo.join("store")).ok()?))
    }

    /// At the first object that the store lacks, reads the op log behind each restore of the head
    /// into the store at once: the walk would read it one object after another, because each
    /// operation names the next. The restore lists of the boundary of the local op log name those
    /// objects. An object that fails to read or to check is left to the read of one object.
    async fn prefetch(&self) {
        if self.3.swap(true, std::sync::atomic::Ordering::SeqCst) || local_only() {
            return;
        }
        let Some(sock) = self.ctl().map(|c| c.path().to_owned()) else {
            return;
        };
        let ctl = CtlClient::speculative(sock, SPECULATIVE);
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

    /// Moves each object of `got` that decodes and hashes to its ID into the store.
    async fn publish_all(&self, got: std::collections::HashMap<(&'static str, String), Vec<u8>>) {
        let Ok(dir) = tempfile::Builder::new()
            .prefix(".motte-fetch")
            .tempdir_in(&self.1)
        else {
            return;
        };
        let scratch = SimpleOpStore::load(dir.path(), self.2.clone());
        for ((kind, hex), data) in got {
            let file = dir.path().join(kind).join(&hex);
            let written = std::fs::create_dir_all(dir.path().join(kind))
                .and_then(|()| std::fs::write(&file, data));
            let (Ok(()), Ok(bytes)) = (written, hex::decode(&hex)) else {
                continue;
            };
            let hash = match kind {
                "operations" => scratch
                    .read_operation(&OperationId::new(bytes.clone()))
                    .await
                    .map(|o| jj_lib::content_hash::blake2b_hash(&o)),
                _ => scratch
                    .read_view(&ViewId::new(bytes.clone()))
                    .await
                    .map(|v| jj_lib::content_hash::blake2b_hash(&v)),
            };
            if hash.is_ok_and(|h| h.as_slice() == bytes) {
                let _ = std::fs::rename(&file, self.1.join(kind).join(&hex));
            }
        }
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
            .and_then(|repo| socket_path(&repo.join("store")).ok())
        else {
            return Ok(None);
        };
        let other = |e: String| OpStoreError::Other(e.into());
        let data = match CtlClient::new(sock).getop(kind, hex) {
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

    /// Stores the operation and its view in the daemon before an op head can name it, so a remote
    /// head always names a stored operation. An operation whose parent is not stored waits for the
    /// next flush or drain, which sends the chain. A failure is left to the op-heads update, which
    /// then keeps the remote heads where they are.
    fn store_operation(&self, id: &OperationId, contents: &Operation) {
        if local_only() {
            return;
        }
        let Some(repo) = self.1.parent() else { return };
        let Ok(sock) = socket_path(&repo.join("store")) else {
            return;
        };
        let stored = flushed_set(repo);
        let root = self.root_operation_id();
        if !contents
            .parents
            .iter()
            .all(|p| p == root || stored.contains(&p.hex()))
        {
            return;
        }
        let pending = [(id.hex(), contents.view_id.hex())];
        let repo = repo.to_owned();
        let deadline = Instant::now() + MIRROR_BUDGET;
        let _ = within(deadline, move || {
            put_ops(&CtlClient::new(sock), &repo, &pending, Some(deadline))
        });
    }

    /// Sends the objects that the backend deferred. It runs before a view or an operation is
    /// written, because the daemon must hold every object that a local operation names.
    fn flush_objects(&self) -> OpStoreResult<()> {
        if local_only() {
            return Ok(());
        }
        let Some(repo) = self.1.parent() else {
            return Ok(());
        };
        let Ok(sock) = socket_path(&repo.join("store")) else {
            return Ok(());
        };
        crate::ctl::ObjectStore::flush_deferred(&CtlClient::new(sock)).map_err(|e| {
            OpStoreError::Other(format!("cannot store the objects of the operation: {e}").into())
        })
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
        match self.0.read_view(id).await {
            Err(OpStoreError::ObjectNotFound { .. }) => self.prefetch().await,
            other => return other,
        }
        match self.0.read_view(id).await {
            Err(OpStoreError::ObjectNotFound { .. }) => {}
            other => return other,
        }
        let Some(scratch) = self.fetch("views", &id.hex())? else {
            return self.0.read_view(id).await;
        };
        let view = scratch.store.read_view(id).await?;
        scratch.publish(&view, id.as_bytes())?;
        Ok(view)
    }
    async fn write_view(&self, contents: &View) -> OpStoreResult<ViewId> {
        self.flush_objects()?;
        self.0.write_view(contents).await
    }
    async fn read_operation(&self, id: &OperationId) -> OpStoreResult<Operation> {
        match self.0.read_operation(id).await {
            Err(OpStoreError::ObjectNotFound { .. }) => self.prefetch().await,
            other => return other,
        }
        match self.0.read_operation(id).await {
            Err(OpStoreError::ObjectNotFound { .. }) => {}
            other => return other,
        }
        let Some(scratch) = self.fetch("operations", &id.hex())? else {
            return self.0.read_operation(id).await;
        };
        let op = scratch.store.read_operation(id).await?;
        scratch.publish(&op, id.as_bytes())?;
        Ok(op)
    }
    async fn write_operation(&self, contents: &Operation) -> OpStoreResult<OperationId> {
        self.flush_objects()?;
        let id = self.0.write_operation(contents).await?;
        self.store_operation(&id, contents);
        Ok(id)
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
}

impl MotteOpHeadsStore {
    pub fn init(dir: &Path, root_op_id: &OperationId) -> Result<Self, BackendInitError> {
        Ok(Self {
            local: SimpleOpHeadsStore::init(dir, root_op_id)?,
            dir: dir.to_owned(),
        })
    }
    pub fn load(dir: &Path) -> Self {
        Self {
            local: SimpleOpHeadsStore::load(dir),
            dir: dir.to_owned(),
        }
    }

    /// The daemon socket. Without one the update goes on with the local heads only and marks
    /// nothing as unsynced.
    fn ctl(&self) -> Option<CtlClient> {
        if local_only() {
            return None;
        }
        match socket_path(&self.dir.parent()?.join("store")) {
            Ok(sock) => Some(CtlClient::new(sock)),
            Err(e) => {
                eprintln!("warning: no daemon socket for the remote op heads: {e}");
                None
            }
        }
    }

    fn repo_dir(&self) -> Option<&Path> {
        self.dir.parent()
    }
}

pub fn update_unsynced(repo: &Path, remove: &[String], add: Option<&str>) {
    let Some(_lock) = marker_lock(repo) else {
        return;
    };
    if let Err(e) = update_unsynced_locked(repo, remove, add) {
        eprintln!("warning: cannot write the unsynced mark: {e}");
    }
}

fn update_unsynced_locked(
    repo: &Path,
    remove: &[String],
    add: Option<&str>,
) -> std::io::Result<()> {
    let mut set = read_unsynced(repo)?;
    set.retain(|h| !remove.contains(h));
    if let Some(h) = add
        && !set.iter().any(|s| s == h)
    {
        set.push(h.to_owned());
    }
    write_marker_result(repo, &set)
}

/// The marker file of the mount: the mount lives in the upper directory of the volume, so the
/// marker outlives the repo dir and not the volume. The first line names the format, and a mount
/// without it, such as one that an older shim wrote to, reads as unknown. The daemon and the
/// snapshot skip the file like `.jj` and `.git`. A repo dir that does not know its mount keeps the
/// plain file `motte_unsynced` instead.
pub const MIRROR_FILE: &str = ".jj-unsynced";
const MIRROR_TMP: &str = ".jj-unsynced.new";
const MIRROR_FORMAT: &str = "v1";
const MOUNT_FILE: &str = "mount";

/// Whether `name` is a root entry of the mount that belongs to the shims, not to the repository.
pub fn is_reserved_root(name: &str) -> bool {
    [".jj", ".git", MIRROR_FILE, MIRROR_TMP].contains(&name)
}

fn mount_of(repo: &Path) -> std::io::Result<Option<PathBuf>> {
    match std::fs::read(repo.join("store").join(MOUNT_FILE)) {
        Ok(bytes) => {
            let mount = PathBuf::from(std::ffi::OsString::from_vec(bytes));
            Ok(mount.is_absolute().then_some(mount))
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

/// Records the mount of the repo dir and moves the heads of a plain marker into the marker file
/// of the mount. A failure is a warning, and the marker then stays where it is.
pub fn start_unsynced(repo: &Path, mount: &Path) {
    let Some(_lock) = marker_lock(repo) else {
        return;
    };
    let pointer = repo.join("store").join(MOUNT_FILE);
    let staged = repo.join("store").join("mount.new");
    if let Err(e) = std::fs::write(&staged, mount.as_os_str().as_encoded_bytes())
        .and_then(|()| std::fs::rename(&staged, &pointer))
    {
        eprintln!("warning: cannot record the mount of the repo: {e}");
        return;
    }
    if let Ok(set) = read_unsynced(repo) {
        write_marker(repo, &set);
    }
}

/// The unsynced heads of the repo dir.
pub fn read_unsynced(repo: &Path) -> std::io::Result<Vec<String>> {
    let lines = |path: PathBuf| -> std::io::Result<Vec<String>> {
        match std::fs::read_to_string(path) {
            Ok(text) => Ok(text.lines().map(str::to_owned).collect()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(vec![]),
            Err(e) => Err(e),
        }
    };
    let mut set = Vec::new();
    if let Some(mount) = mount_of(repo)? {
        let marked = lines(mount.join(MIRROR_FILE))?;
        if marked.first().map(String::as_str) == Some(MIRROR_FORMAT) {
            set.extend(marked.into_iter().skip(1).filter(|h| !h.is_empty()));
        }
    }
    for h in lines(repo.join(UNSYNCED_FILE))? {
        if !h.is_empty() && !set.contains(&h) {
            set.push(h);
        }
    }
    Ok(set)
}

/// The unsynced heads that the marker file of `mount` holds, or `None` when the mount has no
/// readable one of the current format.
pub fn read_mirror(mount: &Path) -> Option<Vec<String>> {
    let text = std::fs::read_to_string(mount.join(MIRROR_FILE)).ok()?;
    let mut lines = text.lines();
    (lines.next()? == MIRROR_FORMAT)
        .then(|| lines.filter(|h| !h.is_empty()).map(str::to_owned).collect())
}

/// Replaces the marker file of `mount` with `set` in one step.
fn write_marker_to(mount: &Path, set: &[String]) -> std::io::Result<()> {
    let tmp = mount.join(MIRROR_TMP);
    std::fs::write(&tmp, format!("{MIRROR_FORMAT}\n{}", set.join("\n")))
        .and_then(|()| std::fs::rename(&tmp, mount.join(MIRROR_FILE)))
}

/// Replaces the marker with `set` in one step. The caller holds the marker lock.
fn write_marker_result(repo: &Path, set: &[String]) -> std::io::Result<()> {
    match mount_of(repo)? {
        Some(mount) => write_marker_to(&mount, set).map(|()| {
            let _ = std::fs::remove_file(repo.join(UNSYNCED_FILE));
        }),
        None if set.is_empty() => match std::fs::remove_file(repo.join(UNSYNCED_FILE)) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e),
            _ => Ok(()),
        },
        None => std::fs::write(repo.join(UNSYNCED_FILE), set.join("\n") + "\n"),
    }
}

/// Replaces the marker with `set`. A failure is a warning: the marker then keeps a head that it
/// should have lost, which a rebuild reports and never hides.
fn write_marker(repo: &Path, set: &[String]) {
    if let Err(e) = write_marker_result(repo, set) {
        eprintln!("warning: cannot write the unsynced mark: {e}");
    }
}

/// Drops from the unsynced heads the ones that a drain swapped in and the ones that are not
/// local heads, and keeps the rest. It reads the local heads and the marks under one hold of the
/// marker lock: a writer creates its head before it marks it under that lock, so every mark it
/// reads names a head that existed before the read of the local heads.
pub fn clear_drained(repo: &Path, swapped: &[String]) {
    let Some(_lock) = marker_lock(repo) else {
        return;
    };
    let Ok(local) = read_heads(repo) else { return };
    let Ok(mut set) = read_unsynced(repo) else {
        return;
    };
    set.retain(|h| !(swapped.iter().any(|s| s == h) || !local.iter().any(|l| l == h)));
    write_marker(repo, &set);
}

/// Takes the advisory lock that serializes every edit of the marker. It comes after the op-heads
/// lock, and the lock file stays.
fn lock_marker(repo: &Path) -> std::io::Result<std::fs::File> {
    let file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(repo.join(MARKER_LOCK_FILE))?;
    file.lock()?;
    Ok(file)
}

/// The lock of the marker for an edit that only removes heads or moves the marker: without the
/// lock the edit is skipped with a warning, because an unlocked edit could drop a head that is in
/// flight, and a marker that keeps a head over-reports.
fn marker_lock(repo: &Path) -> Option<std::fs::File> {
    lock_marker(repo)
        .map_err(|e| eprintln!("warning: cannot lock the unsynced mark: {e}"))
        .ok()
}

impl MotteOpHeadsStore {
    /// Records `new_id` in the unsynced marker and returns the lock of the marker, which the caller
    /// holds until the local op head exists. A marker that cannot be written fails the update, so
    /// no head joins the local op log without a mark.
    fn write_ahead(
        &self,
        new_id: &OperationId,
    ) -> Result<Option<std::fs::File>, OpHeadsStoreError> {
        let Some(repo) = self.repo_dir() else {
            return Ok(None);
        };
        let refuse = |e: std::io::Error| OpHeadsStoreError::Write {
            new_op_id: new_id.clone(),
            source: format!("cannot record the head in the unsynced mark: {e}").into(),
        };
        let lock = lock_marker(repo).map_err(refuse)?;
        update_unsynced_locked(repo, &[], Some(&new_id.hex())).map_err(refuse)?;
        Ok(Some(lock))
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
        let _op = crate::trace::span("jj.op_heads.update");
        let write_err = |e: StoreError| OpHeadsStoreError::Write {
            new_op_id: new_id.clone(),
            source: e.into(),
        };
        let deadline = Instant::now() + MIRROR_BUDGET;
        let ctl = self.ctl().map(Arc::new);
        let mut behind = false;
        let remote = match &ctl {
            Some(c) => {
                let c = c.clone();
                match within(deadline, move || {
                    c.take_prefetched_opheads()
                        .map_or_else(|| c.opheads(None), Ok)
                })
                .map_err(write_err)?
                {
                    Mirrored::Done(r) => Some(r),
                    Mirrored::Behind => {
                        behind = true;
                        None
                    }
                    Mirrored::Unsupported => None,
                }
            }
            None => None,
        };
        let in_flight = self.write_ahead(new_id)?;
        let local_write = self.local.update_op_heads(old_ids, new_id).await;
        drop(in_flight);
        local_write?;
        let new = new_id.hex();
        let mut superseded: Vec<String> = old_ids.iter().map(|id| id.hex()).collect();
        let stored = self
            .repo_dir()
            .is_some_and(|repo| flushed_set(repo).contains(&new));
        behind |= remote.is_some() && !stored;
        if let (Some(ctl), Some(remote)) = (ctl, remote)
            && stored
        {
            let local: Vec<String> = self
                .get_op_heads()
                .await?
                .iter()
                .map(|id| id.hex())
                .collect();
            let ops = self
                .repo_dir()
                .map(|p| p.join("op_store").join("operations"));
            let mut stale = superseded.clone();
            stale.extend(stale_heads(&remote.1, &local, ops.as_deref()));
            superseded.clone_from(&stale);
            let heads = [new.clone()];
            let mirrored = within(deadline, move || {
                mirror(&ctl, remote, &stale, &heads, deadline)
            })
            .map_err(write_err)?;
            if matches!(mirrored, Mirrored::Behind) {
                behind = true;
            }
        }
        if let Some(repo) = self.repo_dir() {
            if behind {
                update_unsynced(repo, &superseded, Some(&new));
            } else {
                superseded.push(new);
                update_unsynced(repo, &superseded, None);
            }
        }
        Ok(())
    }
    async fn get_op_heads(&self) -> Result<Vec<OperationId>, OpHeadsStoreError> {
        self.local.get_op_heads().await
    }
    async fn lock(&self) -> Result<Box<dyn OpHeadsStoreLock + '_>, OpHeadsStoreError> {
        self.local.lock().await
    }
}

/// The local heads that the remote op heads may lack, one hex ID per line, in the repo dir beside
/// `op_store`. A failed update adds its head, a completed one removes the heads it superseded, and
/// a flush or a drain deletes the file.
pub const UNSYNCED_FILE: &str = "motte_unsynced";

const MARKER_LOCK_FILE: &str = "motte_unsynced.lock";

/// The time an update may spend on the remote op heads; past it the remote stays behind.
pub const MIRROR_BUDGET: Duration = Duration::from_secs(2);

pub enum Mirrored<T> {
    Done(T),
    /// The call failed or ran out of time, so the remote op heads may lag.
    Behind,
    /// The daemon answers `unknown_op`, so it has no op heads to drain.
    Unsupported,
}

/// Runs `call` on a thread and waits until `deadline`, because a daemon call has no timeout of
/// its own. A call that answers nothing in time, or fails other than with a lost claim, is
/// `Behind`; the abandoned thread ends with the command.
pub fn within<T: Send + 'static>(
    deadline: Instant,
    call: impl FnOnce() -> Result<T, StoreError> + Send + 'static,
) -> Result<Mirrored<T>, StoreError> {
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let _ = tx.send(call());
    });
    match rx.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
        Ok(r) => settle(r),
        Err(_) => unsynced(StoreError::Local("the op heads budget ran out".into())),
    }
}

/// Fails once `deadline` has passed. A worker that `within` stopped waiting for calls it before
/// every daemon call.
fn in_budget(deadline: Instant) -> Result<(), StoreError> {
    if Instant::now() >= deadline {
        return Err(StoreError::Local("the op heads budget ran out".into()));
    }
    Ok(())
}

/// Applies the update to the remote op heads, starting from the read `remote`: it drops `old`,
/// which holds the replaced operations and the remote heads that this op log superseded, and adds
/// the heads `new`. A writer that loses the race reads the winner's heads and applies its update again.
/// Every daemon call checks the deadline first, and the swap checks it after the read: a worker
/// that `within` abandoned has not read the heads of a writer that took the lock after it, so it
/// never swaps the remote back. A call already sent can still finish.
pub fn mirror(
    ctl: &CtlClient,
    mut remote: (i64, Vec<String>),
    old: &[String],
    new: &[String],
    deadline: Instant,
) -> Result<(), StoreError> {
    loop {
        let (generation, current) = remote;
        let heads = merged(current, old, new);
        in_budget(deadline)?;
        match ctl.opheads(Some((generation, &heads))) {
            Ok(_) => return Ok(()),
            Err(e) if e.is(&Code::GenerationConflict) => {}
            Err(e) => return Err(e),
        }
        in_budget(deadline)?;
        remote = ctl.opheads(None)?;
    }
}

/// The remote heads that this op log superseded: operations that its store holds and that are not
/// local heads. Every other remote head, such as another op log's, stays.
fn stale_heads(remote: &[String], local: &[String], ops: Option<&Path>) -> Vec<String> {
    remote
        .iter()
        .filter(|h| !local.contains(h) && ops.is_some_and(|d| d.join(h.as_str()).exists()))
        .cloned()
        .collect()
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

/// Makes the remote op heads show every local head, by the rule of an update, and keeps the remote
/// heads of other op logs, and returns the local heads that it swapped in. `local` lists the local
/// heads. It is read again after the remote read and after a lost swap, because a writer that
/// skips the op-heads lock can move the local heads meanwhile: a swap then only follows a remote
/// read that a final local list matched. A local update after that read changes the generation
/// before its mirror, so it either fails this swap or runs after it, and neither loses a head.
/// `upload` stores the operations of each list before the loop reads the remote for it, so the
/// list of a swap is always uploaded.
pub fn merge_remote(
    ctl: &CtlClient,
    repo: &Path,
    mut local: impl FnMut() -> Result<Vec<String>, StoreError>,
    mut upload: impl FnMut(&[String]) -> Result<(), StoreError>,
    deadline: Instant,
) -> Result<Vec<String>, StoreError> {
    let ops = repo.join("op_store").join("operations");
    let mut heads = local()?;
    loop {
        in_budget(deadline)?;
        upload(&heads)?;
        in_budget(deadline)?;
        let (generation, current) = ctl.opheads(None)?;
        let fresh = local()?;
        if fresh != heads {
            heads = fresh;
            continue;
        }
        let stale = stale_heads(&current, &heads, Some(&ops));
        let target = merged(current, &stale, &heads);
        in_budget(deadline)?;
        match ctl.opheads(Some((generation, &target))) {
            Ok(_) => return Ok(heads),
            Err(e) if e.is(&Code::GenerationConflict) => heads = local()?,
            Err(e) => return Err(e),
        }
    }
}

/// The ops of this op log that an earlier flush uploaded, one ID per line under the repo dir.
pub const FLUSHED_FILE: &str = "motte_flushed";

static FLUSHED: Mutex<Option<(PathBuf, HashSet<String>)>> = Mutex::new(None);

fn with_flushed<T>(repo_path: &Path, f: impl FnOnce(&mut HashSet<String>) -> T) -> T {
    let mut cache = FLUSHED.lock().unwrap_or_else(|e| e.into_inner());
    if cache.as_ref().is_none_or(|(path, _)| path != repo_path) {
        let set = std::fs::read_to_string(repo_path.join(FLUSHED_FILE))
            .unwrap_or_default()
            .lines()
            .map(str::to_owned)
            .collect();
        *cache = Some((repo_path.to_owned(), set));
    }
    f(&mut cache.as_mut().expect("loaded above").1)
}

pub fn flushed_set(repo_path: &Path) -> HashSet<String> {
    with_flushed(repo_path, |set| set.clone())
}

const PUT_PARALLEL: usize = 8;

/// Uploads the operations and views of `pending`, at most `PUT_PARALLEL` at once, then lists the operations in the flushed file.
/// With a `deadline`, it makes no daemon call after it.
pub fn put_ops(
    ctl: &CtlClient,
    repo_path: &Path,
    pending: &[(String, String)],
    deadline: Option<Instant>,
) -> Result<(), StoreError> {
    let op_store = repo_path.join("op_store");
    let mut sent = String::new();
    let mut jobs = Vec::new();
    for (op, view) in pending {
        for (kind, obj) in [("views", view), ("operations", op)] {
            let data = std::fs::read(op_store.join(kind).join(obj)).map_err(|e| {
                StoreError::Local(format!("cannot read {kind}/{obj} of the op log: {e}"))
            })?;
            jobs.push((kind, obj.as_str(), data));
        }
        sent.push_str(op);
        sent.push('\n');
    }
    for round in jobs.chunks(PUT_PARALLEL) {
        std::thread::scope(|scope| {
            let calls: Vec<_> = round
                .iter()
                .map(|(kind, obj, data)| {
                    scope.spawn(move || {
                        deadline.map_or(Ok(()), in_budget)?;
                        ctl.putop(kind, obj, data)
                    })
                })
                .collect();
            calls.into_iter().try_for_each(|c| {
                c.join()
                    .unwrap_or_else(|_| Err(StoreError::Local("an op upload panicked".into())))
            })
        })?;
    }
    std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(repo_path.join(FLUSHED_FILE))
        .and_then(|mut f| std::io::Write::write_all(&mut f, sent.as_bytes()))
        .map_err(|e| StoreError::Local(format!("cannot list the uploaded operations: {e}")))?;
    with_flushed(repo_path, |set| {
        set.extend(pending.iter().map(|(op, _)| op.clone()));
    });
    Ok(())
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

/// Sorts the outcome of a daemon call by `within`'s rule.
pub fn settle<T>(r: Result<T, StoreError>) -> Result<Mirrored<T>, StoreError> {
    match r {
        Ok(v) => Ok(Mirrored::Done(v)),
        Err(e) => unsynced(e),
    }
}

/// Fails on a lost claim. Any other failure leaves the remote op heads behind the local ones.
fn unsynced<T>(e: StoreError) -> Result<Mirrored<T>, StoreError> {
    match e {
        e if e.is(&Code::ClaimLost) => Err(e),
        e if e.is(&Code::UnknownOp) => Ok(Mirrored::Unsupported),
        e => {
            eprintln!("warning: the remote op heads were not updated: {e}");
            Ok(Mirrored::Behind)
        }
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
        Box::new(|_settings, store_path, root| Ok(Box::new(MotteOpStore::load(store_path, root)))),
    );
    f.add_op_heads_store(
        OP_HEADS_NAME,
        Box::new(|_settings, store_path| Ok(Box::new(MotteOpHeadsStore::load(store_path)))),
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
            scope.spawn(|| {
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
            });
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
    fn the_flushed_file_is_read_once() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join(FLUSHED_FILE);
        std::fs::write(&file, "a").unwrap();
        flushed_set(dir.path());
        std::fs::write(&file, "b").unwrap();
        assert!(flushed_set(dir.path()).contains("a"));
    }
}

#[cfg(test)]
mod marker_tests {
    use super::*;

    #[test]
    fn a_migration_cut_short_keeps_the_plain_heads_and_the_next_write_moves_them_to_the_mount() {
        let dir = tempfile::tempdir().unwrap();
        let (repo, mount) = (dir.path().join("repo"), dir.path().join("mount"));
        std::fs::create_dir_all(repo.join("store")).unwrap();
        std::fs::create_dir_all(&mount).unwrap();
        std::fs::write(repo.join(UNSYNCED_FILE), "ab12\n").unwrap();
        std::fs::write(
            repo.join("store").join(MOUNT_FILE),
            mount.as_os_str().as_encoded_bytes(),
        )
        .unwrap();
        assert_eq!(read_mirror(&mount), None);
        assert_eq!(read_unsynced(&repo).unwrap(), ["ab12"]);
        update_unsynced(&repo, &[], Some("cd34"));
        assert_eq!(
            read_mirror(&mount),
            Some(vec!["ab12".into(), "cd34".into()])
        );
        assert!(!repo.join(UNSYNCED_FILE).exists());
    }

    #[test]
    fn a_pointer_to_the_mount_that_a_crash_left_empty_is_not_followed() {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path().join("repo");
        std::fs::create_dir_all(repo.join("store")).unwrap();
        std::fs::write(repo.join(UNSYNCED_FILE), "ab12\n").unwrap();
        std::fs::write(repo.join("store").join(MOUNT_FILE), "").unwrap();
        assert_eq!(read_unsynced(&repo).unwrap(), ["ab12"]);
    }
}
