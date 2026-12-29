//! `VfsWorkingCopy`: a jj working copy on a kernel overlay over the `motte-vfsd` lazy FUSE lower layer.
//!
//! `snapshot` never walks the tree. It asks the daemon for the paths where the upper directory differs
//! from the base tree (after `syncfs` on the mount) and builds the new tree over exactly those paths.
//! `check_out` writes only the paths that differ between the old and new tree, through the mount.
//! Parts of the per-file logic follow jj-lib's `local_working_copy.rs` (Apache-2.0).

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::io::{self, Seek as _, Write as _};
use std::os::unix::fs::{MetadataExt as _, OpenOptionsExt as _, PermissionsExt as _};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use async_trait::async_trait;
use futures::StreamExt as _;
use jj_lib::backend::{
    CopyId, FileId, MergedTreeValue, MergedTreeValueExt as _, TreeId, TreeValue,
};
use jj_lib::commit::Commit;
use jj_lib::conflict_labels::ConflictLabels;
use jj_lib::conflicts::{
    self, ConflictMarkerStyle, ConflictMaterializeOptions, MIN_CONFLICT_MARKER_LEN,
    MaterializedTreeValue, choose_materialized_conflict_marker_len,
    materialize_merge_result_to_bytes, materialize_tree_value,
};
use jj_lib::gitignore::GitIgnoreFile;
use jj_lib::local_working_copy::TreeStateSettings;
use jj_lib::lock::FileLock;
use jj_lib::matchers::{EverythingMatcher, PrefixMatcher};
use jj_lib::merge::Merge;
use jj_lib::merged_tree::{MergedTree, TreeDiffEntry};
use jj_lib::merged_tree_builder::MergedTreeBuilder;
use jj_lib::object_id::ObjectId as _;
use jj_lib::op_store::OperationId;
use jj_lib::ref_name::{WorkspaceName, WorkspaceNameBuf};
use jj_lib::repo_path::{RepoPath, RepoPathBuf};
use jj_lib::settings::UserSettings;
use jj_lib::store::Store;
use jj_lib::working_copy::{
    CheckoutError, CheckoutStats, LockedWorkingCopy, ResetError, SnapshotError, SnapshotOptions,
    SnapshotStats, UntrackedReason, WorkingCopy, WorkingCopyFactory, WorkingCopyStateError,
};
use serde::{Deserialize, Serialize};

use crate::control_name::left_out;
use crate::ctl::{
    CtlClient, DirtyReply, MAX_LARGE_OBJECT_BYTES, MAX_OBJECT_BYTES, ObjectStore as _,
};
use crate::spool::Held;

mod cache;
mod overlay;
mod settled;
use overlay::note_barrier;
pub mod skip;
use cache::{FileCache, Stamp};
pub use settled::ignored_roots;

pub const WC_NAME: &str = "motte-vfs";
const STATE_FILE: &str = "motte_wc.json";
const LOCK_FILE: &str = "working_copy.lock";

fn trace_on() -> bool {
    std::env::var_os("MOTTE_JJ_TRACE").is_some_and(|v| !v.is_empty())
}

fn trace_line(line: String) {
    let line = format!(
        "{} [{}]",
        line,
        std::env::args()
            .skip(1)
            .filter(|a| !a.starts_with("--"))
            .take(3)
            .collect::<Vec<_>>()
            .join(" ")
    );
    if let Some(path) = std::env::var_os("MOTTE_JJ_TRACE_FILE") {
        if let Ok(mut f) = fs::OpenOptions::new().create(true).append(true).open(path) {
            let _ = writeln!(f, "{line}");
        }
    } else {
        eprintln!("{line}");
    }
}

fn now_ns() -> i128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos() as i128)
}

fn trace_line_if(line: String) {
    if trace_on() {
        trace_line(format!("[motte-vfs] {line}"));
    }
}

macro_rules! trace {
    ($($t:tt)*) => { if trace_on() { trace_line(format!("[motte-vfs] {}", format!($($t)*))); } };
}

/// Persistent state of the working copy (`.jj/working_copy/motte_wc.json`).
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct StateFile {
    operation_id: String,
    workspace_name: String,
    tree_ids: Vec<String>,
    labels: Vec<String>,
    mount: PathBuf,
    /// Marker length used when a conflicted path was written to the mount.
    conflict_marker_len: BTreeMap<String, u32>,
    /// Paths that a checkout could not write; the next snapshot settles them.
    #[serde(default)]
    unwritten: BTreeSet<String>,
    /// The nested control directories that a snapshot left out and named to the user.
    #[serde(default)]
    left_out: BTreeSet<String>,
}

/// The operation that the state names while a checkout writes the mount; no op store holds it.
pub const UNFINISHED_CHECKOUT: &str = concat!(
    "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff",
    "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"
);

/// How a new workspace finds its mount and daemon.
#[derive(Clone, Debug, Default)]
pub struct VfsConfig {
    pub mount: PathBuf,
}

fn wc_err(
    message: &str,
    err: impl Into<Box<dyn std::error::Error + Send + Sync>>,
) -> WorkingCopyStateError {
    WorkingCopyStateError {
        message: message.to_owned(),
        err: err.into(),
    }
}

fn load_tree(store: &Arc<Store>, st: &StateFile) -> Result<MergedTree, WorkingCopyStateError> {
    let ids: Vec<TreeId> = st
        .tree_ids
        .iter()
        .map(|h| TreeId::try_from_hex(h).ok_or_else(|| wc_err("bad tree id in state", h.clone())))
        .collect::<Result<_, _>>()?;
    if ids.is_empty() {
        return Ok(store.empty_merged_tree());
    }
    Ok(MergedTree::new(
        store.clone(),
        Merge::from_vec(ids),
        ConflictLabels::from_vec(st.labels.clone()),
    ))
}

fn store_tree(st: &mut StateFile, tree: &MergedTree) {
    st.tree_ids = tree.tree_ids().iter().map(|i| i.hex()).collect();
    st.labels = tree.labels().as_slice().to_vec();
}

fn read_state(state_path: &Path) -> Result<StateFile, WorkingCopyStateError> {
    let bytes = fs::read(state_path.join(STATE_FILE))
        .map_err(|e| wc_err("Failed to read motte working copy state", e))?;
    serde_json::from_slice(&bytes)
        .map_err(|e| wc_err("Failed to parse motte working copy state", e))
}

fn write_state(state_path: &Path, st: &StateFile) -> Result<(), WorkingCopyStateError> {
    let mut tmp = tempfile::NamedTempFile::new_in(state_path)
        .map_err(|e| wc_err("Failed to write state", e))?;
    tmp.write_all(&serde_json::to_vec(st).unwrap())
        .map_err(|e| wc_err("Failed to write state", e))?;
    tmp.persist(state_path.join(STATE_FILE))
        .map_err(|e| wc_err("Failed to persist state", e.error))?;
    Ok(())
}

/// Without `syncfs` (not Linux) there is no daemon to flush for; tests only.
#[cfg(not(target_os = "linux"))]
pub fn syncfs(_mount: &Path) -> io::Result<()> {
    Ok(())
}

/// Flushes the mount so that every completed write is visible to the daemon.
#[cfg(target_os = "linux")]
pub fn syncfs(mount: &Path) -> io::Result<()> {
    use std::os::fd::AsRawFd as _;
    let f = fs::File::open(mount)?;
    // SAFETY: plain syscall on an open fd.
    let r = unsafe { libc::syncfs(f.as_raw_fd()) };
    if r != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

fn conn_for(store: &Store) -> Result<Arc<CtlClient>, WorkingCopyStateError> {
    let backend = store
        .backend()
        .downcast_ref::<crate::backend::NativeBackend>()
        .ok_or_else(|| wc_err("no daemon socket", "the repo has no native backend"))?;
    let ctx = backend
        .command_context()
        .ok_or_else(|| wc_err("no daemon socket", "the backend has no command context"))?;
    let sock = crate::ctl::socket_path(&ctx, backend.store_path())
        .map_err(|e| wc_err("no daemon socket", e))?;
    Ok(Arc::new(CtlClient::new_in(ctx, sock)))
}

pub struct VfsWorkingCopy {
    store: Arc<Store>,
    state_path: PathBuf,
    tree: MergedTree,
    op_id: OperationId,
    ws_name: WorkspaceNameBuf,
    marker_style: ConflictMarkerStyle,
    sparse: Vec<RepoPathBuf>,
}

impl VfsWorkingCopy {
    fn from_state(
        store: Arc<Store>,
        state_path: PathBuf,
        st: StateFile,
        settings: &UserSettings,
    ) -> Result<Self, WorkingCopyStateError> {
        let tree = load_tree(&store, &st)?;
        let marker_style = TreeStateSettings::try_from_user_settings(settings)
            .map_err(|e| wc_err("Failed to read the tree state settings", e))?
            .conflict_marker_style;
        Ok(Self {
            op_id: OperationId::try_from_hex(&st.operation_id)
                .ok_or_else(|| wc_err("bad operation id in state", st.operation_id.clone()))?,
            ws_name: st.workspace_name.clone().into(),
            store,
            state_path,
            tree,
            marker_style,
            sparse: vec![RepoPathBuf::root()],
        })
    }
}

#[async_trait(?Send)]
impl WorkingCopy for VfsWorkingCopy {
    fn name(&self) -> &str {
        WC_NAME
    }

    fn workspace_name(&self) -> &WorkspaceName {
        &self.ws_name
    }

    fn operation_id(&self) -> &OperationId {
        &self.op_id
    }

    fn tree(&self) -> Result<&MergedTree, WorkingCopyStateError> {
        Ok(&self.tree)
    }

    fn sparse_patterns(&self) -> Result<&[RepoPathBuf], WorkingCopyStateError> {
        Ok(&self.sparse)
    }

    async fn start_mutation(&self) -> Result<Box<dyn LockedWorkingCopy>, WorkingCopyStateError> {
        let step = crate::context::step("working_copy_lock", self.state_path.display().to_string());
        let lock = FileLock::lock(self.state_path.join(LOCK_FILE))
            .map_err(|e| wc_err("Failed to lock working copy", e))?;
        drop(step);
        let st = read_state(&self.state_path)?;
        let tree = load_tree(&self.store, &st)?;
        let ctl = conn_for(&self.store)?;
        Ok(Box::new(LockedVfsWorkingCopy {
            store: self.store.clone(),
            state_path: self.state_path.clone(),
            old_operation_id: OperationId::try_from_hex(&st.operation_id)
                .ok_or_else(|| wc_err("bad operation id", st.operation_id.clone()))?,
            old_tree: tree.clone(),
            tree,
            st,
            ctl,
            marker_style: self.marker_style,
            sparse: self.sparse.clone(),
            dirty: false,
            new_workspace_name: None,
            _lock: lock,
        }))
    }
}

pub struct VfsWorkingCopyFactory {
    /// Set by `jj motte init`; loading reads the mount from the state file.
    pub init: Option<VfsConfig>,
}

impl WorkingCopyFactory for VfsWorkingCopyFactory {
    fn init_working_copy(
        &self,
        store: Arc<Store>,
        _working_copy_path: PathBuf,
        state_path: PathBuf,
        operation_id: OperationId,
        workspace_name: WorkspaceNameBuf,
        settings: &UserSettings,
    ) -> Result<Box<dyn WorkingCopy>, WorkingCopyStateError> {
        let cfg = self.init.clone().ok_or_else(|| {
            wc_err(
                "motte-vfs working copy must be created with `jj motte init`",
                "missing --mount",
            )
        })?;
        let mut st = StateFile {
            operation_id: operation_id.hex(),
            workspace_name: workspace_name.as_str().to_owned(),
            mount: cfg.mount,
            ..Default::default()
        };
        store_tree(&mut st, &store.empty_merged_tree());
        write_state(&state_path, &st)?;
        Ok(Box::new(VfsWorkingCopy::from_state(
            store, state_path, st, settings,
        )?))
    }

    fn load_working_copy(
        &self,
        store: Arc<Store>,
        _working_copy_path: PathBuf,
        state_path: PathBuf,
        settings: &UserSettings,
    ) -> Result<Box<dyn WorkingCopy>, WorkingCopyStateError> {
        let st = read_state(&state_path)?;
        Ok(Box::new(VfsWorkingCopy::from_state(
            store, state_path, st, settings,
        )?))
    }
}

pub struct LockedVfsWorkingCopy {
    store: Arc<Store>,
    state_path: PathBuf,
    st: StateFile,
    tree: MergedTree,
    old_tree: MergedTree,
    old_operation_id: OperationId,
    ctl: Arc<CtlClient>,
    marker_style: ConflictMarkerStyle,
    sparse: Vec<RepoPathBuf>,
    dirty: bool,
    new_workspace_name: Option<WorkspaceNameBuf>,
    _lock: FileLock,
}

fn snap_err(
    message: impl Into<String>,
    err: impl Into<Box<dyn std::error::Error + Send + Sync>>,
) -> SnapshotError {
    SnapshotError::Other {
        message: message.into(),
        err: err.into(),
    }
}

fn co_err(
    message: impl Into<String>,
    err: impl Into<Box<dyn std::error::Error + Send + Sync>>,
) -> CheckoutError {
    CheckoutError::Other {
        message: message.into(),
        err: err.into(),
    }
}

struct Pending {
    rp: RepoPathBuf,
    disk: PathBuf,
    cur: MergedTreeValue,
    exec: bool,
    md: fs::Metadata,
    /// A blob that the store holds: the file of the last tree, or the blob of the cache.
    known: Option<gix::ObjectId>,
    ask_has: bool,
    under_cleared: bool,
    host_ctime_ns: i64,
}

fn blob_id(hex: &str) -> Option<gix::ObjectId> {
    gix::ObjectId::from_hex(hex.as_bytes()).ok()
}

fn stored_blob(cur: &MergedTreeValue) -> Option<gix::ObjectId> {
    match cur.as_resolved() {
        Some(Some(TreeValue::File { id, .. })) => {
            Some(gix::ObjectId::from_bytes_or_panic(id.as_bytes()))
        }
        _ => None,
    }
}

/// The tree of one snapshot with the blobs the shim read for it.
pub(crate) struct Built {
    pub(crate) tree: MergedTree,
    pub(crate) stats: SnapshotStats,
    pub(crate) files: usize,
    pub(crate) bytes: u64,
    pub(crate) stamps: BTreeMap<String, Stamp>,
    pub(crate) timing: String,
    pub(crate) parts_us: [i64; 3],
    pub(crate) ignored: u64,
    pub(crate) ignored_roots: Vec<String>,
}

type ReadPut = io::Result<(gix::ObjectId, Option<Vec<u8>>)>;

/// A file to read: its path, whether its bytes are kept, a blob the store holds already, whether the
/// store is asked (`has`) about its blob before it is sent, and its size.
type Job = (PathBuf, bool, Option<gix::ObjectId>, bool, u64);

const PUT_BATCH_FILES: usize = 64;
/// A snapshot whose files that would ask `has` number at most `SEND_FILES` and add up to at most `SEND_BYTES` sends
/// them without asking: the call time of an upload does not depend on the size up to 64 KiB, and a `has` call is a
/// round trip that an edit of a known file rarely needs, since its new blob is almost always absent.
const SEND_FILES: usize = PUT_BATCH_FILES;
const SEND_BYTES: u64 = 64 << 10;

fn dirty_timed(
    ctl: &CtlClient,
    skip: &[String],
    since: Option<&str>,
    op: &mut crate::trace::Op,
) -> Result<DirtyReply, SnapshotError> {
    let asked = Instant::now();
    let reply = ctl.dirty(skip, since);
    op.set("dirty_us", asked.elapsed().as_micros() as i64);
    let reply = reply.map_err(|e| snap_err("daemon dirty query failed", e))?;
    if let Some(n) = reply.upper_entries {
        op.set("upper_entries", n as i64);
    }
    Ok(reply)
}

fn sends_unasked(pending: &[Pending]) -> bool {
    let (files, bytes) = pending
        .iter()
        .filter(|p| p.ask_has)
        .fold((0, 0), |(n, b), p| (n + 1, b + p.md.len()));
    files <= SEND_FILES && bytes <= SEND_BYTES
}
const PUT_BATCH_BYTES: usize = 8 << 20;

type Slots = std::sync::Mutex<Vec<Option<ReadPut>>>;

/// Stores the blobs of the files in `read` and moves their results to `out`.
fn put_reads(ctl: &CtlClient, jobs: &[Job], read: &mut Vec<(usize, Vec<u8>)>, out: &Slots) {
    use crate::ctl::ObjectStore as _;
    let ids: Vec<gix::ObjectId> = read
        .iter()
        .map(|(_, d)| crate::ctl::hash_object(gix::objs::Kind::Blob, d))
        .collect();
    let unsure: Vec<usize> = (0..read.len())
        .filter(|&k| jobs[read[k].0].2 != Some(ids[k]))
        .collect();
    let (ask, send): (Vec<usize>, Vec<usize>) =
        unsure.into_iter().partition(|&k| jobs[read[k].0].3);
    let asked: Vec<gix::ObjectId> = ask.iter().map(|&k| ids[k]).collect();
    let mut missing: Vec<usize> = match ctl.has(&asked) {
        Ok(present) if !asked.is_empty() => ask
            .iter()
            .zip(present)
            .filter(|(_, p)| !p)
            .map(|(&k, _)| k)
            .collect(),
        _ => ask,
    };
    missing.extend(send);
    let objs: Vec<_> = missing
        .iter()
        .map(|&k| (gix::objs::Kind::Blob, read[k].1.as_slice()))
        .collect();
    let res = if objs.is_empty() {
        Ok(vec![])
    } else {
        objs.iter().map(|(k, d)| ctl.put_deferred(*k, d)).collect()
    };
    let mut out = out.lock().unwrap();
    for (k, (i, data)) in read.drain(..).enumerate() {
        out[i] = Some(match &res {
            Ok(_) => Ok((ids[k], jobs[i].1.then_some(data))),
            Err(e) => Err(io::Error::other(e.to_string())),
        });
    }
}

/// Reads a file of at most 16 MiB, or returns `None` when it has more, so that a file that grew
/// after its size was read is never held whole.
fn read_small(path: &Path) -> io::Result<Option<Vec<u8>>> {
    use io::Read as _;
    let mut data = Vec::new();
    fs::File::open(path)?
        .take(MAX_OBJECT_BYTES + 1)
        .read_to_end(&mut data)?;
    Ok((data.len() as u64 <= MAX_OBJECT_BYTES).then_some(data))
}

/// Stores a file over 16 MiB as a blob in chunks, so that the snapshot holds no more than one chunk.
/// Its bytes are not kept, so a conflicted file of this size, which needs them to be merged, fails.
fn put_large(ctl: &CtlClient, job: &Job) -> ReadPut {
    if job.1 {
        return Err(io::Error::other(
            "a conflicted file over 16 MiB cannot be merged",
        ));
    }
    let mut file = fs::File::open(&job.0)?;
    let size = file.metadata()?.len();
    let id = ctl
        .put_blob_file(size, &mut file)
        .map_err(io::Error::other)?;
    Ok((id, None))
}

/// Reads the files of one chunk of jobs, and stores their blobs a batch at a time.
fn read_chunk(ctl: &CtlClient, jobs: &[Job], range: std::ops::Range<usize>, out: &Slots) {
    let mut read: Vec<(usize, Vec<u8>)> = Vec::new();
    let mut bytes = 0;
    for (i, job) in jobs.iter().enumerate().take(range.end).skip(range.start) {
        if job.4 > MAX_OBJECT_BYTES {
            out.lock().unwrap()[i] = Some(put_large(ctl, job));
            continue;
        }
        match read_small(&job.0) {
            Ok(Some(data)) => {
                if !read.is_empty() && bytes + data.len() > PUT_BATCH_BYTES {
                    put_reads(ctl, jobs, &mut read, out);
                    bytes = 0;
                }
                bytes += data.len();
                read.push((i, data));
            }
            Ok(None) => out.lock().unwrap()[i] = Some(put_large(ctl, job)),
            Err(e) => out.lock().unwrap()[i] = Some(Err(e)),
        }
    }
    put_reads(ctl, jobs, &mut read, out);
}

/// Reads each file and stores it as a blob, spread over worker threads with one daemon connection each.
/// A worker sends the blobs of up to `PUT_BATCH_FILES` files (or `PUT_BATCH_BYTES`) in one request.
fn read_and_put(owner: &CtlClient, jobs: &[Job], workers: usize) -> Vec<ReadPut> {
    let n = jobs.len();
    let out: Slots = std::sync::Mutex::new((0..n).map(|_| None).collect());
    let next = std::sync::atomic::AtomicUsize::new(0);
    let chunk = n.div_ceil(workers.max(1)).clamp(1, PUT_BATCH_FILES);
    let work = || {
        let ctl = CtlClient::new_in(owner.context().clone(), owner.path());
        loop {
            let start = next.fetch_add(chunk, std::sync::atomic::Ordering::Relaxed);
            if start >= n {
                break;
            }
            read_chunk(&ctl, jobs, start..(start + chunk).min(n), &out);
        }
    };
    if n < 4 {
        work();
    } else {
        let work = &work;
        std::thread::scope(|s| {
            for _ in 0..workers.min(n) {
                s.spawn(crate::context::bound_with(
                    Some(owner.context().clone()),
                    work,
                ));
            }
        });
    }
    out.into_inner()
        .unwrap()
        .into_iter()
        .map(|r| r.unwrap())
        .collect()
}

/// One path to settle. Kind `base` is a file or symlink that equals the base tree, held in `known`.
#[derive(Clone, Debug)]
pub(crate) struct Item {
    pub(crate) kind: String,
    pub(crate) opaque: bool,
    pub(crate) known: Option<MergedTreeValue>,
    pub(crate) host_ctime_ns: i64,
}

impl Item {
    pub(crate) fn of(kind: &str) -> Self {
        Self {
            kind: kind.to_owned(),
            opaque: false,
            known: None,
            host_ctime_ns: 0,
        }
    }
}

/// Per-directory gitignore chains, computed lazily from `.gitignore` files on the mount.
pub(crate) struct IgnoreCtx<'a> {
    mount: &'a Path,
    base: Arc<GitIgnoreFile>,
    dirs: HashMap<String, (Arc<GitIgnoreFile>, bool)>,
}

impl<'a> IgnoreCtx<'a> {
    pub(crate) fn new(mount: &'a Path, base: Arc<GitIgnoreFile>) -> Self {
        Self {
            mount,
            base,
            dirs: HashMap::new(),
        }
    }

    fn dir_state(&mut self, dir: &RepoPath) -> Result<(Arc<GitIgnoreFile>, bool), SnapshotError> {
        let key = dir.as_internal_file_string().to_owned();
        if let Some(s) = self.dirs.get(&key) {
            return Ok(s.clone());
        }
        let (parent_chain, parent_ignored) = match dir.parent() {
            Some(p) => self.dir_state(p)?,
            None => (self.base.clone(), false),
        };
        let ignored = parent_ignored || (!dir.is_root() && parent_chain.matches_dir(dir));
        let chain = if ignored {
            parent_chain
        } else {
            let disk = dir.to_fs_path(self.mount)?.join(".gitignore");
            match fs::symlink_metadata(&disk) {
                Ok(md) if md.is_file() => {
                    let bytes = read_small(&disk)
                        .map_err(|e| snap_err(format!("Failed to read {}", disk.display()), e))?
                        .ok_or_else(|| {
                            snap_err(
                                format!("{} is over 16 MiB", disk.display()),
                                io::Error::other("ignore file over the object size limit"),
                            )
                        })?;
                    parent_chain.chain(dir, &disk, &bytes)?
                }
                _ => parent_chain,
            }
        };
        self.dirs.insert(key, (chain.clone(), ignored));
        Ok((chain, ignored))
    }

    pub(crate) fn dir_ignored(&mut self, dir: &RepoPath) -> Result<bool, SnapshotError> {
        Ok(self.dir_state(dir)?.1)
    }

    pub(crate) fn is_ignored(&mut self, path: &RepoPath) -> Result<bool, SnapshotError> {
        let dir = path.parent().unwrap_or(RepoPath::root());
        let (chain, ignored) = self.dir_state(dir)?;
        Ok(ignored || chain.matches_file(path))
    }
}

fn is_reserved(path: &str) -> bool {
    let first = path.split('/').next().unwrap_or("");
    crate::stores::is_reserved_root(first)
}

impl LockedVfsWorkingCopy {
    /// Sets the tree without touching files; used when the mount already shows it.
    pub fn adopt_tree(&mut self, tree: MergedTree) {
        self.tree = tree;
        self.dirty = true;
        self.st.unwritten.clear();
        cache::discard(&self.state_path);
        settled::discard(&self.state_path);
    }

    /// Records the marker length of each conflicted path that the mount shows with markers.
    pub fn adopt_conflict_markers(&mut self, markers: BTreeMap<String, u32>) {
        self.st.conflict_marker_len = markers;
    }

    fn mount(&self) -> &Path {
        &self.st.mount
    }

    async fn prune_conflict_markers(&mut self) -> Result<(), SnapshotError> {
        let mut gone = vec![];
        for p in self.st.conflict_marker_len.keys() {
            let rp = RepoPathBuf::from_internal_string(p.clone())
                .map_err(|e| snap_err(format!("invalid path {p:?} in state"), e))?;
            if self.tree.path_value(&rp).await?.is_resolved_or_absent() {
                gone.push(p.clone());
            }
        }
        for p in gone {
            self.st.conflict_marker_len.remove(&p);
        }
        Ok(())
    }

    async fn remove_subtree(
        &self,
        builder: &mut MergedTreeBuilder,
        path: &RepoPath,
    ) -> Result<(), SnapshotError> {
        let matcher = PrefixMatcher::new([path]);
        let mut entries = self.tree.entries_matching(&matcher);
        while let Some((p, v)) = entries.next().await {
            v?;
            if left_out(self.mount(), p.as_internal_file_string(), true) {
                continue;
            }
            builder.set_or_remove(p, None);
        }
        Ok(())
    }

    /// Applies the rules that keep a new path out of the tree: ignored, not auto-tracked, over the
    /// size limit. Returns true when the path stays untracked.
    async fn skip_untracked(
        &self,
        w: &mut Walk<'_>,
        rp: &RepoPathBuf,
        cur: &MergedTreeValue,
        md: &fs::Metadata,
    ) -> Result<bool, SnapshotError> {
        let options = w.options;
        let mut untracked = false;
        if !options.force_tracking_matcher.matches(rp) && w.ignore.is_ignored(rp)? {
            w.ignored += 1;
            w.note_ignored_root(rp)?;
            untracked = true;
        } else if !options.start_tracking_matcher.matches(rp) {
            w.stats
                .untracked_paths
                .insert(rp.clone(), UntrackedReason::FileNotAutoTracked);
            untracked = true;
        } else if md.is_file()
            && md.len() > options.max_new_file_size
            && !options.force_tracking_matcher.matches(rp)
        {
            w.stats.untracked_paths.insert(
                rp.clone(),
                UntrackedReason::FileTooLarge {
                    size: md.len(),
                    max_size: options.max_new_file_size,
                },
            );
            untracked = true;
        }
        if untracked && cur.is_tree() {
            // an untracked file replaced a tracked directory
            self.remove_subtree(&mut w.builder, rp).await?;
        }
        Ok(untracked)
    }

    /// Builds the tree of `items` over the last snapshot tree with jj's snapshot rules. A regular
    /// file whose `lstat` and host change time match `cache` is not read again.
    async fn build_tree(
        &mut self,
        options: &SnapshotOptions<'_>,
        items: &BTreeMap<String, Item>,
        cache: Option<&FileCache>,
        trust_stamps: bool,
        start_ns: i128,
    ) -> Result<Built, SnapshotError> {
        let t = Instant::now();
        let mount_path = self.st.mount.clone();
        let mut w = Walk {
            options,
            cache,
            trust_stamps,
            builder: MergedTreeBuilder::new(self.tree.clone()),
            stats: SnapshotStats::default(),
            ignore: IgnoreCtx::new(&mount_path, options.base_ignores.clone()),
            pending: vec![],
            stamps: BTreeMap::new(),
            file_roots: Default::default(),
            cleared: Default::default(),
            bytes: 0,
            ignored: 0,
            ignored_roots: Default::default(),
        };
        for (path, item) in items {
            if under(&w.file_roots, path) {
                continue;
            }
            self.settle_item(&mut w, path, item).await?;
        }
        self.write_pending(w, t, start_ns).await
    }

    async fn settle_item(
        &mut self,
        w: &mut Walk<'_>,
        path: &str,
        item: &Item,
    ) -> Result<(), SnapshotError> {
        let rp = RepoPathBuf::from_internal_string(path.to_owned())
            .map_err(|e| snap_err(format!("invalid path {path:?} from daemon"), e))?;
        let mut kind = item.kind.as_str();
        if kind == "base" && self.tree.path_value(&rp).await?.as_resolved().is_none() {
            kind = "file";
        }
        match kind {
            "deleted" => self.clear_subtree(w, path, &rp).await,
            "dir" if item.opaque => self.clear_subtree(w, path, &rp).await,
            "dir" => self.drop_file_at(w, &rp).await,
            "base" => self.settle_base(w, path, item, rp).await,
            _ => self.settle_file(w, path, rp, item.host_ctime_ns).await,
        }
    }

    /// Drops the subtree at `rp` and remembers that a path below it is written whatever the old
    /// tree held.
    async fn clear_subtree(
        &self,
        w: &mut Walk<'_>,
        path: &str,
        rp: &RepoPathBuf,
    ) -> Result<(), SnapshotError> {
        self.remove_subtree(&mut w.builder, rp).await?;
        w.cleared.insert(path.to_owned());
        Ok(())
    }

    /// Removes the file or symlink that a directory replaced.
    async fn drop_file_at(&self, w: &mut Walk<'_>, rp: &RepoPathBuf) -> Result<(), SnapshotError> {
        if self.tree.path_value(rp).await?.is_file_like() {
            w.builder.set_or_remove(rp.clone(), None);
        }
        Ok(())
    }

    /// A file or symlink that equals the base tree.
    async fn settle_base(
        &self,
        w: &mut Walk<'_>,
        path: &str,
        item: &Item,
        rp: RepoPathBuf,
    ) -> Result<(), SnapshotError> {
        let known = item.known.clone().expect("a base item holds its value");
        let cur = self.tree.path_value(&rp).await?;
        w.file_roots.insert(path.to_owned());
        if !cur.is_file_like() {
            let Ok(md) = fs::symlink_metadata(rp.to_fs_path(self.mount())?) else {
                return Ok(());
            };
            if self.skip_untracked(w, &rp, &cur, &md).await? {
                return Ok(());
            }
        }
        if under(&w.cleared, path) || known != cur {
            w.set(rp, known)?;
        }
        Ok(())
    }

    fn settle_from_stamp(
        w: &mut Walk<'_>,
        path: &str,
        rp: &RepoPathBuf,
        cur: &MergedTreeValue,
        md: &fs::Metadata,
        host_ctime_ns: i64,
        under_cleared: bool,
    ) -> Result<bool, SnapshotError> {
        if !w.trust_stamps {
            return Ok(false);
        }
        let Some(cur_value) = cur.as_resolved() else {
            return Ok(false);
        };
        let Some(sha) = w.cache.and_then(|c| c.hit(path, md, host_ctime_ns)) else {
            return Ok(false);
        };
        let Some(id) = FileId::try_from_hex(sha) else {
            return Ok(false);
        };
        let new_value = Merge::normal(TreeValue::File {
            id,
            executable: md.mode() & 0o100 != 0,
            copy_id: copy_id_of(cur_value),
        });
        if under_cleared || new_value != *cur {
            w.set(rp.clone(), new_value)?;
        }
        w.stamps.insert(
            path.to_owned(),
            Stamp::of(md, host_ctime_ns, sha.to_owned()),
        );
        Ok(true)
    }

    /// A file, symlink or directory that the mount shows. A regular file is queued to be read.
    async fn settle_file(
        &self,
        w: &mut Walk<'_>,
        path: &str,
        rp: RepoPathBuf,
        host_ctime_ns: i64,
    ) -> Result<(), SnapshotError> {
        let disk = rp.to_fs_path(self.mount())?;
        let md = match fs::symlink_metadata(&disk) {
            Ok(md) => md,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                return self.clear_subtree(w, path, &rp).await;
            }
            Err(e) => {
                return Err(snap_err(format!("Failed to stat {}", disk.display()), e));
            }
        };
        if md.is_dir() {
            return self.drop_file_at(w, &rp).await;
        }
        if !md.is_file() && !md.file_type().is_symlink() {
            return Ok(());
        }
        let cur = self.tree.path_value(&rp).await?;
        w.file_roots.insert(path.to_owned());
        if !cur.is_file_like() && self.skip_untracked(w, &rp, &cur, &md).await? {
            return Ok(());
        }
        if let Some(progress) = w.options.progress {
            progress(&rp);
        }
        let under_cleared = under(&w.cleared, path);
        if md.file_type().is_symlink() {
            let id = self.write_symlink_at(&disk, &rp).await?;
            let new_value = Merge::normal(TreeValue::Symlink(id));
            if under_cleared || new_value != cur {
                w.set(rp, new_value)?;
            }
            return Ok(());
        }
        let exec = md.mode() & 0o100 != 0;
        if Self::settle_from_stamp(w, path, &rp, &cur, &md, host_ctime_ns, under_cleared)? {
            return Ok(());
        }
        if md.len() > MAX_LARGE_OBJECT_BYTES {
            return Err(snap_err(
                format!(
                    "{path} is {} bytes; the store takes a file of at most {MAX_LARGE_OBJECT_BYTES} bytes (256 MiB)",
                    md.len()
                ),
                io::Error::other("file over the object size limit"),
            ));
        }
        w.bytes += md.len();
        let known =
            stored_blob(&cur).or_else(|| w.cache.and_then(|c| c.sha(path)).and_then(blob_id));
        let ask_has = w
            .cache
            .is_some_and(|c| !w.trust_stamps || c.sha(path).is_some());
        w.pending.push(Pending {
            rp,
            disk,
            cur,
            exec,
            md,
            known,
            ask_has,
            under_cleared,
            host_ctime_ns,
        });
        Ok(())
    }

    async fn write_symlink_at(
        &self,
        disk: &Path,
        rp: &RepoPathBuf,
    ) -> Result<jj_lib::backend::SymlinkId, SnapshotError> {
        let target = fs::read_link(disk)
            .map_err(|e| snap_err(format!("Failed to read symlink {}", disk.display()), e))?;
        let target = target
            .to_str()
            .ok_or_else(|| SnapshotError::InvalidUtf8SymlinkTarget {
                path: disk.to_owned(),
            })?;
        Ok(self.store.write_symlink(rp, target).await?)
    }

    /// Reads and stores the queued regular files in parallel, sets their values and writes the
    /// tree; only conflicted paths need their bytes back.
    async fn write_pending(
        &mut self,
        mut w: Walk<'_>,
        t: Instant,
        start_ns: i128,
    ) -> Result<Built, SnapshotError> {
        let send_all = sends_unasked(&w.pending);
        let jobs: Vec<Job> = w
            .pending
            .iter()
            .map(|p| {
                (
                    p.disk.clone(),
                    p.cur.as_resolved().is_none(),
                    p.known,
                    p.ask_has && !send_all,
                    p.md.len(),
                )
            })
            .collect();
        let t_par = Instant::now();
        let results = read_and_put(&self.ctl, &jobs, 8);
        let d_fsread = t_par.elapsed();
        let t_put = Instant::now();
        let mut files = 0;
        for (pf, res) in std::mem::take(&mut w.pending).into_iter().zip(results) {
            let (oid, data) = match res {
                Ok(r) => r,
                Err(e) if e.kind() == io::ErrorKind::NotFound => {
                    self.remove_subtree(&mut w.builder, &pf.rp).await?;
                    continue;
                }
                Err(e) => {
                    return Err(snap_err(
                        format!("Failed to snapshot {}", pf.disk.display()),
                        e,
                    ));
                }
            };
            files += 1;
            if Stamp::cacheable(&pf.md, start_ns) {
                w.stamps.insert(
                    pf.rp.as_internal_file_string().to_owned(),
                    Stamp::of(
                        &pf.md,
                        Stamp::host_settled(pf.host_ctime_ns, start_ns),
                        oid.to_string(),
                    ),
                );
            }
            let new_value = match (pf.cur.as_resolved(), data) {
                (Some(cur_value), _) => Merge::normal(TreeValue::File {
                    id: FileId::from_bytes(oid.as_bytes()),
                    executable: pf.exec,
                    copy_id: copy_id_of(cur_value),
                }),
                (None, Some(data)) => self.file_value(&pf.rp, &pf.cur, &data, pf.exec).await?,
                (None, None) => unreachable!("conflicted paths keep their bytes"),
            };
            if pf.under_cleared || new_value != pf.cur {
                w.set(pf.rp, new_value)?;
            }
        }
        let d_put = t_put.elapsed();
        let t_read = t.elapsed();
        let t = Instant::now();
        let tree = w.builder.write_tree().await?;
        let d_tree = t.elapsed();
        let timing = format!(
            "read+blobs={t_read:?} (read+put_parallel={d_fsread:?} assemble={d_put:?}) \
             write_tree={d_tree:?}"
        );
        Ok(Built {
            tree,
            stats: w.stats,
            files,
            bytes: w.bytes,
            stamps: w.stamps,
            timing,
            parts_us: [d_fsread, d_put, d_tree].map(|d| d.as_micros() as i64),
            ignored: w.ignored,
            ignored_roots: w.ignored_roots.into_iter().collect(),
        })
    }
}

/// The state of one walk over the items of a snapshot.
struct Walk<'a> {
    options: &'a SnapshotOptions<'a>,
    cache: Option<&'a FileCache>,
    trust_stamps: bool,
    builder: MergedTreeBuilder,
    stats: SnapshotStats,
    ignore: IgnoreCtx<'a>,
    pending: Vec<Pending>,
    stamps: BTreeMap<String, Stamp>,
    /// Paths that are files or symlinks now. Items below them (tombstones of the directory they
    /// replaced) must not reach the tree builder, or the directory would come back.
    file_roots: std::collections::HashSet<String>,
    /// Subtrees that the builder dropped. A path below one is written whatever the old tree held.
    cleared: std::collections::HashSet<String>,
    bytes: u64,
    ignored: u64,
    ignored_roots: std::collections::BTreeSet<String>,
}

impl Walk<'_> {
    /// The highest ignored directory above `rp`, which a later snapshot can leave out of the scan.
    fn note_ignored_root(&mut self, rp: &RepoPath) -> Result<(), SnapshotError> {
        let mut chain: Vec<&RepoPath> = std::iter::successors(rp.parent(), |p| p.parent())
            .filter(|p| !p.is_root())
            .collect();
        chain.reverse();
        for dir in chain {
            let name = dir.as_internal_file_string();
            if self.ignored_roots.contains(name) {
                return Ok(());
            }
            if self.ignore.dir_ignored(dir)? {
                self.ignored_roots.insert(name.to_owned());
                return Ok(());
            }
        }
        Ok(())
    }

    fn set(&mut self, rp: RepoPathBuf, value: MergedTreeValue) -> Result<(), SnapshotError> {
        self.builder
            .set_or_remove_merge(rp, value)
            .map_err(|e| snap_err("conflict arity mismatch".to_owned(), e))
    }
}

/// Whether `path` lies below a member of `roots`.
fn under(roots: &std::collections::HashSet<String>, path: &str) -> bool {
    path.match_indices('/')
        .any(|(i, _)| roots.contains(&path[..i]))
}

fn copy_id_of(value: &Option<TreeValue>) -> CopyId {
    match value {
        Some(TreeValue::File { copy_id, .. }) => copy_id.clone(),
        _ => CopyId::placeholder(),
    }
}

#[async_trait]
impl LockedWorkingCopy for LockedVfsWorkingCopy {
    fn old_operation_id(&self) -> &OperationId {
        &self.old_operation_id
    }

    fn old_tree(&self) -> &MergedTree {
        &self.old_tree
    }

    async fn snapshot(
        &mut self,
        options: &SnapshotOptions,
    ) -> Result<(MergedTree, SnapshotStats), SnapshotError> {
        let mut op = crate::trace::span("jj.snapshot");
        let t_all = Instant::now();
        let step = Instant::now();
        let last = settled::Settled::load(&self.state_path, &self.st.mount);
        op.set("state_us", step.elapsed().as_micros() as i64);
        let before = self.barrier_before(last.as_ref(), &op);
        let step = Instant::now();
        syncfs(self.mount()).map_err(|e| snap_err("syncfs on the mount failed", e))?;
        op.set("sync_us", step.elapsed().as_micros() as i64);
        let folds = last.as_ref().is_some_and(|l| l.fold && !l.token.is_empty());
        if !folds
            && let Some(unchanged) =
                self.unchanged_since_last(options, last.as_ref(), before.as_ref(), &mut op)
        {
            return Ok(unchanged);
        }
        let step = Instant::now();
        let skip = skip::skip_roots(
            &self.store,
            &self.tree,
            self.mount(),
            options.base_ignores.clone(),
            options.force_tracking_matcher,
            last.as_ref().map_or(&[][..], |l| &l.roots),
        )
        .await?;
        op.set("skip_us", step.elapsed().as_micros() as i64);
        let since = self.fold_since(options, last.as_ref(), &skip);
        let mut reply = dirty_timed(&self.ctl, &skip, since, &mut op)?;
        if let Some(before) = before.as_ref().filter(|b| b.skip == skip) {
            note_barrier(&mut op, before, &reply.token);
        }
        if let Some(unchanged) = self.folded_unchanged(options, last.as_ref(), &reply, &mut op) {
            return Ok(unchanged);
        }
        if reply.unchanged {
            reply = dirty_timed(&self.ctl, &skip, None, &mut op)?;
        }
        self.snapshot_overlay(options, reply, skip, &mut op, t_all)
            .await
    }

    async fn check_out(&mut self, commit: &Commit) -> Result<CheckoutStats, CheckoutError> {
        let _op = crate::trace::span("jj.checkout");
        let new_tree = commit.tree();
        if self.tree.tree_ids_and_labels() == new_tree.tree_ids_and_labels() {
            return Ok(CheckoutStats::default());
        }
        let old_tree = self.tree.clone();
        let stats = self.update(&old_tree, &new_tree).await?;
        self.tree = new_tree;
        self.dirty = true;
        Ok(stats)
    }

    fn rename_workspace(&mut self, new_workspace_name: WorkspaceNameBuf) {
        self.new_workspace_name = Some(new_workspace_name);
    }

    async fn reset(&mut self, commit: &Commit) -> Result<(), ResetError> {
        self.tree = commit.tree();
        self.dirty = true;
        Ok(())
    }

    async fn recover(&mut self, commit: &Commit) -> Result<(), ResetError> {
        self.tree = self.store.empty_merged_tree();
        self.st.conflict_marker_len.clear();
        self.reset(commit).await
    }

    fn sparse_patterns(&self) -> Result<&[RepoPathBuf], WorkingCopyStateError> {
        Ok(&self.sparse)
    }

    async fn set_sparse_patterns(
        &mut self,
        _new_sparse_patterns: Vec<RepoPathBuf>,
    ) -> Result<CheckoutStats, CheckoutError> {
        Err(co_err(
            "sparse patterns are not supported by the motte-vfs working copy",
            "the workspace is a lazy file system; every path is always present",
        ))
    }

    async fn finish(
        mut self: Box<Self>,
        operation_id: OperationId,
    ) -> Result<Box<dyn WorkingCopy>, WorkingCopyStateError> {
        store_tree(&mut self.st, &self.tree);
        let op_changed = self.old_operation_id != operation_id || self.new_workspace_name.is_some();
        if self.dirty || op_changed {
            self.st.operation_id = operation_id.hex();
            if let Some(n) = &self.new_workspace_name {
                self.st.workspace_name = n.as_str().to_owned();
            }
            write_state(&self.state_path, &self.st)?;
        }
        let settings_style = self.marker_style;
        let wc = VfsWorkingCopy {
            op_id: operation_id,
            ws_name: self.st.workspace_name.clone().into(),
            tree: self.tree.clone(),
            store: self.store.clone(),
            state_path: self.state_path.clone(),
            marker_style: settings_style,
            sparse: self.sparse.clone(),
        };
        Ok(Box::new(wc))
    }
}

impl LockedVfsWorkingCopy {
    /// The tree value for a regular file with `data`, keeping conflicts parseable.
    async fn file_value(
        &mut self,
        rp: &RepoPath,
        cur: &MergedTreeValue,
        data: &[u8],
        exec: bool,
    ) -> Result<MergedTreeValue, SnapshotError> {
        if let Some(cur_value) = cur.as_resolved() {
            let id = self.store.write_file(rp, &mut &data[..]).await?;
            let copy_id = match cur_value {
                Some(TreeValue::File { copy_id, .. }) => copy_id.clone(),
                _ => CopyId::placeholder(),
            };
            return Ok(Merge::normal(TreeValue::File {
                id,
                executable: exec,
                copy_id,
            }));
        }
        crate::backend::refuse_large_conflict(&self.store, rp, cur)?;
        if let Some(old_file_ids) = cur.to_file_merge() {
            let copy_id = cur
                .to_copy_id_merge()
                .unwrap()
                .resolve_trivial(jj_lib::merge::SameChange::Accept)
                .cloned()
                .flatten()
                .unwrap_or_else(CopyId::placeholder);
            let marker_len = self
                .st
                .conflict_marker_len
                .get(rp.as_internal_file_string())
                .map_or(MIN_CONFLICT_MARKER_LEN, |l| *l as usize);
            let new_ids =
                conflicts::update_from_content(&old_file_ids, &self.store, rp, data, marker_len)
                    .await?;
            return Ok(match new_ids.into_resolved() {
                Ok(file_id) => Merge::normal(TreeValue::File {
                    id: file_id.unwrap(),
                    executable: exec,
                    copy_id,
                }),
                Err(new_ids) => {
                    if new_ids != old_file_ids {
                        cur.with_new_file_ids(&new_ids)
                    } else {
                        cur.clone()
                    }
                }
            });
        }
        // The path holds directories, symlinks or other non-file terms (possibly conflicted) in
        // the tree but is a regular file on disk: the file replaces all of them.
        let id = self.store.write_file(rp, &mut &data[..]).await?;
        Ok(Merge::normal(TreeValue::File {
            id,
            executable: exec,
            copy_id: CopyId::placeholder(),
        }))
    }

    /// Writes only the paths that differ between `old` and `new` through the mount.
    /// Entries are handled in windows: blobs of a window are fetched in parallel, directories and
    /// removals are applied in order, and the file writes of the window run in parallel.
    async fn update(
        &mut self,
        old: &MergedTree,
        new: &MergedTree,
    ) -> Result<CheckoutStats, CheckoutError> {
        const WINDOW: usize = 512;
        let t_loop = Instant::now();
        let entries = diff_entries(old, new).await?;
        let t_diff = t_loop.elapsed();
        if !entries.is_empty() && self.st.operation_id != UNFINISHED_CHECKOUT {
            // From the first write until `finish`, the mount holds a part of the new tree while the
            // state names the old one. A command that loaded the old operation would find the
            // working copy fresh and snapshot those files as edits of the old commit; with no
            // operation to load it stops, and `jj workspace update-stale` saves the mount in a
            // recovery commit.
            self.st.operation_id = UNFINISHED_CHECKOUT.to_owned();
            write_state(&self.state_path, &self.st)
                .map_err(|e| co_err("Failed to record the checkout", e))?;
        }
        let mut plan = Plan::default();
        let (mut d_prefetch, mut d_writes) = (std::time::Duration::ZERO, std::time::Duration::ZERO);
        let backend = self.store.backend();
        let native = backend.downcast_ref::<crate::backend::NativeBackend>();
        let mut rest = entries;
        while !rest.is_empty() {
            let tail = rest.split_off(WINDOW.min(rest.len()));
            let window = std::mem::replace(&mut rest, tail);
            if let Some(native) = native {
                let t = Instant::now();
                native.prefetch_blobs(&window_blobs(&window), 8);
                d_prefetch += t.elapsed();
            }
            let mut jobs: Vec<WriteJob> = vec![];
            for (path, before, after) in window {
                self.plan_entry(&mut plan, &mut jobs, new, path, before, after)
                    .await?;
            }
            let t = Instant::now();
            let results = run_write_jobs(&jobs, 8);
            d_writes += t.elapsed();
            plan.finish_jobs(jobs, results)?;
        }
        trace!(
            "update: diff={:?} prefetch_blobs={:?} parallel_writes={:?} total={:?}",
            t_diff,
            d_prefetch,
            d_writes,
            t_loop.elapsed()
        );
        self.st.unwritten.extend(plan.skipped);
        for (p, m) in plan.markers {
            match m {
                Some(l) => {
                    self.st.conflict_marker_len.insert(p, l);
                }
                None => {
                    self.st.conflict_marker_len.remove(&p);
                }
            }
        }
        Ok(plan.stats)
    }

    /// Settles one changed path: counts it, applies a removal or makes the parent directories,
    /// and queues the write of a file, symlink or conflict.
    async fn plan_entry(
        &self,
        plan: &mut Plan,
        jobs: &mut Vec<WriteJob>,
        new: &MergedTree,
        path: RepoPathBuf,
        before: MergedTreeValue,
        after_value: MergedTreeValue,
    ) -> Result<(), CheckoutError> {
        crate::backend::refuse_large_conflict(&self.store, &path, &after_value)?;
        let after = materialize_tree_value(&self.store, &path, after_value, new.labels()).await?;
        let after_absent = matches!(
            after,
            MaterializedTreeValue::Absent | MaterializedTreeValue::AccessDenied(_)
        );
        if after_absent {
            plan.stats.removed_files += 1;
        } else if before.is_absent() {
            plan.stats.added_files += 1;
        } else {
            plan.stats.updated_files += 1;
        }
        if matches!(before.as_normal(), Some(TreeValue::GitSubmodule(_)))
            || matches!(after, MaterializedTreeValue::GitSubmodule(_))
        {
            return Ok(());
        }
        let mount = &self.st.mount;
        let disk = path.to_fs_path(mount)?;
        let rel = path.as_internal_file_string().to_owned();
        if after_absent {
            if before.is_present() && !plan.remove_file(&disk, &rel)? {
                return Ok(());
            }
            plan.remove_empty_parents(&disk, mount);
            plan.markers.push((rel, None));
            return Ok(());
        }
        if !plan.make_parents(&disk, mount, &rel)? {
            return Ok(());
        }
        // For replacements the old file is unlinked inside the (parallel) write job.
        let remove_first = before.is_present();
        let Some((kind, marker)) = self.job_kind(after, &path).await? else {
            return Ok(());
        };
        jobs.push(WriteJob {
            path: rel,
            disk,
            kind,
            marker,
            remove_first,
        });
        Ok(())
    }

    /// What to write for a materialized value, and the marker length of a conflict. `None` for a
    /// value that is not written.
    async fn job_kind(
        &self,
        after: MaterializedTreeValue,
        path: &RepoPathBuf,
    ) -> Result<Option<(JobKind, Option<u32>)>, CheckoutError> {
        Ok(Some(match after {
            MaterializedTreeValue::File(mut file) => {
                let held = crate::spool::hold(&mut file.reader, &self.state_path)
                    .await
                    .map_err(|e| co_err("Failed to read file contents", e))?;
                let exec = file.executable;
                let kind = match held {
                    Held::Mem(data) => JobKind::File { data, exec },
                    Held::File(file, _) => JobKind::Spooled { file, exec },
                };
                (kind, None)
            }
            MaterializedTreeValue::Symlink { id: _, target } => (JobKind::Symlink(target), None),
            MaterializedTreeValue::FileConflict(file) => {
                let len = choose_materialized_conflict_marker_len(&file.contents);
                let options = ConflictMaterializeOptions {
                    marker_style: self.marker_style,
                    marker_len: Some(len),
                    merge: self.store.merge_options().clone(),
                };
                let bytes =
                    materialize_merge_result_to_bytes(&file.contents, &file.labels, &options);
                let kind = JobKind::File {
                    data: bytes.to_vec(),
                    exec: file.executable.unwrap_or(false),
                };
                (kind, Some(len.try_into().unwrap_or(u32::MAX)))
            }
            MaterializedTreeValue::OtherConflict { id, labels } => (
                JobKind::File {
                    data: id.describe(&labels).into_bytes(),
                    exec: false,
                },
                None,
            ),
            MaterializedTreeValue::Tree(_) => {
                panic!("unexpected tree entry in diff at {path:?}")
            }
            _ => return Ok(None),
        }))
    }
}

type DiffEntry = (RepoPathBuf, MergedTreeValue, MergedTreeValue);

fn refuses_checkout(path: &RepoPath) -> bool {
    path.components().any(|c| {
        let n = c.as_internal_str();
        n.eq_ignore_ascii_case(".git") || n.eq_ignore_ascii_case(".jj")
    }) || path
        .components()
        .next()
        .is_some_and(|c| crate::stores::is_reserved_root(c.as_internal_str()))
}

#[cfg(test)]
#[test]
fn a_checkout_refuses_the_legacy_marker_names_and_not_the_same_names_below_the_root() {
    let refused = |p: &str| refuses_checkout(RepoPath::from_internal_string(p).unwrap());
    assert!(refused(".jj-unsynced") && refused(".jj-unsynced.new/x") && refused("a/.JJ/x"));
    assert!(!refused("src/.jj-unsynced") && !refused("fixtures/.jj-unsynced.new/data"));
}

/// The paths that differ between `old` and `new`, with their values. A path in `.git` or `.jj`
/// is refused.
async fn diff_entries(old: &MergedTree, new: &MergedTree) -> Result<Vec<DiffEntry>, CheckoutError> {
    let mut entries = vec![];
    let mut diff = old.diff_for_file_system(new, &EverythingMatcher);
    while let Some(TreeDiffEntry { path, values }) = diff.next().await {
        let d = values?;
        if refuses_checkout(&path) {
            return Err(co_err(
                format!(
                    "Refusing to check out reserved path {}",
                    path.as_internal_file_string()
                ),
                "reserved path component",
            ));
        }
        entries.push((path, d.before, d.after));
    }
    Ok(entries)
}

/// The blobs that the files of a window will read.
fn window_blobs(window: &[DiffEntry]) -> Vec<gix::ObjectId> {
    window
        .iter()
        .flat_map(|(_, _, after)| after.iter().flatten())
        .filter_map(|v| match v {
            TreeValue::File { id, .. } => Some(gix::ObjectId::from_bytes_or_panic(id.as_bytes())),
            _ => None,
        })
        .collect()
}

/// What a checkout has settled so far.
#[derive(Default)]
struct Plan {
    stats: CheckoutStats,
    made_dirs: std::collections::HashSet<PathBuf>,
    markers: Vec<(String, Option<u32>)>,
    skipped: Vec<String>,
}

impl Plan {
    /// Unlinks the file of a removed path. Returns false when an untracked directory sits there
    /// and the path is skipped.
    fn remove_file(&mut self, disk: &Path, rel: &str) -> Result<bool, CheckoutError> {
        match fs::symlink_metadata(disk) {
            Ok(md) if md.is_dir() => {
                self.stats.skipped_files += 1;
                self.skipped.push(rel.to_owned());
                return Ok(false);
            }
            Ok(_) => fs::remove_file(disk)
                .map_err(|e| co_err(format!("Failed to remove {}", disk.display()), e))?,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(co_err(format!("Failed to stat {}", disk.display()), e)),
        }
        Ok(true)
    }

    /// Removes the directories that a removed path left empty, up to the mount.
    fn remove_empty_parents(&mut self, disk: &Path, mount: &Path) {
        let mut dir = disk.parent();
        while let Some(d) = dir {
            if d == mount || fs::remove_dir(d).is_err() {
                break;
            }
            self.made_dirs.remove(d);
            dir = d.parent();
        }
    }

    /// Makes the parent directories of `disk`. Returns false when a file blocks the way and the
    /// path is skipped.
    fn make_parents(
        &mut self,
        disk: &Path,
        mount: &Path,
        rel: &str,
    ) -> Result<bool, CheckoutError> {
        let parent = disk.parent().unwrap().to_owned();
        if self.made_dirs.contains(&parent) {
            return Ok(true);
        }
        let mut cur = mount.to_owned();
        for comp in parent.strip_prefix(mount).unwrap().components() {
            cur.push(comp);
            match fs::symlink_metadata(&cur) {
                Ok(md) if md.is_dir() => {}
                Ok(_) => {
                    self.stats.skipped_files += 1;
                    self.skipped.push(rel.to_owned());
                    return Ok(false);
                }
                Err(e) if e.kind() == io::ErrorKind::NotFound => fs::create_dir(&cur)
                    .map_err(|e| co_err(format!("Failed to create {}", cur.display()), e))?,
                Err(e) => return Err(co_err(format!("Failed to stat {}", cur.display()), e)),
            }
        }
        self.made_dirs.insert(parent);
        Ok(true)
    }

    fn finish_jobs(
        &mut self,
        jobs: Vec<WriteJob>,
        results: Vec<io::Result<bool>>,
    ) -> Result<(), CheckoutError> {
        for (job, res) in jobs.into_iter().zip(results) {
            match res {
                Ok(true) => self.markers.push((job.path, job.marker)),
                Ok(false) => {
                    self.stats.skipped_files += 1;
                    self.skipped.push(job.path);
                }
                Err(e) => {
                    return Err(co_err(format!("Failed to write {}", job.disk.display()), e));
                }
            }
        }
        Ok(())
    }
}

enum JobKind {
    File {
        data: Vec<u8>,
        exec: bool,
    },
    /// A file over 16 MiB, held in a temporary file so that no step holds it.
    Spooled {
        file: fs::File,
        exec: bool,
    },
    Symlink(String),
}

struct WriteJob {
    path: String,
    disk: PathBuf,
    kind: JobKind,
    marker: Option<u32>,
    remove_first: bool,
}

/// Creates the file or symlink; `Ok(false)` if something already exists there (the path is skipped).
fn write_one(job: &WriteJob) -> io::Result<bool> {
    if job.remove_first {
        match fs::remove_file(&job.disk) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => {
                // an untracked directory sits where a tracked file was
                if fs::symlink_metadata(&job.disk).is_ok_and(|m| m.is_dir()) {
                    return Ok(false);
                }
                return Err(e);
            }
        }
    }
    let attempt = || -> io::Result<bool> {
        match &job.kind {
            JobKind::File { .. } | JobKind::Spooled { .. } => {
                let (exec, held) = match &job.kind {
                    JobKind::File { data, exec } => (exec, Ok(data)),
                    JobKind::Spooled { file, exec } => (exec, Err(file)),
                    JobKind::Symlink(_) => unreachable!(),
                };
                let mut f = match fs::OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .mode(if *exec { 0o777 } else { 0o666 })
                    .open(&job.disk)
                {
                    Ok(f) => f,
                    Err(e) if e.kind() == io::ErrorKind::AlreadyExists => return Ok(false),
                    Err(e) => return Err(e),
                };
                match held {
                    Ok(data) => f.write_all(data)?,
                    Err(mut file) => {
                        file.seek(io::SeekFrom::Start(0))?;
                        io::copy(&mut file, &mut f)?;
                    }
                }
                if *exec {
                    f.set_permissions(fs::Permissions::from_mode(0o755))?;
                }
                drop(f);
                unlisted_side_file(&job.disk)?;
                Ok(true)
            }
            JobKind::Symlink(target) => match std::os::unix::fs::symlink(target, &job.disk) {
                Ok(()) => Ok(true),
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => Ok(false),
                Err(e) => Err(e),
            },
        }
    };
    match attempt() {
        // an empty parent was cleaned up after the job was queued
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            if let Some(parent) = job.disk.parent() {
                fs::create_dir_all(parent)?;
            }
            attempt()
        }
        other => other,
    }
}

/// The macOS NFS mount keeps a `._` name that its base tree lacks out of every listing, so a tracked file written
/// there would vanish from the next snapshot.
fn unlisted_side_file(disk: &Path) -> io::Result<()> {
    let (Some(parent), Some(name)) = (disk.parent(), disk.file_name()) else {
        return Ok(());
    };
    if !name.as_encoded_bytes().starts_with(b"._") {
        return Ok(());
    }
    if fs::read_dir(parent)?.any(|e| e.is_ok_and(|e| e.file_name() == name)) {
        return Ok(());
    }
    let _ = fs::remove_file(disk);
    Err(io::Error::other(format!(
        "{}: the mount keeps a ._ file that its base commit lacks out of the working copy; mount a commit that tracks it",
        disk.display()
    )))
}

fn run_write_jobs(jobs: &[WriteJob], workers: usize) -> Vec<io::Result<bool>> {
    let n = jobs.len();
    if n < 8 {
        return jobs.iter().map(write_one).collect();
    }
    let out: std::sync::Mutex<Vec<Option<io::Result<bool>>>> =
        std::sync::Mutex::new((0..n).map(|_| None).collect());
    let next = std::sync::atomic::AtomicUsize::new(0);
    let work = || {
        loop {
            let i = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            if i >= n {
                break;
            }
            let r = write_one(&jobs[i]);
            out.lock().unwrap()[i] = Some(r);
        }
    };
    std::thread::scope(|s| {
        for _ in 0..workers.min(n) {
            s.spawn(work);
        }
    });
    out.into_inner()
        .unwrap()
        .into_iter()
        .map(|r| r.unwrap())
        .collect()
}

trait ResolvedOrAbsent {
    fn is_resolved_or_absent(&self) -> bool;
}

impl ResolvedOrAbsent for MergedTreeValue {
    fn is_resolved_or_absent(&self) -> bool {
        self.is_resolved()
    }
}

/// The plain tree of the files that a checkout of `tree` writes, with each conflict materialized
/// with markers as `update` writes it.
pub async fn materialized_tree(
    store: &Arc<Store>,
    tree: &MergedTree,
    settings: &UserSettings,
) -> Result<TreeId, Box<dyn std::error::Error + Send + Sync>> {
    if let Some(id) = tree.tree_ids().as_resolved() {
        return Ok(id.clone());
    }
    let marker_style = TreeStateSettings::try_from_user_settings(settings)?.conflict_marker_style;
    let mut builder = MergedTreeBuilder::new(tree.clone());
    let mut conflicts = tree.conflicts();
    while let Some((path, value)) = conflicts.next().await {
        let value = value?;
        crate::backend::refuse_large_conflict(store, &path, &value)?;
        let (data, executable) =
            match materialize_tree_value(store, &path, value, tree.labels()).await? {
                MaterializedTreeValue::FileConflict(file) => {
                    let len = choose_materialized_conflict_marker_len(&file.contents);
                    let options = ConflictMaterializeOptions {
                        marker_style,
                        marker_len: Some(len),
                        merge: store.merge_options().clone(),
                    };
                    let bytes =
                        materialize_merge_result_to_bytes(&file.contents, &file.labels, &options);
                    (bytes.to_vec(), file.executable.unwrap_or(false))
                }
                MaterializedTreeValue::OtherConflict { id, labels } => {
                    (id.describe(&labels).into_bytes(), false)
                }
                _ => continue,
            };
        let id = store.write_file(&path, &mut data.as_slice()).await?;
        builder.set_or_remove(
            path,
            Some(TreeValue::File {
                id,
                executable,
                copy_id: CopyId::placeholder(),
            }),
        );
    }
    let written = builder.write_tree().await?;
    let id = written
        .tree_ids()
        .as_resolved()
        .ok_or("the materialized tree still has a conflict")?
        .clone();
    Ok(id)
}

/// The marker length of each conflicted file that a checkout of `tree` writes. It depends on the
/// contents only, not on the marker style.
pub async fn conflict_markers(
    store: &Arc<Store>,
    tree: &MergedTree,
) -> Result<BTreeMap<String, u32>, Box<dyn std::error::Error + Send + Sync>> {
    let mut markers = BTreeMap::new();
    let mut conflicts = tree.conflicts();
    while let Some((path, value)) = conflicts.next().await {
        let value = value?;
        crate::backend::refuse_large_conflict(store, &path, &value)?;
        if let MaterializedTreeValue::FileConflict(file) =
            materialize_tree_value(store, &path, value, tree.labels()).await?
        {
            let len = choose_materialized_conflict_marker_len(&file.contents);
            markers.insert(
                path.as_internal_file_string().to_owned(),
                len.try_into().unwrap_or(u32::MAX),
            );
        }
    }
    Ok(markers)
}
