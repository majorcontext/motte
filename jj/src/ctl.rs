//! Client for the `motte-vfsd` control socket (one JSON object per line) and the object-store
//! abstraction the native backend writes git objects through.

mod upload;
mod wire;

use std::collections::HashSet;
use std::fmt::Debug;
use std::fs::File;
use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as B64;
use gix::objs::Kind;
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::Value;

pub use wire::{
    Code, MAX_BLOB_CHUNK, MAX_LARGE_OBJECT_BYTES, MAX_OBJECT_BYTES, OpHeadsReply, Request,
    WireObject,
};

pub const HASH_KIND: gix::hash::Kind = gix::hash::Kind::Sha1;

/// The file in the store directory of a repo that names the control socket.
pub const SOCK_FILE: &str = "ctl_sock";

pub const WORKSPACE_FILE: &str = "workspace";

pub const IDENTITY_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(2);

/// The control socket of the workspace whose store directory is `store_dir`: the path in the file
/// `ctl_sock` of the directory, else `MOTTE_VFS_SOCK`. When the file `workspace` names the
/// workspace, a socket is used only if it answers `whoami` with that name; a pod may set the
/// variable to the socket of another workspace.
pub fn socket_path(
    ctx: &Arc<crate::context::CommandContext>,
    store_dir: &Path,
) -> std::io::Result<PathBuf> {
    if let Some(known) = ctx.sockets.lock().unwrap().get(store_dir) {
        return Ok(known.clone());
    }
    let found = resolve_socket(ctx, store_dir)?;
    Ok(ctx
        .sockets
        .lock()
        .unwrap()
        .entry(store_dir.to_owned())
        .or_insert(found)
        .clone())
}

fn resolve_socket(
    ctx: &Arc<crate::context::CommandContext>,
    store_dir: &Path,
) -> std::io::Result<PathBuf> {
    let mut candidates: Vec<PathBuf> = Vec::new();
    if let Ok(named) = std::fs::read(store_dir.join(SOCK_FILE)) {
        candidates.push(String::from_utf8_lossy(&named).into_owned().into());
    }
    if let Some(sock) = std::env::var_os("MOTTE_VFS_SOCK") {
        let sock = PathBuf::from(sock);
        if !candidates.contains(&sock) {
            candidates.push(sock);
        }
    }
    let want = match std::fs::read_to_string(store_dir.join(WORKSPACE_FILE)) {
        Ok(s) => Some(s.trim().to_owned()).filter(|s| !s.is_empty()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => return Err(e),
    };
    match want {
        Some(want) => candidates
            .into_iter()
            .find(|c| probe_candidate(ctx, c, &want))
            .ok_or_else(|| {
                std::io::Error::other(format!("no control socket serves the workspace {want}"))
            }),
        None => candidates
            .iter()
            .find(|c| {
                if crate::keep::enabled() {
                    connect_by(c, std::time::Instant::now() + IDENTITY_TIMEOUT).is_ok()
                } else {
                    UnixStream::connect(c).is_ok()
                }
            })
            .or(candidates.first())
            .cloned()
            .ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::NotFound,
                    "no ctl_sock file and MOTTE_VFS_SOCK is unset",
                )
            }),
    }
}

fn sockaddr_of(path: &Path) -> std::io::Result<libc::sockaddr_un> {
    use std::os::unix::ffi::OsStrExt;
    let bytes = path.as_os_str().as_bytes();
    let mut addr: libc::sockaddr_un = unsafe { std::mem::zeroed() };
    if bytes.len() >= addr.sun_path.len() || bytes.contains(&0) {
        return Err(std::io::ErrorKind::InvalidInput.into());
    }
    addr.sun_family = libc::AF_UNIX as _;
    for (to, from) in addr.sun_path.iter_mut().zip(bytes) {
        *to = *from as _;
    }
    Ok(addr)
}

fn connect_by(path: &Path, deadline: std::time::Instant) -> std::io::Result<UnixStream> {
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
    use std::time::Instant;
    let timed_out = || std::io::Error::from(std::io::ErrorKind::TimedOut);
    let addr = sockaddr_of(path)?;
    let fd = unsafe { libc::socket(libc::AF_UNIX, libc::SOCK_STREAM, 0) };
    if fd < 0 {
        return Err(std::io::Error::last_os_error());
    }
    let owned = unsafe { OwnedFd::from_raw_fd(fd) };
    let raw = owned.as_raw_fd();
    let flagged = unsafe {
        libc::fcntl(raw, libc::F_SETFD, libc::FD_CLOEXEC) == 0
            && libc::fcntl(raw, libc::F_SETFL, libc::O_NONBLOCK) == 0
    };
    if !flagged {
        return Err(std::io::Error::last_os_error());
    }
    let wait = |events: libc::c_short, cap_ms: u128| -> std::io::Result<libc::c_short> {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(timed_out());
        }
        let mut pfd = libc::pollfd {
            fd: raw,
            events,
            revents: 0,
        };
        let ms = left.as_millis().clamp(1, cap_ms) as libc::c_int;
        unsafe { libc::poll(&mut pfd, 1, ms) };
        Ok(pfd.revents)
    };
    loop {
        let rc = unsafe {
            libc::connect(
                raw,
                (&raw const addr).cast(),
                std::mem::size_of::<libc::sockaddr_un>() as libc::socklen_t,
            )
        };
        if rc == 0 {
            break;
        }
        let err = std::io::Error::last_os_error();
        match err.raw_os_error() {
            Some(libc::EINTR) => {}
            Some(libc::EINPROGRESS) => {
                while wait(libc::POLLOUT, 50)? == 0 {}
                let mut code: libc::c_int = 0;
                let mut len = std::mem::size_of::<libc::c_int>() as libc::socklen_t;
                unsafe {
                    libc::getsockopt(
                        raw,
                        libc::SOL_SOCKET,
                        libc::SO_ERROR,
                        (&raw mut code).cast(),
                        &mut len,
                    )
                };
                if code == 0 {
                    break;
                }
                return Err(std::io::Error::from_raw_os_error(code));
            }
            Some(libc::EAGAIN) => {
                wait(0, 2)?;
            }
            _ => return Err(err),
        }
    }
    let stream = UnixStream::from(owned);
    stream.set_nonblocking(false)?;
    Ok(stream)
}

fn probe_candidate(ctx: &Arc<crate::context::CommandContext>, path: &Path, want: &str) -> bool {
    if !crate::keep::enabled() {
        let probe = CtlClient::speculative_in(ctx.clone(), path, IDENTITY_TIMEOUT);
        let chosen = probe.whoami().ok().flatten().as_deref() == Some(want);
        if chosen {
            probe.hand_over();
        }
        return chosen;
    }
    let client = CtlClient::build(ctx.clone(), path.to_owned());
    let Ok((conn, who)) = client.identified() else {
        return false;
    };
    let served = match &who {
        Who::Named { workspace, .. } => Some(workspace.as_str()),
        Who::Legacy { workspace } => workspace.as_deref(),
    };
    if served != Some(want) || client.admit(&who, Some(want)).is_err() {
        return false;
    }
    ctx.probes.lock().unwrap().insert(path.to_owned(), conn);
    true
}

impl From<crate::context::NoContext> for StoreError {
    fn from(e: crate::context::NoContext) -> Self {
        Self::Local(e.to_string())
    }
}

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("object {0} not found")]
    NotFound(String),
    #[error("control socket {path}: {source}")]
    Io {
        path: String,
        #[source]
        source: std::io::Error,
    },
    /// The answer to a request that must not be sent twice never came, so the request may have
    /// taken effect.
    #[error("control socket {path}: no answer to a request that may have taken effect: {source}")]
    AnswerLost {
        path: String,
        #[source]
        source: std::io::Error,
    },
    #[error("daemon error {}: {message}", .code.as_str())]
    Daemon {
        code: Code,
        message: String,
        /// The answer carried a wire code, and the code was not read from its text.
        coded: bool,
    },
    /// A failure on the side of the shim, such as an unreadable local file.
    #[error("{0}")]
    Local(String),
    #[error("bad daemon response: {0}")]
    Protocol(String),
}

impl StoreError {
    /// The code of an error answer of the daemon.
    pub fn code(&self) -> Option<&Code> {
        match self {
            Self::Daemon { code, .. } => Some(code),
            _ => None,
        }
    }

    pub fn is(&self, code: &Code) -> bool {
        self.code() == Some(code)
    }
}

pub type StoreResult<T> = Result<T, StoreError>;

/// One ref of the native repo of the workspace. `generation` is never reused.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct RefInfo {
    pub name: String,
    pub commit: String,
    pub generation: i64,
}

/// What a read of one ref found. `home` names the server that owns the refs of the repo, when that
/// is not the server of the workspace.
#[derive(Debug)]
pub struct RefFound {
    pub stored: Option<RefInfo>,
    pub home: Option<String>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum RefSwap {
    /// The new ref, or `None` after a delete.
    Swapped(Option<RefInfo>),
    /// The stored generation differed; carries the stored ref, `None` when there is none.
    Conflict(Option<RefInfo>),
}

/// Tree objects with their names, root first.
pub type TreeObjects = Vec<(gix::ObjectId, Vec<u8>)>;

/// Raw git object storage (payloads without the `<type> <len>\0` header).
pub trait ObjectStore: Send + Sync + Debug {
    fn command_context(&self) -> Option<Arc<crate::context::CommandContext>> {
        None
    }
    fn get(&self, id: &gix::ObjectId) -> StoreResult<(Kind, Vec<u8>)>;
    /// Reads blobs together. A blob over `max_size`, and a blob that the store refuses as too
    /// large, is `None`, and an object of another kind fails the call.
    fn get_many_blobs(
        &self,
        ids: &[gix::ObjectId],
        max_size: u64,
    ) -> StoreResult<Vec<Option<Vec<u8>>>> {
        ids.iter()
            .map(|id| match self.get(id) {
                Ok((Kind::Blob, data)) if data.len() as u64 > max_size => Ok(None),
                Ok((Kind::Blob, data)) => Ok(Some(data)),
                Ok((kind, _)) => Err(StoreError::Protocol(format!(
                    "{id} is a {kind}, not a blob"
                ))),
                Err(e) if e.is(&Code::ObjectTooLarge) => Ok(None),
                Err(e) => Err(e),
            })
            .collect()
    }
    fn put(&self, kind: Kind, data: &[u8]) -> StoreResult<gix::ObjectId>;
    /// Hands an object over to be stored before the next `flush_deferred`; the default stores it now.
    fn put_deferred(&self, kind: Kind, data: &[u8]) -> StoreResult<gix::ObjectId> {
        self.put(kind, data)
    }
    /// Stores the objects that `put_deferred` took.
    fn flush_deferred(&self) -> StoreResult<()> {
        Ok(())
    }
    /// Reads the commit `id` and its ancestors in one round trip, breadth first, at most `limit`
    /// commits. The daemon keeps them, so a `get` of one of them is local. A daemon without the op
    /// answers `None`; it may also answer fewer commits than the history holds.
    fn walk(&self, _id: &gix::ObjectId, _limit: usize) -> StoreResult<Option<Vec<Vec<u8>>>> {
        Ok(None)
    }
    /// A store of its own connections whose reads fail after `timeout`, for a read that only
    /// speeds a command up. A store that cannot bound a read answers `None`.
    fn bounded(&self, _timeout: std::time::Duration) -> Option<Arc<dyn ObjectStore>> {
        None
    }
    /// Reads the tree `id` and the trees below it in one round trip, breadth first, at most
    /// `max_size` bytes of tree objects (the root is always answered). A daemon without the op
    /// answers `None`; it may answer fewer trees than the tree holds.
    fn trees(&self, _id: &gix::ObjectId, _max_size: u64) -> StoreResult<Option<TreeObjects>> {
        Ok(None)
    }
    /// Reads up to `len` bytes of the blob from `offset`, and the size of the blob. A blob over
    /// 16 MiB reads only this way. A store without the op fails with `unknown_op`.
    fn read_blob(
        &self,
        _id: &gix::ObjectId,
        _offset: u64,
        _len: u64,
    ) -> StoreResult<(u64, Vec<u8>)> {
        Err(StoreError::Daemon {
            code: Code::UnknownOp,
            message: "the store has no readblob".into(),
            coded: true,
        })
    }
    /// Stores the whole file `src` of `size` bytes as a blob, in chunks, so that no step holds the
    /// blob. Only a blob over 16 MiB needs this; a store without the ops refuses it.
    fn put_blob_file(&self, size: u64, _src: &mut File) -> StoreResult<gix::ObjectId> {
        Err(too_large(size as usize))
    }
    /// Stores several objects; a daemon that supports it takes them in one round trip.
    fn put_many(&self, objects: &[(Kind, &[u8])]) -> StoreResult<Vec<gix::ObjectId>> {
        objects.iter().map(|(k, d)| self.put(*k, d)).collect()
    }
}

/// The objects that `put_deferred` holds for a daemon socket until `flush_deferred` sends them in
/// one request. A snapshot writes its blobs, trees and commit this way, and the op store flushes
/// before it writes the operation, so no local operation names an object that the daemon lacks.
///
/// The completion steps that `after_flush` registers live in the same value as the objects, and a
/// flush takes both under one lock. A step therefore runs only after the send of the batch that
/// holds the objects it was registered after, whichever thread buffers more objects meanwhile. A
/// failed send puts the objects and the steps back. One flush at a time for the command: a flush
/// that finds nothing to send must not run a step while another flush still uploads its objects.
pub(crate) type Held = Vec<(gix::ObjectId, Kind, Vec<u8>)>;
type Step = Box<dyn FnOnce() + Send>;

#[derive(Default)]
pub(crate) struct Batch {
    held: Held,
    steps: Vec<Step>,
    /// The objects that a flush has taken and the daemon may not hold yet. They stay readable, and
    /// the same lock covers both sets, so no read sees them in neither.
    sending: Option<Arc<Held>>,
}

#[derive(Default)]
pub(crate) struct Background {
    pending: usize,
    failed: Option<StoreError>,
}

/// Starts `flush_deferred` for the socket on its own thread, so that the caller goes on while the
/// objects go up. Whoever swaps the op heads or ends the command calls `join_background`.
pub fn flush_in_background(ctx: &Arc<crate::context::CommandContext>, path: PathBuf) {
    let ctx = ctx.clone();
    ctx.background.lock().unwrap().pending += 1;
    std::thread::spawn(crate::context::bound_with(Some(ctx.clone()), move || {
        let done = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            CtlClient::new_in(ctx.clone(), path).flush_deferred()
        }))
        .unwrap_or_else(|_| Err(StoreError::Local("an object flush panicked".into())));
        let mut state = ctx.background.lock().unwrap();
        state.pending -= 1;
        if let Err(e) = done {
            state.failed.get_or_insert(e);
        }
        ctx.background_idle.notify_all();
    }));
}

fn unfinished(ctx: &crate::context::CommandContext) -> StoreError {
    ctx.abandoned
        .store(true, std::sync::atomic::Ordering::SeqCst);
    StoreError::Local("the object flush did not finish in time".into())
}

/// Waits at most `timeout` until no flush that `flush_in_background` started is running, and
/// returns the first failure of those since the last call. A flush that is still running stays
/// visible to every later caller.
pub fn join_background(
    ctx: &crate::context::CommandContext,
    timeout: std::time::Duration,
) -> StoreResult<()> {
    let deadline = std::time::Instant::now() + timeout;
    let mut state = ctx.background.lock().unwrap();
    while state.pending > 0 {
        let left = deadline.saturating_duration_since(std::time::Instant::now());
        if left.is_zero() {
            let late = unfinished(ctx);
            return Err(state.failed.take().unwrap_or(late));
        }
        state = ctx.background_idle.wait_timeout(state, left).unwrap().0;
    }
    state.failed.take().map_or(Ok(()), Err)
}

/// Drops what every socket defers, unsent. Only a caller that never lets a stored object name one
/// of them may call it.
pub fn discard_deferred(ctx: &crate::context::CommandContext) {
    let left = std::mem::take(&mut *ctx.deferred.lock().unwrap());
    drop(left);
}

/// The wait of the end of a command for the flushes that it started.
const END_WAIT: std::time::Duration = std::time::Duration::from_secs(10);

/// Sends what every socket still defers. A command runs it when it ends, so that no object that it
/// wrote is lost with the command when it wrote no operation, which is what sends them otherwise.
/// A failure to send is then a warning, because the command has already reported its outcome.
///
/// The failure fails the command when it wrote an operation that no swap stored, because the
/// operation may name the objects; the caller discards such operations. That is so for a flush
/// that ran in the background and for the last send, which is the first one when the small commit
/// is on. The last send has no time limit.
///
/// `END_WAIT` bounds the wait for what the command started before its end. A flush that is still
/// running after it holds the one flush lock, so no flush of the end runs then.
pub fn flush_all_deferred(ctx: &Arc<crate::context::CommandContext>) -> StoreResult<()> {
    let deadline = std::time::Instant::now() + END_WAIT;
    let (idle, uploaded) = ctx.uploads.drain(END_WAIT);
    let ended = if idle { Ok(()) } else { Err(unfinished(ctx)) };
    let left = deadline.saturating_duration_since(std::time::Instant::now());
    let flushed = join_background(ctx, left);
    uploaded.and(flushed).and(ended)?;
    let paths: Vec<PathBuf> = ctx.deferred.lock().unwrap().keys().cloned().collect();
    for path in paths {
        if let Err(e) = CtlClient::new_in(ctx.clone(), &path).flush_deferred() {
            if crate::stores::has_unswapped(ctx) {
                return Err(e);
            }
            eprintln!("warning: cannot store the objects that this command wrote: {e}");
        }
    }
    Ok(())
}

/// The most bytes and objects that one socket defers; past it they start to go up (see `uploads`).
const DEFER_BYTES: usize = 4 << 20;
const DEFER_OBJECTS: usize = 1024;

const SMALL_ITEMS: usize = 128;
const SMALL_BYTES: usize = 256 << 10;

pub fn small_over_bounds(ops: &[(&'static str, String, Vec<u8>)]) -> bool {
    ops.len() > SMALL_ITEMS || ops.iter().map(|(_, _, d)| d.len()).sum::<usize>() > SMALL_BYTES
}

/// Checks that a walk answered the commit `start` first and then only commits that an earlier commit names as a
/// parent, which is what a breadth-first walk of its ancestry answers.
fn check_ancestry(start: &gix::ObjectId, commits: &[Vec<u8>]) -> StoreResult<()> {
    let wrong = |what: &str| StoreError::Protocol(format!("daemon sent a wrong walk: {what}"));
    let mut expected: HashSet<gix::ObjectId> = HashSet::from([*start]);
    let mut returned: HashSet<gix::ObjectId> = HashSet::new();
    for (i, raw) in commits.iter().enumerate() {
        let id = hash_object(Kind::Commit, raw);
        if !returned.insert(id) {
            return Err(wrong(&format!("commit {id} is answered twice")));
        }
        if !expected.contains(&id) || (i == 0 && id != *start) {
            return Err(wrong(&format!("commit {id} is not an ancestor of {start}")));
        }
        let commit = gix::objs::CommitRef::from_bytes(raw, HASH_KIND)
            .map_err(|e| wrong(&format!("commit {id}: {e}")))?;
        expected.extend(commit.parents());
    }
    if commits.is_empty() {
        return Err(wrong("no commits"));
    }
    Ok(())
}

pub fn hash_object(kind: Kind, data: &[u8]) -> gix::ObjectId {
    gix::objs::compute_hash(HASH_KIND, kind, data).expect("sha1 hashing cannot fail")
}

fn kind_name(kind: Kind) -> &'static str {
    match kind {
        Kind::Blob => "blob",
        Kind::Tree => "tree",
        Kind::Commit => "commit",
        Kind::Tag => "tag",
    }
}

fn parse_kind(s: &str) -> StoreResult<Kind> {
    Ok(match s {
        "blob" => Kind::Blob,
        "tree" => Kind::Tree,
        "commit" => Kind::Commit,
        "tag" => Kind::Tag,
        other => return Err(StoreError::Protocol(format!("object type {other:?}"))),
    })
}

fn too_large(len: usize) -> StoreError {
    StoreError::Local(format!(
        "an object of {len} bytes passes the limit of {MAX_OBJECT_BYTES} bytes (16 MiB)"
    ))
}

fn decode(data: &str) -> StoreResult<Vec<u8>> {
    B64.decode(data)
        .map_err(|e| StoreError::Protocol(e.to_string()))
}

pub(crate) struct Conn {
    w: UnixStream,
    r: BufReader<UnixStream>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Daemon {
    Instance(crate::keep::Instance),
    Legacy,
    Unverified,
}

#[derive(Clone, Debug)]
pub(crate) struct Binding {
    daemon: Daemon,
    workspace: Option<Arc<str>>,
}

enum Who {
    Named {
        workspace: String,
        instance: crate::keep::Instance,
        epoch: u64,
    },
    Legacy {
        workspace: Option<String>,
    },
}

const WHO_LINE_LIMIT: usize = 4096;
const INSTANCE_LIMIT: usize = 64;

#[derive(Debug)]
struct Identity {
    workspace: Option<String>,
}

impl std::fmt::Debug for Conn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Conn")
    }
}

/// The class of a failure of the store, normalized: the wire code of the daemon, or the code that
/// the client read from the text of an answer that carried none.
pub fn error_class(e: &StoreError) -> &'static str {
    match e {
        StoreError::Daemon { code, .. } => match code {
            Code::InvalidRequest => "invalid_request",
            Code::UnknownOp => "unknown_op",
            Code::LineTooLong => "line_too_long",
            Code::StoreUnavailable => "store_unavailable",
            Code::InternalError => "internal_error",
            Code::ObjectTooLarge => "vcs_object_too_large",
            Code::NotFound => "vcs_not_found",
            Code::GenerationConflict => "vcs_generation_conflict",
            Code::ClaimLost => "vcs_claim_lost",
            Code::Other(_) => "other",
        },
        StoreError::NotFound(_) => "vcs_not_found",
        StoreError::Io { .. } => "io",
        StoreError::AnswerLost { .. } => "answer_lost",
        StoreError::Local(_) => "local",
        StoreError::Protocol(_) => "protocol",
    }
}

/// The class of the first failure of the store in the chain of causes of an error.
pub fn class_of_chain(err: &(dyn std::error::Error + 'static)) -> Option<&'static str> {
    let mut cur = Some(err);
    while let Some(e) = cur {
        if let Some(store) = e.downcast_ref::<StoreError>() {
            return Some(error_class(store));
        }
        cur = e.source();
    }
    None
}

/// The name of the operation that an encoded request carries, for the blocking step of its call.
fn op_name(line: &[u8]) -> &str {
    const KEY: &[u8] = b"\"op\":\"";
    let head = &line[..line.len().min(48)];
    let Some(at) = head.windows(KEY.len()).position(|w| w == KEY) else {
        return "";
    };
    let rest = &head[at + KEY.len()..];
    let end = rest
        .iter()
        .position(|b| !b.is_ascii_alphanumeric() && *b != b'_')
        .unwrap_or(rest.len());
    std::str::from_utf8(&rest[..end]).unwrap_or("")
}

struct Ended {
    _done: std::sync::mpsc::Sender<()>,
}

/// Shuts the socket down at `until` unless the returned guard drops first, so that a daemon that
/// answers a byte at a time cannot hold the exchange past its deadline.
fn end_at(sock: &UnixStream, until: std::time::Instant) -> std::io::Result<Ended> {
    let (tx, rx) = std::sync::mpsc::channel::<()>();
    let sock = sock.try_clone()?;
    std::thread::Builder::new().spawn(move || {
        let left = until.saturating_duration_since(std::time::Instant::now());
        if rx.recv_timeout(left) == Err(std::sync::mpsc::RecvTimeoutError::Timeout) {
            let _ = sock.shutdown(std::net::Shutdown::Both);
        }
    })?;
    Ok(Ended { _done: tx })
}

thread_local! {
    static LOCAL_READ: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Whether the last `get` on this thread answered from the command's own held or kept objects,
/// with no request to the daemon.
pub fn take_local_read() -> bool {
    LOCAL_READ.replace(false)
}

/// Client for the daemon control socket.
#[derive(Debug)]
pub struct CtlClient {
    path: PathBuf,
    ctx: Arc<crate::context::CommandContext>,
    idle: Mutex<Vec<Conn>>,
    known: Arc<Mutex<HashSet<gix::ObjectId>>>,
    no_batch: AtomicBool,
    has_sent: std::sync::atomic::AtomicUsize,
    read_timeout: Option<std::time::Duration>,
    quiet: Option<std::time::Instant>,
    identity: std::sync::OnceLock<Identity>,
}

#[derive(Debug, Deserialize)]
pub struct DirtyEntry {
    pub path: String,
    pub kind: String,
    #[serde(default)]
    pub exec: bool,
    #[serde(default)]
    pub opaque: bool,
    #[serde(default, rename = "ctime_ns")]
    pub host_ctime_ns: i64,
}

#[derive(Debug, Deserialize)]
pub struct DirtyReply {
    /// Names the daemon process; a token of another boot id equals no token of this one.
    #[serde(default)]
    pub boot: String,
    #[serde(default)]
    pub base_tree: String,
    /// `<boot>:<fingerprint>` of the upper directory.
    #[serde(default)]
    pub token: String,
    #[serde(default)]
    pub entries: Vec<DirtyEntry>,
    /// True when the daemon found the upper directory under the token that the request named in
    /// `since`; `entries` is then empty and no scan ran.
    #[serde(default)]
    pub unchanged: bool,
    /// The entries that the walk of the daemon counted. A daemon that sends it understands `since`.
    #[serde(default)]
    pub upper_entries: Option<u64>,
}

/// What a client sees from a daemon that does not run in overlay mode.
const NOT_OVERLAY: &str = "the daemon does not run in overlay mode (it has no `token` op, or its `dirty` reply carries no token); this shim needs motte-vfsd with an upper directory";

/// The answer of the `token` op.
#[derive(Debug, Clone, Deserialize)]
pub struct TokenReply {
    #[serde(default)]
    pub boot: String,
    #[serde(default)]
    pub token: String,
    #[serde(default)]
    pub base_tree: String,
}

impl TokenReply {
    /// An unsettled token equals no other token.
    pub fn settled(&self) -> bool {
        token_settled(&self.token)
    }
}

pub fn token_settled(token: &str) -> bool {
    !token.is_empty() && !token.contains(":unsettled.")
}

const GET_BATCH: usize = 64;
const READ_BATCH: usize = 256;
/// The largest blob that the reads of the backend send in a batch, and the largest that a checkout
/// does. A batch holds at most `MAX_OBJECT_BYTES` of blobs, the limit of one answer, so it never
/// splits and no read holds more than one answer of memory; a larger blob is read alone.
pub const READ_BATCH_BLOB: u64 = 64 << 10;
pub const WINDOW_BATCH_BLOB: u64 = 256 << 10;

/// The blobs of at most `max_size` bytes that one batch carries.
pub const fn batch_len(max_size: u64) -> usize {
    if max_size == 0 {
        return READ_BATCH;
    }
    let n = MAX_OBJECT_BYTES / max_size;
    if n > READ_BATCH as u64 {
        READ_BATCH
    } else {
        n as usize
    }
}
pub const HAS_BATCH: usize = 4096;

/// One file whose view content differs from the daemon's base tree. Modes are git modes; an
/// absent side has none.
#[derive(Debug, Deserialize)]
pub struct ChangeEntry {
    pub path: String,
    #[serde(default)]
    pub old_sha: Option<String>,
    #[serde(default)]
    pub old_mode: u32,
    #[serde(default)]
    pub old_size: u64,
    #[serde(default)]
    pub new_sha: Option<String>,
    #[serde(default)]
    pub new_mode: u32,
    #[serde(default)]
    pub size: u64,
}

#[derive(Debug, Deserialize)]
pub struct ChangesReply {
    #[serde(default)]
    pub base_tree: String,
    #[serde(default)]
    pub token: String,
    #[serde(default)]
    pub changes: Vec<ChangeEntry>,
}

impl CtlClient {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self::new_in(crate::context::current(), path)
    }

    pub fn new_in(ctx: Arc<crate::context::CommandContext>, path: impl Into<PathBuf>) -> Self {
        let client = Self::build(ctx, path.into());
        let adopted = client.ctx.probes.lock().unwrap().remove(&client.path);
        if let Some(conn) = adopted {
            let _ = conn.w.set_read_timeout(None);
            let _ = conn.w.set_write_timeout(None);
            client.idle.lock().unwrap().push(conn);
        }
        client
    }

    fn build(ctx: Arc<crate::context::CommandContext>, path: PathBuf) -> Self {
        Self {
            path,
            ctx,
            idle: Mutex::new(Vec::new()),
            known: Arc::default(),
            no_batch: AtomicBool::new(false),
            has_sent: std::sync::atomic::AtomicUsize::new(0),
            read_timeout: None,
            quiet: None,
            identity: std::sync::OnceLock::new(),
        }
    }

    /// A client whose reads of an answer fail after `timeout`, for reads that only speed a
    /// command up: an answer that never comes must not hold a command that does not need it.
    pub fn speculative(path: impl Into<PathBuf>, timeout: std::time::Duration) -> Self {
        Self::speculative_in(crate::context::current(), path, timeout)
    }

    pub fn speculative_in(
        ctx: Arc<crate::context::CommandContext>,
        path: impl Into<PathBuf>,
        timeout: std::time::Duration,
    ) -> Self {
        Self {
            read_timeout: Some(timeout),
            ..Self::build(ctx, path.into())
        }
    }

    pub fn context(&self) -> &Arc<crate::context::CommandContext> {
        &self.ctx
    }

    pub fn has_requests(&self) -> usize {
        self.has_sent.load(Ordering::Relaxed)
    }

    /// A client for one read that only speeds a command up. It dials with a deadline, skips the
    /// identity check, sends once, ends the exchange at the deadline whatever the daemon does,
    /// and has no part in the keep state of the command: a failure of it drops nothing.
    pub fn quiet_peer(&self, timeout: std::time::Duration) -> Self {
        Self {
            quiet: Some(std::time::Instant::now() + timeout),
            ..Self::speculative_in(self.ctx.clone(), self.path.clone(), timeout)
        }
    }

    pub fn speculative_peer(&self, timeout: std::time::Duration) -> Self {
        Self::speculative_in(self.ctx.clone(), self.path.clone(), timeout)
    }

    fn check_open(&self) -> StoreResult<()> {
        if self.ctx.ended.load(Ordering::SeqCst) {
            return Err(StoreError::Local(
                "this client belongs to a command that has ended".into(),
            ));
        }
        Ok(())
    }

    pub(super) fn check_live(&self) -> StoreResult<()> {
        if self.ctx.closed.load(Ordering::SeqCst) {
            return Err(StoreError::Local(
                "this client belongs to a command that has closed".into(),
            ));
        }
        Ok(())
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    fn io_err(&self, source: std::io::Error) -> StoreError {
        StoreError::Io {
            path: self.path.display().to_string(),
            source,
        }
    }

    pub(crate) fn binding(&self) -> Option<Binding> {
        self.ctx.bindings.lock().unwrap().get(&self.path).cloned()
    }

    fn instance(&self) -> Option<crate::keep::Instance> {
        if self.quiet.is_some() || !crate::keep::enabled() {
            return None;
        }
        match self.binding()?.daemon {
            Daemon::Instance(i) => Some(i),
            _ => None,
        }
    }

    fn bound_instance(&self) -> Option<crate::keep::Instance> {
        if crate::keep::enabled()
            && self.binding().is_none()
            && let Ok(conn) = self.connect()
        {
            self.idle.lock().unwrap().push(conn);
        }
        self.instance()
    }

    fn drops(e: &StoreError) -> bool {
        match e {
            StoreError::Local(_) | StoreError::NotFound(_) => false,
            StoreError::Daemon { code, .. } => !matches!(
                code,
                Code::NotFound | Code::UnknownOp | Code::InvalidRequest | Code::GenerationConflict
            ),
            _ => true,
        }
    }

    fn failed(&self, e: &StoreError) {
        if Self::drops(e)
            && let Some(instance) = self.instance()
        {
            crate::keep::drop_instance(&instance);
        }
    }

    fn validated<T>(&self, r: StoreResult<T>) -> StoreResult<T> {
        if let Err(e @ StoreError::Protocol(_)) = &r {
            self.failed(e);
        }
        r
    }

    fn dial(&self) -> StoreResult<Conn> {
        let w = if crate::keep::enabled() {
            self.dial_by(std::time::Instant::now() + self.bound())?
        } else {
            UnixStream::connect(&self.path).map_err(|e| self.io_err(e))?
        };
        self.wrap(w)
    }

    fn bound(&self) -> std::time::Duration {
        self.read_timeout
            .map_or(IDENTITY_TIMEOUT, |t| t.min(IDENTITY_TIMEOUT))
    }

    fn wrap(&self, w: UnixStream) -> StoreResult<Conn> {
        w.set_read_timeout(self.read_timeout)
            .map_err(|e| self.io_err(e))?;
        w.set_write_timeout(self.read_timeout)
            .map_err(|e| self.io_err(e))?;
        let r = w.try_clone().map_err(|e| self.io_err(e))?;
        Ok(Conn {
            w,
            r: BufReader::with_capacity(1 << 20, r),
        })
    }

    fn connect(&self) -> StoreResult<Conn> {
        if let Some(until) = self.quiet {
            self.check_live()?;
            return self.wrap(self.dial_by(until)?);
        }
        if !crate::keep::enabled() {
            return self.dial();
        }
        self.check_live()?;
        let bound = self.binding();
        let checked = bound.as_ref().is_none_or(|b| match b.daemon {
            Daemon::Unverified => false,
            Daemon::Legacy => b.workspace.is_some(),
            Daemon::Instance(_) => true,
        });
        if !checked {
            return self.dial();
        }
        match self.identified() {
            Ok((conn, who)) => self.admit(&who, None).map(|()| conn),
            Err(e) if bound.is_none() => {
                if self.bind(Daemon::Unverified, None).daemon == Daemon::Unverified {
                    self.dial()
                } else {
                    Err(self.handshake_error(e))
                }
            }
            Err(e) => Err(self.handshake_error(e)),
        }
    }

    fn handshake_error(&self, e: StoreError) -> StoreError {
        match e {
            e @ StoreError::Io { .. } => e,
            e => self.io_err(std::io::Error::other(format!(
                "the daemon of the control socket did not answer whoami: {e}"
            ))),
        }
    }

    fn mismatch(&self, what: &str) -> StoreError {
        self.io_err(std::io::Error::other(format!(
            "the daemon of the control socket changed while this command ran: {what}"
        )))
    }

    fn bind(&self, daemon: Daemon, workspace: Option<Arc<str>>) -> Binding {
        self.ctx
            .bindings
            .lock()
            .unwrap()
            .entry(self.path.clone())
            .or_insert(Binding { daemon, workspace })
            .clone()
    }

    /// One deadline covers the dial and the whole reply, so a listener that stalls at any step
    /// cannot hold a command longer than `IDENTITY_TIMEOUT`.
    fn identified(&self) -> StoreResult<(Conn, Who)> {
        self.check_live()?;
        let deadline = std::time::Instant::now() + self.bound();
        let mut conn = self.wrap(self.dial_by(deadline)?)?;
        self.check_live()?;
        let who = self.ask_who(&mut conn, deadline)?;
        let _ = conn.w.set_read_timeout(self.read_timeout);
        let _ = conn.w.set_write_timeout(self.read_timeout);
        Ok((conn, who))
    }

    fn left(&self, deadline: std::time::Instant) -> StoreResult<std::time::Duration> {
        Some(deadline.saturating_duration_since(std::time::Instant::now()))
            .filter(|d| !d.is_zero())
            .ok_or_else(|| self.io_err(std::io::ErrorKind::TimedOut.into()))
    }

    fn dial_by(&self, deadline: std::time::Instant) -> StoreResult<UnixStream> {
        connect_by(&self.path, deadline).map_err(|e| self.io_err(e))
    }

    fn ask_who(&self, conn: &mut Conn, deadline: std::time::Instant) -> StoreResult<Who> {
        #[derive(Deserialize)]
        struct Reply {
            workspace: String,
            #[serde(default)]
            instance: Option<String>,
            #[serde(default)]
            epoch: Option<u64>,
        }
        conn.w
            .set_write_timeout(Some(self.left(deadline)?))
            .map_err(|e| self.io_err(e))?;
        conn.w
            .write_all(&self.encode(&Request::Whoami))
            .map_err(|e| self.io_err(e))?;
        self.ctx.count_request("whoami");
        let mut line = Vec::new();
        loop {
            conn.w
                .set_read_timeout(Some(self.left(deadline)?))
                .map_err(|e| self.io_err(e))?;
            let buf = conn.r.fill_buf().map_err(|e| self.io_err(e))?;
            if buf.is_empty() {
                return Err(self.io_err(std::io::ErrorKind::UnexpectedEof.into()));
            }
            let end = buf.iter().position(|b| *b == b'\n');
            let take = end.map_or(buf.len(), |i| i + 1);
            if line.len() + take > WHO_LINE_LIMIT {
                return Err(StoreError::Protocol("the whoami answer is too long".into()));
            }
            line.extend_from_slice(&buf[..take]);
            conn.r.consume(take);
            if end.is_some() {
                break;
            }
        }
        let v: Value =
            serde_json::from_slice(&line).map_err(|e| StoreError::Protocol(e.to_string()))?;
        match Self::answered(&v) {
            Some(e) if e.is(&Code::UnknownOp) => return Ok(Who::Legacy { workspace: None }),
            Some(e) => return Err(e),
            None => {}
        }
        let r: Reply =
            serde_json::from_value(v).map_err(|e| StoreError::Protocol(e.to_string()))?;
        match r.instance.filter(|i| !i.is_empty()) {
            Some(i) if i.len() > INSTANCE_LIMIT => {
                Err(StoreError::Protocol("the instance is too long".into()))
            }
            Some(i) => Ok(Who::Named {
                workspace: r.workspace,
                instance: i.into(),
                epoch: r.epoch.unwrap_or(0),
            }),
            None => Ok(Who::Legacy {
                workspace: Some(r.workspace),
            }),
        }
    }

    fn daemon_of(who: &Who) -> (Daemon, Option<&str>, Option<u64>) {
        match who {
            Who::Named {
                workspace,
                instance,
                epoch,
            } => (
                Daemon::Instance(instance.clone()),
                Some(workspace.as_str()),
                Some(*epoch),
            ),
            Who::Legacy { workspace } => (Daemon::Legacy, workspace.as_deref(), None),
        }
    }

    fn agrees(b: &Binding, daemon: &Daemon, workspace: Option<&str>) -> bool {
        b.daemon == *daemon && b.workspace.as_deref() == workspace
    }

    fn claim(&self, daemon: &Daemon, workspace: Option<&str>, want: Option<&str>) -> bool {
        let mut bound = self.ctx.bindings.lock().unwrap();
        match bound.get(&self.path) {
            Some(b) => {
                Self::agrees(b, daemon, workspace) && want.is_none_or(|w| workspace == Some(w))
            }
            None if want.is_some_and(|w| workspace != Some(w)) => false,
            None => {
                bound.insert(
                    self.path.clone(),
                    Binding {
                        daemon: daemon.clone(),
                        workspace: workspace.map(Into::into),
                    },
                );
                true
            }
        }
    }

    /// The fence comes before the binding so that no reader sees the instance bound while an older
    /// epoch of it is still cached.
    fn admit(&self, who: &Who, want: Option<&str>) -> StoreResult<()> {
        let (daemon, workspace, epoch) = Self::daemon_of(who);
        if self
            .binding()
            .is_some_and(|b| !Self::agrees(&b, &daemon, workspace))
        {
            return Err(self.mismatch("another daemon"));
        }
        if let (Daemon::Instance(i), Some(epoch)) = (&daemon, epoch) {
            crate::keep::observe(i, epoch);
        }
        if !self.claim(&daemon, workspace, want) {
            return Err(self.mismatch("another daemon"));
        }
        let _ = self.identity.set(Identity {
            workspace: workspace.map(str::to_owned),
        });
        Ok(())
    }

    pub(crate) fn hand_over(&self) {
        let conn = self.idle.lock().unwrap().pop();
        if let Some(conn) = conn {
            self.ctx
                .probes
                .lock()
                .unwrap()
                .insert(self.path.clone(), conn);
        }
    }

    fn call_once(&self, conn: &mut Conn, line: &[u8]) -> StoreResult<Value> {
        let _end = match self.quiet {
            Some(until) => Some(end_at(&conn.w, until).map_err(|e| self.io_err(e))?),
            None => None,
        };
        conn.w.write_all(line).map_err(|e| self.io_err(e))?;
        self.ctx.count_request(op_name(line));
        let mut buf = String::new();
        let n = conn.r.read_line(&mut buf).map_err(|e| self.io_err(e))?;
        if n == 0 || !buf.ends_with('\n') {
            return Err(self.io_err(std::io::ErrorKind::UnexpectedEof.into()));
        }
        serde_json::from_str(&buf).map_err(|e| StoreError::Protocol(e.to_string()))
    }

    fn encode(&self, req: &Request) -> Vec<u8> {
        let line = wire::Line {
            request: req,
            traceparent: crate::trace::traceparent(&self.ctx),
        };
        let mut line = serde_json::to_vec(&line).expect("a request encodes");
        line.push(b'\n');
        line
    }

    /// A daemon that ends or pauses closes every connection it holds, and another caller can return
    /// one of those to the pool at any time, so a second try from the pool could be lost to the
    /// same end. It empties the pool, because each new connection goes there after its answer and a
    /// loop that takes none would keep them all.
    fn pooled(&self, attempt: usize) -> Option<Conn> {
        #[cfg(test)]
        if let Some(f) = tests::BEFORE_TRY.get() {
            f(self);
        }
        let mut idle = self.idle.lock().unwrap();
        if attempt > 0 {
            idle.clear();
        }
        idle.pop()
    }

    /// Sends one request and returns the answer object, an error answer too. After a lost answer
    /// it sends an idempotent request once more, and fails a request that may have taken effect
    /// with `AnswerLost`. Connections are pooled so that concurrent callers do not serialize on
    /// one socket.
    ///
    /// `first` is 1 for a swap that can follow a lost answer and for a read that a loop repeats:
    /// neither is a first try, and an ended connection would lose it again.
    fn exchange_from(&self, first: usize, req: &Request) -> StoreResult<Value> {
        let line = self.encode(req);
        let _step = self.ctx.step("daemon", op_name(&line));
        let tries = if req.is_idempotent() && self.quiet.is_none() {
            2
        } else {
            1
        };
        let mut last = None;
        let mut sent = false;
        for attempt in first..first + tries {
            self.check_live()?;
            let mut conn = match self.pooled(attempt) {
                Some(c) => c,
                None => match self.connect() {
                    Ok(c) => c,
                    Err(StoreError::Io { path, source }) => {
                        last = Some((path, source));
                        continue;
                    }
                    Err(e) => return Err(e),
                },
            };
            self.check_live()?;
            sent = true;
            match self.call_once(&mut conn, &line) {
                Ok(v) => {
                    self.idle.lock().unwrap().push(conn);
                    return Ok(v);
                }
                Err(StoreError::Io { path, source }) => {
                    self.idle.lock().unwrap().clear();
                    last = Some((path, source));
                }
                Err(e) => return Err(e),
            }
        }
        let (path, source) = last.expect("one try ran");
        Err(if req.is_idempotent() || !sent {
            StoreError::Io { path, source }
        } else {
            StoreError::AnswerLost { path, source }
        })
    }

    /// The failure that an error answer stands for.
    fn answered(v: &Value) -> Option<StoreError> {
        let message = v.get("err").and_then(Value::as_str)?;
        let code = v.get("code").and_then(Value::as_str);
        Some(StoreError::Daemon {
            code: Code::of_answer(code, message),
            message: message.to_owned(),
            coded: code.is_some(),
        })
    }

    /// Sends a request and returns the answer, or the error that an error answer stands for.
    pub fn call(&self, req: &Request) -> StoreResult<Value> {
        self.call_from(0, req)
    }

    fn call_from(&self, first: usize, req: &Request) -> StoreResult<Value> {
        let answer = self
            .exchange_from(first, req)
            .and_then(|v| match Self::answered(&v) {
                Some(e) => Err(e),
                None => Ok(v),
            });
        if let Err(e) = &answer {
            self.failed(e);
        }
        answer
    }

    fn call_as<T: DeserializeOwned>(&self, req: &Request) -> StoreResult<T> {
        self.call_as_from(0, req)
    }

    fn call_as_from<T: DeserializeOwned>(&self, first: usize, req: &Request) -> StoreResult<T> {
        serde_json::from_value(self.call_from(first, req)?).map_err(|e| {
            let e = StoreError::Protocol(e.to_string());
            self.failed(&e);
            e
        })
    }

    /// The dirty set: every path where the upper directory differs from the base tree, with the
    /// change token of the walk that listed it. The daemon leaves out each directory of `skip`
    /// that the base tree lacks, and a daemon without the field leaves out none.
    pub fn dirty(&self, skip: &[String], since: Option<&str>) -> StoreResult<DirtyReply> {
        self.validated((|| {
            let req = Request::Dirty {
                skip: skip.to_vec(),
                since: since.map(str::to_owned),
            };
            let reply: DirtyReply = self.call_as(&req).map_err(not_overlay)?;
            if reply.token.is_empty() {
                return Err(StoreError::Protocol(NOT_OVERLAY.into()));
            }
            Ok(reply)
        })())
    }

    /// Hands the finished spans of the command to the daemon, which exports them. `Ok(false)` is a daemon that
    /// has no span relay or that refused the body, and the caller exports them itself.
    pub fn spans(&self, body: &[u8], count: u64) -> StoreResult<bool> {
        let req = Request::Spans {
            data: B64.encode(body),
            count,
        };
        match self.call(&req) {
            Ok(_) => Ok(true),
            Err(e) if matches!(e.code(), Some(Code::UnknownOp | Code::InvalidRequest)) => Ok(false),
            Err(e) => Err(e),
        }
    }

    fn checked_whoami(&self) -> StoreResult<Option<String>> {
        self.check_live()?;
        if let Some(known) = self.identity.get() {
            return Ok(known.workspace.clone());
        }
        if let Some(b) = self.binding() {
            return match b.daemon {
                Daemon::Unverified => Err(self.handshake_error(StoreError::Local(
                    "the first check of the daemon failed".into(),
                ))),
                _ => Ok(b.workspace.as_deref().map(str::to_owned)),
            };
        }
        let (conn, who) = self.identified().map_err(|e| self.handshake_error(e))?;
        self.check_live()?;
        self.admit(&who, None)?;
        self.idle.lock().unwrap().push(conn);
        Ok(self.identity.get().and_then(|k| k.workspace.clone()))
    }

    pub fn drain_small(&self) -> StoreResult<()> {
        self.call(&Request::Drain).map(|_| ())
    }

    pub fn whoami(&self) -> StoreResult<Option<String>> {
        #[derive(Deserialize)]
        struct Who {
            workspace: String,
        }
        if crate::keep::enabled() {
            return self.checked_whoami();
        }
        match self.call_as::<Who>(&Request::Whoami) {
            Ok(w) => Ok(Some(w.workspace)),
            Err(e) if e.code() == Some(&Code::UnknownOp) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// The change token of the upper directory, without the directories of `skip` that the base
    /// tree lacks.
    pub fn token(&self, skip: &[String]) -> StoreResult<TokenReply> {
        let req = Request::Token {
            skip: skip.to_vec(),
        };
        self.call_as(&req).map_err(not_overlay)
    }

    /// Reads the remote op heads, or swaps them when `swap` names the expected generation and the
    /// new heads. Answers the generation and the heads. A swap whose answer is lost is judged by
    /// a read: it landed when the generation moved on to exactly these heads, it is sent again
    /// when the generation is still `expect`, and it lost otherwise.
    pub fn opheads(&self, swap: Option<(i64, &[String])>) -> StoreResult<(i64, Vec<String>)> {
        self.opheads_as(swap, false)
    }

    /// Reads the remote op heads and accepts the answer that the daemon verified up to a second
    /// ago. Only the read at the start of a command may be that old; a read that decides on what
    /// it finds, such as the claim probe, must use `opheads`.
    pub fn opheads_cached(&self) -> StoreResult<(i64, Vec<String>)> {
        self.opheads_as(None, true)
    }

    fn opheads_as(
        &self,
        swap: Option<(i64, &[String])>,
        cached: bool,
    ) -> StoreResult<(i64, Vec<String>)> {
        let req = Request::OpHeads {
            expect: swap.map(|(e, _)| e),
            heads: swap.map(|(_, h)| h.to_vec()),
            cached,
        };
        let reply: OpHeadsReply = match self.call_as(&req) {
            Err(lost @ StoreError::AnswerLost { .. }) => {
                let (expect, heads) = swap.expect("only a swap loses its answer");
                let Ok(now) = self.call_as::<OpHeadsReply>(&Request::OpHeads {
                    expect: None,
                    heads: None,
                    cached: false,
                }) else {
                    return Err(lost);
                };
                if now.generation == expect {
                    match self.call_as_from(1, &req) {
                        Ok(reply) => reply,
                        Err(e) if e.is(&Code::GenerationConflict) => {
                            return Err(StoreError::Daemon {
                                code: Code::GenerationConflict,
                                message: format!(
                                    "the op heads moved to generation {}",
                                    now.generation
                                ),
                                coded: false,
                            });
                        }
                        Err(_) => return Err(lost),
                    }
                } else if now.heads == heads {
                    now
                } else {
                    return Err(StoreError::Daemon {
                        code: Code::GenerationConflict,
                        message: format!("the op heads moved to generation {}", now.generation),
                        coded: false,
                    });
                }
            }
            other => other?,
        };
        self.ctx
            .last_opheads
            .lock()
            .unwrap()
            .insert(self.path.clone(), (reply.generation, reply.heads.clone()));
        Ok((reply.generation, reply.heads))
    }

    fn send_group(&self, group: &Held) -> StoreResult<()> {
        match group.as_slice() {
            [] => return Ok(()),
            [(_, kind, data)] if data.len() > DEFER_BYTES => {
                return self.put(*kind, data).map(|_| ());
            }
            _ => {}
        }
        let objects: Vec<(Kind, &[u8])> =
            group.iter().map(|(_, k, d)| (*k, d.as_slice())).collect();
        self.put_many(&objects).map(|_| ())
    }

    /// Runs `step` once the batch that holds every object deferred so far is stored; a failed send
    /// runs nothing and keeps the step for the next flush.
    pub fn after_flush(&self, step: impl FnOnce() + Send + 'static) -> StoreResult<()> {
        let mut all = self.ctx.deferred.lock().unwrap();
        self.check_open()?;
        all.entry(self.path.clone())
            .or_default()
            .steps
            .push(Box::new(step));
        Ok(())
    }

    /// A failure puts every deferred object and step back, so the caller can store the usual way.
    pub fn commit_small(
        &self,
        id: &str,
        expect: i64,
        heads: &[String],
        ops: &[(&'static str, String, Vec<u8>)],
    ) -> StoreResult<(i64, Vec<String>)> {
        let _one_at_a_time = self.ctx.flushing.lock().unwrap_or_else(|e| e.into_inner());
        let (held, steps) = {
            let mut all = self.ctx.deferred.lock().unwrap();
            let batch = all.entry(self.path.clone()).or_default();
            let held = Arc::new(std::mem::take(&mut batch.held));
            batch.sending = Some(held.clone());
            (held, std::mem::take(&mut batch.steps))
        };
        // The uploads that started before the batch was taken; its commit and its steps need them.
        let uploaded = self.ctx.uploads.settle();
        let sent = uploaded.and_then(|()| self.send_small(id, expect, heads, ops, &held));
        let mut all = self.ctx.deferred.lock().unwrap();
        let batch = all.entry(self.path.clone()).or_default();
        batch.sending = None;
        let reply = match sent {
            Ok(reply) => reply,
            Err(e) => {
                if !self.ctx.closed.load(Ordering::SeqCst) {
                    batch.held.extend(held.iter().cloned());
                    batch.steps.extend(steps);
                }
                return Err(e);
            }
        };
        if batch.held.is_empty() && batch.steps.is_empty() {
            all.remove(&self.path);
        }
        drop(all);
        self.known
            .lock()
            .unwrap()
            .extend(held.iter().map(|(id, _, _)| *id));
        self.ctx
            .last_opheads
            .lock()
            .unwrap()
            .insert(self.path.clone(), (reply.generation, reply.heads.clone()));
        for step in steps {
            if self.ctx.closed.load(Ordering::SeqCst) {
                break;
            }
            step();
        }
        Ok((reply.generation, reply.heads))
    }

    fn send_small(
        &self,
        id: &str,
        expect: i64,
        heads: &[String],
        ops: &[(&'static str, String, Vec<u8>)],
        held: &Held,
    ) -> StoreResult<OpHeadsReply> {
        let mut items = ops.len();
        let mut bytes: usize = ops.iter().map(|(_, _, d)| d.len()).sum();
        if small_over_bounds(ops) {
            return Err(too_large(bytes));
        }
        let mut seen = HashSet::new();
        let (mut body, mut rest) = (Vec::new(), Vec::new());
        for o in held.iter().filter(|o| seen.insert(o.0)) {
            let cost = o.2.len() + 1;
            if items < SMALL_ITEMS && bytes + cost <= SMALL_BYTES {
                items += 1;
                bytes += cost;
                body.push(o);
            } else {
                rest.push((o.1, o.2.as_slice()));
            }
        }
        if !rest.is_empty() {
            self.put_many(&rest)?;
        }
        let req = Request::CommitSmall {
            id: id.to_owned(),
            expect,
            heads: heads.to_vec(),
            objects: body
                .iter()
                .map(|(_, k, d)| WireObject {
                    kind: kind_name(*k).to_owned(),
                    data: B64.encode(d),
                })
                .collect(),
            ops: ops
                .iter()
                .map(|(kind, op, d)| wire::WireOp {
                    kind: (*kind).to_owned(),
                    sha: op.clone(),
                    data: B64.encode(d),
                })
                .collect(),
        };
        let reply = self.call_as::<OpHeadsReply>(&req)?;
        crate::trace::count(
            &self.ctx,
            body.len() as u64,
            body.iter().map(|o| o.2.len() as u64).sum(),
        );
        Ok(reply)
    }

    /// The generation and heads that this command last read or swapped, if any.
    pub fn last_opheads(&self) -> Option<(i64, Vec<String>)> {
        self.ctx
            .last_opheads
            .lock()
            .unwrap()
            .get(&self.path)
            .cloned()
    }

    /// Records the head operation and the mount commit of the workspace with the control plane. A
    /// daemon that answers `unknown_op` has no control plane to tell, and the answer is `false`;
    /// `true` means the control plane took it. `generation` is the op-heads generation of the swap
    /// that set `op`, which orders the reports.
    pub fn set_workspace(&self, op: &str, commit: &str, generation: i64) -> StoreResult<bool> {
        let req = Request::Workspace {
            sha: op.to_owned(),
            commit: commit.to_owned(),
            generation,
        };
        match self.call(&req) {
            Ok(_) => Ok(true),
            Err(e) if e.is(&Code::UnknownOp) => Ok(false),
            Err(e) => Err(e),
        }
    }

    /// Raises the claim epoch of the mount, which signs the node grants of the daemon, and returns
    /// the epoch in force. The daemon refuses a lower epoch with `vcs_claim_lost`, and a grant that
    /// does not fit the mount and the epoch with `vcs_repo_forbidden`.
    pub fn rebind(&self, epoch: u64, grant: Option<String>) -> StoreResult<u64> {
        let instance = self.instance();
        if let Some(i) = &instance {
            crate::keep::drop_instance(i);
        }
        let answer = self.call_as::<wire::EpochReply>(&Request::Rebind { epoch, grant });
        if let Some(i) = instance.or_else(|| self.instance()) {
            crate::keep::drop_instance(&i);
        }
        Ok(answer?.epoch)
    }

    /// Lists the refs of the repo of the workspace.
    pub fn refs(&self) -> StoreResult<Vec<RefInfo>> {
        Ok(self
            .call_as::<wire::RefsReply>(&Request::Refs { name: None })?
            .refs)
    }

    /// Reads one ref; an absent ref fails with the code `vcs_not_found`.
    pub fn get_ref(&self, name: &str) -> StoreResult<RefInfo> {
        let req = Request::Refs {
            name: Some(name.to_owned()),
        };
        Ok(self.call_as::<wire::RefReply>(&req)?.stored)
    }

    /// Reads one ref, absent or not, with the home of the repo.
    pub fn find_ref(&self, name: &str) -> StoreResult<RefFound> {
        self.find_ref_from(0, name)
    }

    /// The read of a loop that asks again: every one goes on a new connection.
    pub fn find_ref_again(&self, name: &str) -> StoreResult<RefFound> {
        self.find_ref_from(1, name)
    }

    fn find_ref_from(&self, first: usize, name: &str) -> StoreResult<RefFound> {
        let req = Request::Refs {
            name: Some(name.to_owned()),
        };
        let v = self
            .exchange_from(first, &req)
            .inspect_err(|e| self.failed(e))?;
        let home = |v: &Value| v.get("home").and_then(Value::as_str).map(str::to_owned);
        match Self::answered(&v) {
            None => Ok(RefFound {
                home: v.get("ref").and_then(home),
                stored: Some(parse::<wire::RefReply>(v)?.stored),
            }),
            Some(e) if e.is(&Code::NotFound) => Ok(RefFound {
                stored: None,
                home: home(&v),
            }),
            Some(e) => {
                self.failed(&e);
                Err(e)
            }
        }
    }

    /// The claim epoch that signs the grants of the daemon; `None` from a daemon that names none.
    pub fn epoch(&self) -> StoreResult<Option<u64>> {
        #[derive(Deserialize)]
        struct Reply {
            #[serde(default)]
            epoch: Option<u64>,
        }
        Ok(self.call_as::<Reply>(&Request::Whoami)?.epoch)
    }

    /// Swaps a ref when its stored generation is `expect` (0 creates it), or deletes it with
    /// `delete`. A lost race is `RefSwap::Conflict` with the stored ref, so the caller retries
    /// from the winner. A swap whose answer is lost is judged by reading the ref.
    pub fn swap_ref(
        &self,
        name: &str,
        expect: i64,
        commit: &str,
        delete: bool,
    ) -> StoreResult<RefSwap> {
        let req = Request::SwapRef {
            name: name.to_owned(),
            expect,
            commit: (!delete).then(|| commit.to_owned()),
            delete,
            wait: false,
        };
        match self.swap_once(0, &req) {
            Err(StoreError::AnswerLost { .. }) => {}
            other => return other,
        }
        let stored = match self.get_ref(name) {
            Ok(r) => Some(r),
            Err(e) if e.is(&Code::NotFound) => None,
            Err(e) => return Err(e),
        };
        match &stored {
            None if delete => Ok(RefSwap::Swapped(None)),
            None if expect > 0 => Ok(RefSwap::Conflict(None)),
            Some(r) if !delete && r.commit == commit && r.generation > expect => {
                Ok(RefSwap::Swapped(stored))
            }
            Some(r) if r.generation != expect => Ok(RefSwap::Conflict(stored)),
            _ => self.swap_once(1, &req),
        }
    }

    /// One swap to a commit; the caller judges a lost answer. With `wait`, which needs a repo whose
    /// home is another server, the daemon waits up to 45 seconds for the commit to arrive there.
    pub fn swap_ref_once(
        &self,
        name: &str,
        expect: i64,
        commit: &str,
        wait: bool,
    ) -> StoreResult<RefSwap> {
        let req = Request::SwapRef {
            name: name.to_owned(),
            expect,
            commit: Some(commit.to_owned()),
            delete: false,
            wait,
        };
        self.swap_once(1, &req)
    }

    fn swap_once(&self, first: usize, req: &Request) -> StoreResult<RefSwap> {
        self.validated((|| {
            let v = self
                .exchange_from(first, req)
                .inspect_err(|e| self.failed(e))?;
            let Some(e) = Self::answered(&v) else {
                let delete = matches!(req, Request::SwapRef { delete: true, .. });
                return Ok(RefSwap::Swapped(if delete {
                    None
                } else {
                    Some(parse::<wire::RefReply>(v)?.stored)
                }));
            };
            if !e.is(&Code::GenerationConflict) {
                self.failed(&e);
                return Err(e);
            }
            let stored = v
                .get("ref")
                .map(|r| serde_json::from_value(r.clone()))
                .transpose()
                .map_err(|e| StoreError::Protocol(e.to_string()))?;
            Ok(RefSwap::Conflict(stored))
        })())
    }

    /// Stores one object of the op log of the workspace; `kind` is "operations" or "views".
    pub fn putop(&self, kind: &str, id: &str, data: &[u8]) -> StoreResult<()> {
        self.call(&Request::PutOp {
            kind: kind.to_owned(),
            sha: id.to_owned(),
            data: B64.encode(data),
        })
        .map(|_| ())
    }

    /// Reads one object of the op log. The caller checks that the bytes belong to `id`.
    pub fn getop(&self, kind: &str, id: &str) -> StoreResult<Vec<u8>> {
        let req = Request::GetOp {
            kind: kind.to_owned(),
            sha: id.to_owned(),
        };
        decode(&self.call_as::<wire::Data>(&req)?.data)
    }

    /// The files of the view that differ from the daemon's base tree, read without a snapshot.
    pub fn changes(&self) -> StoreResult<ChangesReply> {
        self.call_as(&Request::Changes)
    }

    /// Reads blobs in batches of `GET_BATCH`, or one by one from a daemon without `getbatch`. A
    /// batch over the byte limit of a batch is split. A blob larger than `max_size`, or one that
    /// alone passes the limit, is `None`.
    pub fn get_blobs(
        &self,
        ids: &[gix::ObjectId],
        max_size: u64,
    ) -> StoreResult<Vec<Option<Vec<u8>>>> {
        let mut out = Vec::with_capacity(ids.len());
        for chunk in ids.chunks(GET_BATCH) {
            out.extend(self.get_batch(chunk, max_size)?);
        }
        Ok(out)
    }

    /// Asks the daemon which objects the store holds, without reading them. A daemon without the
    /// `has` op fails with the code `unknown_op`.
    pub fn has(&self, ids: &[gix::ObjectId]) -> StoreResult<Vec<bool>> {
        self.validated((|| {
            let mut out = Vec::with_capacity(ids.len());
            for chunk in ids.chunks(HAS_BATCH) {
                let shas = chunk.iter().map(ToString::to_string).collect();
                self.has_sent.fetch_add(1, Ordering::Relaxed);
                let present = self
                    .call_as::<wire::Present>(&Request::Has { shas })?
                    .present;
                if present.len() != chunk.len() {
                    return Err(StoreError::Protocol("has answered another count".into()));
                }
                out.extend(present);
            }
            Ok(out)
        })())
    }

    fn get_batch(&self, ids: &[gix::ObjectId], max_size: u64) -> StoreResult<Vec<Option<Vec<u8>>>> {
        self.ctx.uploads.wait_for(&self.path, ids);
        self.validated((|| {
            let req = Request::GetBatch {
                shas: ids.iter().map(ToString::to_string).collect(),
                max_size: Some(max_size),
            };
            let reply: wire::Datas = match self.call_as(&req) {
                Err(e) if e.is(&Code::UnknownOp) => {
                    return ids.iter().map(|id| self.get_one(id, max_size)).collect();
                }
                Err(e) if e.is(&Code::ObjectTooLarge) => {
                    if ids.len() == 1 {
                        return Ok(vec![None]);
                    }
                    let (a, b) = ids.split_at(ids.len() / 2);
                    let mut out = self.get_batch(a, max_size)?;
                    out.extend(self.get_batch(b, max_size)?);
                    return Ok(out);
                }
                other => other?,
            };
            if reply.datas.len() != ids.len() {
                return Err(StoreError::Protocol(
                    "getbatch answered another count".into(),
                ));
            }
            let mut out = Vec::with_capacity(ids.len());
            for (i, (id, d)) in ids.iter().zip(&reply.datas).enumerate() {
                if reply.large.contains(&(i as u64)) {
                    out.push(None);
                    continue;
                }
                let data = decode(d)?;
                if hash_object(Kind::Blob, &data) != *id {
                    return Err(StoreError::Protocol(format!(
                        "daemon sent wrong bytes for {id}"
                    )));
                }
                crate::trace::count(&self.ctx, 1, data.len() as u64);
                out.push(Some(data));
            }
            Ok(out)
        })())
    }

    fn get_one(&self, id: &gix::ObjectId, max_size: u64) -> StoreResult<Option<Vec<u8>>> {
        self.validated(match self.get(id) {
            Ok((Kind::Blob, data)) if data.len() as u64 > max_size => Ok(None),
            Ok((Kind::Blob, data)) => Ok(Some(data)),
            Ok((kind, _)) => Err(StoreError::Protocol(format!(
                "{id} is a {kind}, not a blob"
            ))),
            Err(e) if e.is(&Code::ObjectTooLarge) => Ok(None),
            Err(e) => Err(e),
        })
    }
}

fn parse<T: DeserializeOwned>(v: Value) -> StoreResult<T> {
    serde_json::from_value(v).map_err(|e| StoreError::Protocol(e.to_string()))
}

/// A daemon that cannot answer `dirty` or `token` has no upper directory.
fn not_overlay(e: StoreError) -> StoreError {
    if e.is(&Code::UnknownOp) {
        StoreError::Protocol(NOT_OVERLAY.into())
    } else {
        e
    }
}

impl ObjectStore for CtlClient {
    fn bounded(&self, timeout: std::time::Duration) -> Option<Arc<dyn ObjectStore>> {
        Some(Arc::new(self.quiet_peer(timeout)))
    }
    fn command_context(&self) -> Option<Arc<crate::context::CommandContext>> {
        Some(self.ctx.clone())
    }

    fn get_many_blobs(
        &self,
        ids: &[gix::ObjectId],
        max_size: u64,
    ) -> StoreResult<Vec<Option<Vec<u8>>>> {
        let mut out = Vec::with_capacity(ids.len());
        for chunk in ids.chunks(batch_len(max_size).max(1)) {
            out.extend(self.get_batch(chunk, max_size)?);
        }
        Ok(out)
    }

    fn put_blob_file(&self, size: u64, src: &mut File) -> StoreResult<gix::ObjectId> {
        self.upload_blob(size, src)
    }

    fn read_blob(&self, id: &gix::ObjectId, offset: u64, len: u64) -> StoreResult<(u64, Vec<u8>)> {
        self.ctx.uploads.wait_for(&self.path, &[*id]);
        let req = Request::ReadBlob {
            sha: id.to_string(),
            offset,
            length: len,
        };
        let reply: wire::BlobChunk = self.call_as(&req)?;
        let data = decode(&reply.data)?;
        crate::trace::count(&self.ctx, 1, data.len() as u64);
        Ok((reply.size, data))
    }

    fn put_deferred(&self, kind: Kind, data: &[u8]) -> StoreResult<gix::ObjectId> {
        self.check_open()?;
        let id = hash_object(kind, data);
        if data.len() as u64 > MAX_OBJECT_BYTES {
            return Err(too_large(data.len()));
        }
        if self.no_batch.load(Ordering::Relaxed) || self.known.lock().unwrap().contains(&id) {
            if kind == Kind::Commit {
                self.ctx.uploads.settle()?;
            }
            return self.put(kind, data);
        }
        let mut all = self.ctx.deferred.lock().unwrap();
        self.check_open()?;
        let held = &mut all.entry(self.path.clone()).or_default().held;
        let bytes: usize = held.iter().map(|(_, _, d)| d.len()).sum();
        if held.iter().any(|(h, _, _)| *h == id) {
            return Ok(id);
        }
        let fits = held.len() < DEFER_OBJECTS && bytes + data.len() <= DEFER_BYTES;
        let commit = |(_, k, _): &(_, Kind, _)| *k == Kind::Commit;
        if !fits && (kind == Kind::Commit || held.iter().any(commit)) {
            // A commit goes up after every object that it can name.
            drop(all);
            self.flush_deferred()?;
            if data.len() > DEFER_BYTES {
                return self.put(kind, data);
            }
            return self.put_deferred(kind, data);
        }
        let mut full = vec![];
        if data.len() > DEFER_BYTES {
            full.push(vec![(id, kind, data.to_vec())]);
        } else {
            if !fits {
                full.push(std::mem::take(held));
            }
            held.push((id, kind, data.to_vec()));
        }
        let uploads = full
            .into_iter()
            .map(|g| self.ctx.uploads.add(&self.path, g));
        let uploads: Vec<_> = uploads.collect();
        drop(all);
        for upload in uploads {
            let mut client = Self::build(self.ctx.clone(), self.path.clone());
            client.known = self.known.clone();
            upload.run(&self.ctx, move |group| client.send_group(group));
        }
        Ok(id)
    }

    fn flush_deferred(&self) -> StoreResult<()> {
        let _one_at_a_time = self.ctx.flushing.lock().unwrap_or_else(|e| e.into_inner());
        let (held, steps) = {
            let mut all = self.ctx.deferred.lock().unwrap();
            let batch = all.entry(self.path.clone()).or_default();
            let held = Arc::new(std::mem::take(&mut batch.held));
            batch.sending = Some(held.clone());
            (held, std::mem::take(&mut batch.steps))
        };
        // The uploads that started before the batch was taken; its commit and its steps need them.
        let uploaded = self.ctx.uploads.settle();
        let sent = uploaded.and_then(|()| self.send_group(&held));
        let mut all = self.ctx.deferred.lock().unwrap();
        let batch = all.entry(self.path.clone()).or_default();
        batch.sending = None;
        if let Err(e) = sent {
            if !self.ctx.closed.load(Ordering::SeqCst) {
                batch.held.extend(held.iter().cloned());
                batch.steps.extend(steps);
            }
            return Err(e);
        }
        if batch.held.is_empty() && batch.steps.is_empty() {
            all.remove(&self.path);
        }
        drop(all);
        for step in steps {
            if self.ctx.closed.load(Ordering::SeqCst) {
                break;
            }
            step();
        }
        Ok(())
    }

    fn walk(&self, id: &gix::ObjectId, limit: usize) -> StoreResult<Option<Vec<Vec<u8>>>> {
        self.validated((|| {
            #[derive(Deserialize)]
            struct Walked {
                objects: Vec<wire::TypeData>,
            }
            let req = Request::Walk {
                sha: id.to_string(),
                limit,
            };
            let reply: Walked = match self.call_as(&req) {
                Err(e) if e.is(&Code::UnknownOp) => return Ok(None),
                Err(e) if e.is(&Code::NotFound) => {
                    return Err(StoreError::NotFound(id.to_string()));
                }
                other => other?,
            };
            let mut commits = Vec::with_capacity(reply.objects.len());
            for o in reply.objects {
                if parse_kind(&o.kind)? != Kind::Commit {
                    return Err(StoreError::Protocol("walk answered a non-commit".into()));
                }
                commits.push(decode(&o.data)?);
            }
            check_ancestry(id, &commits)?;
            crate::trace::count(&self.ctx, 1, commits.iter().map(|c| c.len() as u64).sum());
            Ok(Some(commits))
        })())
    }

    fn trees(&self, id: &gix::ObjectId, max_size: u64) -> StoreResult<Option<TreeObjects>> {
        self.validated((|| {
            #[derive(Deserialize)]
            struct Trees {
                objects: Vec<wire::TypeData>,
            }
            let req = Request::Trees {
                sha: id.to_string(),
                max_size,
            };
            let reply: Trees = match self.call_as(&req) {
                Err(e) if e.is(&Code::UnknownOp) => return Ok(None),
                Err(e) if e.is(&Code::NotFound) => {
                    return Err(StoreError::NotFound(id.to_string()));
                }
                other => other?,
            };
            let mut trees = Vec::with_capacity(reply.objects.len());
            for o in reply.objects {
                if parse_kind(&o.kind)? != Kind::Tree {
                    return Err(StoreError::Protocol("trees answered a non-tree".into()));
                }
                let data = decode(&o.data)?;
                trees.push((hash_object(Kind::Tree, &data), data));
            }
            if trees.first().is_none_or(|(first, _)| first != id) {
                return Err(StoreError::Protocol(
                    "trees did not answer the root first".into(),
                ));
            }
            crate::trace::count(
                &self.ctx,
                1,
                trees.iter().map(|(_, d)| d.len() as u64).sum(),
            );
            Ok(Some(trees))
        })())
    }

    fn get(&self, id: &gix::ObjectId) -> StoreResult<(Kind, Vec<u8>)> {
        LOCAL_READ.set(false);
        self.validated((|| {
            let held = self
                .ctx
                .deferred
                .lock()
                .unwrap()
                .get(&self.path)
                .and_then(|b| {
                    let sending = b.sending.iter().flat_map(|s| s.iter());
                    b.held
                        .iter()
                        .chain(sending)
                        .find(|(i, _, _)| i == id)
                        .map(|(_, k, d)| (*k, d.clone()))
                })
                .or_else(|| self.ctx.uploads.get(&self.path, id));
            if let Some(found) = held {
                LOCAL_READ.set(true);
                return Ok(found);
            }
            let instance = self
                .check_live()
                .ok()
                .and_then(|()| self.bound_instance())
                .filter(|_| self.check_live().is_ok());
            if let Some(i) = &instance {
                let found = crate::keep::object(i, id);
                self.ctx.count_keep(found.is_some());
                if let Some(found) = found {
                    LOCAL_READ.set(true);
                    return Ok(found);
                }
            }
            let seen = instance.as_ref().map(crate::keep::token_of);
            let req = Request::Get {
                sha: id.to_string(),
            };
            let reply: wire::TypeData = match self.call_as(&req) {
                Err(e) if e.is(&Code::NotFound) => {
                    return Err(StoreError::NotFound(id.to_string()));
                }
                other => other?,
            };
            let kind = parse_kind(&reply.kind)?;
            let data = decode(&reply.data)?;
            if hash_object(kind, &data) != *id {
                return Err(StoreError::Protocol(format!(
                    "daemon sent wrong bytes for {id}"
                )));
            }
            crate::trace::count(&self.ctx, 1, data.len() as u64);
            if let Some(i) = &instance
                && let Some(seen) = seen
                && self.instance().as_ref() == Some(i)
                && self.check_live().is_ok()
            {
                crate::keep::keep_object(i, seen, *id, kind, &data);
            }
            Ok((kind, data))
        })())
    }

    fn put(&self, kind: Kind, data: &[u8]) -> StoreResult<gix::ObjectId> {
        self.validated((|| {
            let id = hash_object(kind, data);
            if self.known.lock().unwrap().contains(&id) {
                return Ok(id);
            }
            if data.len() as u64 > MAX_OBJECT_BYTES {
                return Err(too_large(data.len()));
            }
            let req = Request::Put {
                kind: kind_name(kind).to_owned(),
                data: B64.encode(data),
            };
            let sha = self.call_as::<wire::Sha>(&req)?.sha;
            if id.to_hex() != sha {
                return Err(StoreError::Protocol(format!(
                    "daemon sha {sha} != local {id}"
                )));
            }
            self.known.lock().unwrap().insert(id);
            crate::trace::count(&self.ctx, 1, data.len() as u64);
            Ok(id)
        })())
    }

    fn put_many(&self, objects: &[(Kind, &[u8])]) -> StoreResult<Vec<gix::ObjectId>> {
        self.validated((|| {
            let ids: Vec<_> = objects.iter().map(|(k, d)| hash_object(*k, d)).collect();
            if self.no_batch.load(Ordering::Relaxed) {
                return objects.iter().map(|(k, d)| self.put(*k, d)).collect();
            }
            let mut seen = HashSet::new();
            let missing: Vec<usize> = {
                let known = self.known.lock().unwrap();
                (0..ids.len())
                    .filter(|&i| !known.contains(&ids[i]) && seen.insert(ids[i]))
                    .collect()
            };
            if missing.is_empty() {
                return Ok(ids);
            }
            if let Some(&i) = missing
                .iter()
                .find(|&&i| objects[i].1.len() as u64 > MAX_OBJECT_BYTES)
            {
                return Err(too_large(objects[i].1.len()));
            }
            let list = missing
                .iter()
                .map(|&i| WireObject {
                    kind: kind_name(objects[i].0).to_owned(),
                    data: B64.encode(objects[i].1),
                })
                .collect();
            let reply = match self.call_as::<wire::Shas>(&Request::PutBatch { objects: list }) {
                Err(e) if e.is(&Code::UnknownOp) => {
                    self.no_batch.store(true, Ordering::Relaxed);
                    return objects.iter().map(|(k, d)| self.put(*k, d)).collect();
                }
                other => other?,
            };
            let shas = reply.shas;
            if shas.len() != missing.len()
                || missing
                    .iter()
                    .zip(&shas)
                    .any(|(&i, s)| ids[i].to_hex() != *s)
            {
                return Err(StoreError::Protocol(
                    "putbatch shas differ from local hashes".into(),
                ));
            }
            self.known
                .lock()
                .unwrap()
                .extend(missing.iter().map(|&i| ids[i]));
            crate::trace::count(
                &self.ctx,
                missing.len() as u64,
                missing.iter().map(|&i| objects[i].1.len() as u64).sum(),
            );
            Ok(ids)
        })())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    thread_local! {
        pub(super) static BEFORE_TRY: std::cell::Cell<Option<fn(&CtlClient)>> =
            const { std::cell::Cell::new(None) };
    }

    /// Catches a request that is sent again on a connection from the pool: before each try another
    /// caller returns a connection that the ended daemon closed.
    #[test]
    fn a_request_that_is_sent_again_goes_on_a_new_connection() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ctl.sock");
        let listener = std::os::unix::net::UnixListener::bind(&path).unwrap();
        let daemon = std::thread::spawn(move || {
            let mut ops = Vec::new();
            loop {
                let mut conn = BufReader::new(listener.accept().unwrap().0);
                let mut line = String::new();
                if conn.read_line(&mut line).unwrap() == 0 {
                    return ops;
                }
                let v: Value = serde_json::from_str(&line).unwrap();
                let swap = v.get("expect").is_some();
                let answer = match v["op"].as_str().unwrap() {
                    "refs" => r#"{"err":"no such ref","code":"vcs_not_found"}"#,
                    "swapref" => r#"{"ref":{"name":"heads/a","commit":"c1","generation":1}}"#,
                    "opheads" if swap => r#"{"gen":1,"heads":["a1"]}"#,
                    _ => r#"{"gen":0,"heads":[]}"#,
                };
                ops.push((v["op"].as_str().unwrap().to_owned(), swap));
                writeln!(conn.get_mut(), "{answer}").unwrap();
            }
        });
        let client = CtlClient::build(Arc::default(), path.clone());
        client.bind(Daemon::Unverified, None);
        thread_local!(static TRIES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) });
        BEFORE_TRY.set(Some(|c| {
            TRIES.set(TRIES.get() + 1);
            let (ended, _) = UnixStream::pair().unwrap();
            c.idle.lock().unwrap().push(c.wrap(ended).unwrap());
        }));
        let read = client.opheads(None);
        let heads = client.opheads(Some((0, &["a1".to_owned()])));
        let moved = client.swap_ref("heads/a", 0, "c1", false);
        let pushed = client.swap_ref_once("heads/a", 0, "c1", true);
        TRIES.set(0);
        let again = client.find_ref_again("heads/a");
        BEFORE_TRY.set(None);
        let kept = client.idle.lock().unwrap().len();
        drop(UnixStream::connect(&path).unwrap());
        let ops = daemon.join().unwrap();
        assert_eq!((kept, TRIES.get()), (1, 1));
        assert!(again.unwrap().stored.is_none());
        assert_eq!(read.unwrap(), (0, vec![]));
        assert_eq!(heads.unwrap(), (1, vec!["a1".to_owned()]));
        for swap in [moved, pushed] {
            assert!(matches!(swap, Ok(RefSwap::Swapped(Some(_)))), "{swap:?}");
        }
        let ops: Vec<_> = ops.iter().map(|(op, swap)| (op.as_str(), *swap)).collect();
        assert_eq!(
            ops,
            [
                ("opheads", false),
                ("opheads", false),
                ("opheads", true),
                ("refs", false),
                ("swapref", true),
                ("swapref", true),
                ("refs", false)
            ]
        );
    }

    #[test]
    fn the_op_of_a_request_survives_a_cut_inside_a_multibyte_name() {
        let line = format!(r#"{{"op":"swapref","name":"a{}"}}"#, "\u{e9}".repeat(30));
        assert!(std::str::from_utf8(&line.as_bytes()[..48]).is_err());
        assert_eq!(op_name(line.as_bytes()), "swapref");
        assert_eq!(op_name(b"{}"), "");
    }

    #[test]
    fn two_claims_of_different_workspaces_at_one_path_have_one_winner() {
        let ctx: Arc<crate::context::CommandContext> = Arc::default();
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let claim = |want: &'static str| {
            let (ctx, barrier) = (ctx.clone(), barrier.clone());
            std::thread::spawn(move || {
                let client = CtlClient::build(ctx, "/p".into());
                barrier.wait();
                client.claim(&Daemon::Legacy, Some(want), Some(want))
            })
        };
        let (one, two) = (claim("w1"), claim("w2"));
        let wins = [one.join().unwrap(), two.join().unwrap()];
        assert_eq!(wins.iter().filter(|w| **w).count(), 1, "{wins:?}");
    }
}
