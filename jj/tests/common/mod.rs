//! A fake `motte-vfsd` control socket in overlay mode: an in-memory store plus a settable dirty
//! set. `tests/fixtures.rs` replays `testdata/ctl/*.json` against it, so it answers as the daemon
//! does.
#![allow(dead_code)]

mod blobs;

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Condvar, Mutex, MutexGuard};

use blobs::{Uploads, blob_op};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as B64;
use gix::objs::Kind;
use jj_lib::backend::{
    Backend, ChangeId, Commit, CommitId, CopyId, MillisSinceEpoch, Signature, Timestamp, Tree,
    TreeId, TreeValue,
};
use jj_lib::merge::Merge;
use jj_lib::object_id::ObjectId as _;
use jj_lib::repo_path::{RepoPath, RepoPathComponentBuf};
use motte_jj::backend::NativeBackend;
use motte_jj::ctl::CtlClient;
use motte_jj::ctl::{MAX_OBJECT_BYTES, ObjectStore, StoreError, StoreResult, hash_object};
use pollster::block_on;
use serde_json::{Value, json};

/// The `env` value that removes a variable.
pub const UNSET: &str = "\0unset";

/// The daemon limit on one request line.
pub const MAX_LINE_BYTES: usize = 64 << 20;

#[derive(Default)]
pub struct State {
    pub objects: HashMap<String, (String, Vec<u8>)>,
    pub entries: Vec<Value>,
    /// The `skip` list of each `dirty` and `token` request, in order.
    pub skips: Vec<Vec<String>>,
    pub changes: Vec<Value>,
    /// The tree the mount shows; `dirty`, `token` and `changes` report it.
    pub base_tree: String,
    /// The change token; empty plays a daemon that is not in overlay mode: `token` answers
    /// `unknown_op` and `dirty` carries no token.
    pub token: String,
    pub ops: HashMap<String, u64>,
    /// `dirty` plays a daemon with the fold: it counts the entries and answers a `since` that
    /// equals its settled token as unchanged.
    pub fold: bool,
    /// The `since` of each `dirty` request, in order.
    pub sinces: Vec<Option<String>>,
    /// The `opheads` reads that accepted a cached answer.
    pub cached_reads: u64,
    /// The next `get` of this sha fails with this code.
    pub fail_get_once: Option<(String, &'static str)>,
    /// Objects that `get` answers from the cache of the node while the store lacks them.
    pub cached_only: BTreeSet<String>,
    /// The sha of each `get`, in order.
    pub gets: Vec<String>,
    pub workspace: String,
    pub traceparents: Vec<String>,
    /// The generation and heads of the remote op heads; unset answers `unknown_op`.
    pub opheads: Option<(i64, Vec<String>)>,
    /// The refs by name as (commit, generation); `ref_counter` is the last generation handed out.
    pub refs: BTreeMap<String, (String, i64)>,
    pub ref_counter: i64,
    /// The home of the repo. A `wait` of a swap is refused without one.
    pub home: Option<String>,
    /// Every swap answers `vcs_home_pushing` until a test clears this.
    pub home_pushing: bool,
    /// Every swap of this ref answers `vcs_busy` until a test clears this.
    pub busy_ref: Option<String>,
    /// The ref of each swap request, in order.
    pub ref_swaps: Vec<String>,
    /// The objects of the op log by (type, id).
    pub op_objects: HashMap<(String, String), Vec<u8>>,
    /// The reports of the `workspace` op, as (head operation, commit, generation).
    pub reports: Vec<(String, String, i64)>,
    /// The claim epoch in force, which `rebind` raises.
    pub epoch: u64,
    /// The grant of the last `rebind`.
    pub rebind_grant: Option<String>,
    /// Every request of the stalled op waits for the release, not only the first.
    pub stall_every: bool,
    /// `whoami` closes the connection without an answer.
    pub mute_whoami: bool,
    /// The instance that `whoami` names; each daemon gets its own.
    pub instance: String,
    /// A daemon that answers `whoami` with the workspace only, like a release before the instance.
    pub no_instance: bool,
    /// A daemon that closes each connection at its next request, answering nothing.
    pub mute: bool,
    /// The op whose answer is written without its final newline before the connection closes.
    pub no_newline_of: Option<String>,
    /// Ops that answer `unknown_op`, like a daemon that lacks them.
    pub unsupported: BTreeSet<String>,
    /// `walk` answers an unrelated commit instead of the history.
    pub walk_unrelated: bool,
    /// `walk` answers the start commit twice.
    pub walk_repeats: bool,
    /// The `limit` of each `walk` request, in order.
    pub walk_limits: Vec<u64>,
    /// Answers every error without a `code`, like a daemon that sends none.
    pub codeless: bool,
    /// The op whose next request takes effect and gets no answer: the connection closes.
    pub lose_answer_of: Option<String>,
    /// The op whose next request is dropped before it takes effect: the connection closes.
    pub drop_request_of: Option<String>,
    pub hold_drop: bool,
    pub drop_waiting: bool,
    /// Ops that are answered with an error of the given code.
    pub failing: BTreeMap<String, String>,
    /// The heads that a swap named while the store lacked their operations.
    pub swapped_unstored: Vec<String>,
    /// The code that every swap of the op heads fails with, a read of them still working.
    pub fail_swap: Option<String>,
    /// The milliseconds that the next swap of the op heads waits before it answers.
    pub stall_swap_ms: Option<u64>,
    /// The milliseconds that the next put of an operation waits before it answers.
    pub stall_putop_ms: Option<u64>,
    /// An operation of the daemon and the milliseconds that its next call waits before it answers.
    pub stall_op: Option<(String, u64)>,
    /// The bodies and counts of the `spans` requests, when the daemon has a span relay.
    pub span_relay: Option<Vec<(Vec<u8>, u64)>>,
    /// The swaps of the op heads that the daemon took.
    pub swaps: u64,
    /// A directory that the next swap of the op heads makes read-only, so the checkout after the
    /// operation fails part of the way.
    pub readonly_after_swap: Option<PathBuf>,
    /// After a request for the first op, the second op fails with the third, a code.
    pub fail_after: Option<(String, String, String)>,
    /// Every request op, in order.
    pub log: Vec<String>,
    /// The longest request line that is answered; a longer one gets `line_too_long`.
    pub max_line: usize,
    /// The count of request lines received.
    pub lines: u64,
    /// A `putop` waits up to a second until this many are in flight, then answers.
    pub hold_putops: usize,
    pub putops_inflight: usize,
    pub stall: Option<String>,
    pub stalled: bool,
    /// The most `putop` requests in flight at once.
    pub putops_peak: usize,
    /// A `putbatch` answers this many milliseconds late, and counts as answered after the wait.
    pub delay_putbatch_ms: u64,
    pub putbatches_answered: usize,
    /// The `putbatch` requests that wait out their delay now.
    pub putbatches_waiting: usize,
    /// A `putbatch` waits, up to ten seconds, until a test clears this.
    pub hold_putbatch: bool,
    /// A `putop` waits, up to ten seconds, until a test clears this.
    pub hold_putop: bool,
    /// A `walk` request waits, at most 10 s, until this is false again.
    pub hold_walk: bool,
    /// Plays a daemon whose server refuses the small commit route: `commitsmall` and `drain` answer `unknown_op`.
    pub small_refused: bool,
    /// Wakes `wait_for_op` when a request arrives.
    pub arrived: Arc<Condvar>,
    /// Answers `commitsmall` with this code before it applies anything.
    pub fail_small: Option<String>,
    /// Applies the next request of this op and then closes the connection without an answer.
    pub lose_reply_after_apply: Option<String>,
    pub hold_blobappend: bool,
    /// The `putop` requests and the op-heads swaps that arrived while a `putbatch` waited.
    pub putops_during_putbatch: usize,
    pub swaps_during_putbatch: usize,
    /// The `putbatch` answers that reached the caller.
    pub putbatches_acked: usize,
    /// Each `get`, `getop` and `getbatch` answers this many milliseconds late, outside the state
    /// lock, as a daemon that reads every object over the network does.
    pub read_delay_ms: u64,
    /// When not empty, only a read whose request names one of these is delayed.
    pub delay_only: Vec<String>,
    /// A `get` that `delay_only` allows waits until this many were in flight at once, and gives up
    /// after ten seconds.
    pub hold_gets: usize,
    pub gets_held: usize,
    pub reads_inflight: HashMap<String, usize>,
    /// The most delayed reads of each op in flight at once.
    pub reads_peak: HashMap<String, usize>,
    /// The most delayed reads of any op in flight at once.
    pub reads_peak_all: usize,
}

pub struct FakeDaemon {
    pub state: Arc<Mutex<State>>,
    pub sock: PathBuf,
    _dir: tempfile::TempDir,
}

pub fn ensure_context() {
    if motte_jj::context::try_current().is_none() {
        let (_ctx, guard) = motte_jj::context::begin();
        std::mem::forget(guard);
    }
}

impl FakeDaemon {
    /// A daemon with the store ops of a minimal one: no op log, op heads or `stats`.
    /// `batch: false` answers `putbatch` with `unknown_op` as well.
    pub fn start(batch: bool) -> Self {
        let mut unsupported: BTreeSet<String> = ["putop", "getop", "workspace", "stats"]
            .map(str::to_owned)
            .into();
        if !batch {
            unsupported.insert("putbatch".to_owned());
        }
        Self::with(State {
            unsupported,
            ..State::default()
        })
    }

    /// A daemon that answers every op of the protocol.
    pub fn full() -> Self {
        Self::with(State {
            opheads: Some((0, vec![])),
            ..State::default()
        })
    }

    fn with(mut state: State) -> Self {
        ensure_context();
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("ctl.sock");
        let listener = UnixListener::bind(&sock).unwrap();
        state.token = "b0:1".into();
        state.workspace = "w1".into();
        state.epoch = 1;
        static INSTANCES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        state.instance = format!(
            "{:032x}",
            INSTANCES.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1
        );
        state.max_line = MAX_LINE_BYTES;
        let state = Arc::new(Mutex::new(state));
        let st = state.clone();
        std::thread::spawn(move || {
            for conn in listener.incoming() {
                let Ok(conn) = conn else { return };
                let st = st.clone();
                std::thread::spawn(move || serve(conn, st));
            }
        });
        Self {
            state,
            sock,
            _dir: dir,
        }
    }

    pub fn ops(&self, op: &str) -> u64 {
        self.state.lock().unwrap().ops.get(op).copied().unwrap_or(0)
    }

    pub fn path(&self) -> &Path {
        &self.sock
    }

    /// Waits until `n` requests of `op` have arrived, and reports whether they did within `limit`.
    pub fn wait_for_op(&self, op: &str, n: u64, limit: std::time::Duration) -> bool {
        let st = self.state.lock().unwrap();
        let arrived = st.arrived.clone();
        let (st, _) = arrived
            .wait_timeout_while(st, limit, |st| st.ops.get(op).copied().unwrap_or(0) < n)
            .unwrap();
        st.ops.get(op).copied().unwrap_or(0) >= n
    }
}

type Failure = (&'static str, String);
type Answer = Result<Value, Failure>;

/// An error answer. The text holds the code, as the daemon writes it.
fn fail(st: &State, code: &str, err: &str) -> Value {
    let text = if code == "unknown_op" {
        err.to_owned()
    } else {
        format!("{err} ({code})")
    };
    if st.codeless {
        json!({"err": text})
    } else {
        json!({"err": text, "code": code})
    }
}

fn is_sha(s: &str) -> bool {
    s.len() == 40 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

fn is_hex(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

fn valid_ref_name(n: &str) -> bool {
    !n.is_empty() && n.split('/').all(|s| !s.is_empty() && s != "." && s != "..")
}

fn kind_of(s: &str) -> Option<Kind> {
    Some(match s {
        "blob" => Kind::Blob,
        "tree" => Kind::Tree,
        "commit" => Kind::Commit,
        "tag" => Kind::Tag,
        _ => return None,
    })
}

fn invalid(what: &str) -> Failure {
    ("invalid_request", what.to_owned())
}

fn not_found() -> Failure {
    ("vcs_not_found", "object not found".to_owned())
}

fn decode(v: &Value, what: &str) -> Result<Vec<u8>, Failure> {
    v.as_str()
        .and_then(|s| B64.decode(s).ok())
        .ok_or_else(|| invalid(what))
}

fn sha_list(rq: &Value) -> Result<Vec<&str>, Failure> {
    let list = rq["shas"].as_array().ok_or_else(|| invalid("no shas"))?;
    if list.len() > 4096 {
        return Err(invalid("more than 4096 shas"));
    }
    list.iter()
        .map(|s| {
            s.as_str()
                .filter(|s| is_sha(s))
                .ok_or_else(|| invalid("bad sha"))
        })
        .collect()
}

/// Checks and stores one object, returning its SHA.
fn store(st: &mut State, kind: &Value, data: &Value) -> Result<String, Failure> {
    let kind = kind
        .as_str()
        .filter(|k| kind_of(k).is_some())
        .ok_or_else(|| invalid("bad type"))?;
    let data = decode(data, "data is not base64")?;
    if data.len() as u64 > MAX_OBJECT_BYTES {
        return Err(("vcs_object_too_large", "object too large".to_owned()));
    }
    let sha = hash_object(kind_of(kind).unwrap(), &data).to_string();
    st.cached_only.remove(&sha);
    st.objects.insert(sha.clone(), (kind.to_owned(), data));
    Ok(sha)
}

fn take_spans(st: &mut State, rq: &Value) -> Value {
    let body = B64
        .decode(rq["data"].as_str().unwrap_or(""))
        .unwrap_or_default();
    let count = rq["count"].as_u64().unwrap_or(0);
    st.span_relay.as_mut().expect("checked").push((body, count));
    json!({"queued": true})
}

fn has(st: &State, rq: &Value) -> Answer {
    let present: Vec<bool> = sha_list(rq)?
        .iter()
        .map(|s| st.objects.contains_key(*s) && !st.cached_only.contains(*s))
        .collect();
    Ok(json!({"present": present}))
}

fn get_object(st: &mut State, rq: &Value) -> Answer {
    let sha = rq["sha"].as_str().filter(|s| is_sha(s));
    st.gets.extend(sha.map(str::to_owned));
    if let Some((_, code)) = st.fail_get_once.take_if(|(id, _)| Some(id.as_str()) == sha) {
        return Err((code, "the daemon is set to fail".to_owned()));
    }
    let (k, d) = st
        .objects
        .get(sha.ok_or_else(|| invalid("bad sha"))?)
        .ok_or_else(not_found)?;
    if d.len() as u64 > MAX_OBJECT_BYTES {
        return Err(("vcs_object_too_large", "object too large".to_owned()));
    }
    Ok(json!({"type": k, "data": B64.encode(d)}))
}

fn whoami(st: &State) -> Value {
    if st.no_instance {
        return json!({"workspace": st.workspace});
    }
    json!({"workspace": st.workspace, "instance": st.instance, "epoch": st.epoch})
}

fn answer(st: &mut State, rq: &Value, up: &mut Uploads) -> Answer {
    let op = rq["op"].as_str().unwrap_or("");
    if st
        .stall_op
        .as_ref()
        .is_some_and(|(stalled, _)| stalled == op)
        && let Some((_, ms)) = st.stall_op.take()
    {
        std::thread::sleep(std::time::Duration::from_millis(ms));
    }
    if let Some(code) = st.failing.get(op) {
        let code: &'static str = Box::leak(code.clone().into_boxed_str());
        return Err((code, "the daemon is set to fail".to_owned()));
    }
    match op {
        "get" => get_object(st, rq),
        "put" => Ok(json!({"sha": store(st, &rq["type"], &rq["data"])?})),
        "putbatch" => putbatch(st, rq),
        "has" => has(st, rq),
        "getbatch" => getbatch(st, rq),
        "walk" => walk(st, rq),
        "trees" => trees(st, rq),
        "readblob" | "blobopen" | "blobappend" | "blobclose" => blob_op(st, rq, up),
        "opheads" => opheads(st, rq),
        "commitsmall" => commit_small(st, rq),
        "drain" if st.small_refused => Err(("unknown_op", "unknown op".to_owned())),
        "drain" => Ok(json!({})),
        "refs" | "swapref" => refs(st, rq),
        "putop" | "getop" => op_object(st, rq),
        "workspace" => workspace(st, rq),
        "rebind" => rebind(st, rq),
        "layerpack" => layer_pack(rq),
        "layerstate" => layer_state(rq),
        "spans" if st.span_relay.is_some() => Ok(take_spans(st, rq)),
        "whoami" if !st.workspace.is_empty() => Ok(whoami(st)),
        "layermounts" => Ok(
            json!({"layers": [{"index": 0, "key": "e351e3da624489c7b14a883bfd25fe209c9624ddcf8d1ec665b36a51a047d594", "hit": false, "base": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", "roots": ["node_modules"]}]}),
        ),
        "dirty" => {
            note_skip(st, rq)?;
            let since = rq["since"].as_str().map(str::to_owned);
            st.sinces.push(since.clone());
            let token = shown_token(st);
            if !st.fold {
                return Ok(
                    json!({"boot": "b0", "token": token, "base_tree": st.base_tree, "entries": visible(st)}),
                );
            }
            let n = visible(st).len();
            if since.as_deref() == Some(token.as_str()) && !token.contains(":unsettled.") {
                return Ok(
                    json!({"boot": "b0", "token": token, "base_tree": st.base_tree, "entries": [], "unchanged": true, "upper_entries": n}),
                );
            }
            Ok(
                json!({"boot": "b0", "token": token, "base_tree": st.base_tree, "entries": visible(st), "upper_entries": n}),
            )
        }
        "token" if !st.token.is_empty() => {
            note_skip(st, rq)?;
            Ok(json!({"boot": "b0", "token": shown_token(st), "base_tree": st.base_tree}))
        }
        "changes" => Ok(
            json!({"boot": "b0", "token": st.token, "base_tree": st.base_tree, "changes": st.changes}),
        ),
        "stats" => Ok(json!({"blob_hits": 0, "blob_misses": 0, "tree_calls": 0})),
        _ => Err(("unknown_op", "unknown op".to_owned())),
    }
}

fn visible(st: &State) -> Vec<Value> {
    let skip = st.skips.last().cloned().unwrap_or_default();
    let hidden = |e: &Value| {
        let path = e["path"].as_str().unwrap_or_default();
        skip.iter().any(|d| {
            path.strip_prefix(d.as_str())
                .is_some_and(|r| r.starts_with('/'))
        })
    };
    st.entries.iter().filter(|e| !hidden(e)).cloned().collect()
}

/// The real token moves with the walk, so a test that edits the entries needs no second step to move it.
fn shown_token(st: &State) -> String {
    use std::hash::{Hash as _, Hasher as _};
    if st.token.is_empty() {
        return String::new();
    }
    let mut h = std::collections::hash_map::DefaultHasher::new();
    serde_json::to_string(&visible(st)).unwrap().hash(&mut h);
    format!("{}.{:x}", st.token, h.finish())
}

fn note_skip(st: &mut State, rq: &Value) -> Result<(), Failure> {
    let skip: Vec<String> = rq["skip"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|p| p.as_str().map(str::to_owned))
        .collect();
    let bad = |p: &String| {
        p.is_empty() || p.starts_with('/') || p.split('/').any(|c| matches!(c, "" | "." | ".."))
    };
    if skip.len() > 256 || skip.iter().any(bad) {
        return Err(invalid("bad skip"));
    }
    st.skips.push(skip);
    Ok(())
}

fn putbatch(st: &mut State, rq: &Value) -> Answer {
    let list = rq["objects"].as_array().filter(|l| l.len() <= 4096);
    let list = list.ok_or_else(|| invalid("bad objects"))?;
    for o in list {
        let kind = o["type"].as_str().and_then(kind_of);
        if kind.is_none() || decode(&o["data"], "data").is_err() {
            return Err(invalid("bad object"));
        }
    }
    let mut shas = vec![];
    for o in list {
        shas.push(store(st, &o["type"], &o["data"])?);
    }
    Ok(json!({"shas": shas}))
}

fn layer_pack(rq: &Value) -> Answer {
    match rq.get("index") {
        None | Some(Value::Null) => {}
        Some(i) if i.as_u64() == Some(0) => {}
        Some(_) => return Err(invalid("no such layer")),
    }
    Ok(json!({"keys": ["e351e3da624489c7b14a883bfd25fe209c9624ddcf8d1ec665b36a51a047d594"]}))
}

fn layer_state(rq: &Value) -> Answer {
    let key = rq["key"].as_str().unwrap_or("");
    if key.len() != 64 || !is_hex(key) {
        return Err(invalid("key must be 64 lowercase hex digits"));
    }
    Ok(
        json!({"state": "none", "tree": "", "files": 0, "bytes": 0, "error": "", "hit": false, "base": "", "hashed_files": 0, "hashed_bytes": 0, "uploaded_bytes": 0, "skipped_bytes": 0}),
    )
}

fn rebind(st: &mut State, rq: &Value) -> Answer {
    let epoch = rq["epoch"].as_u64().filter(|e| *e > 0);
    let epoch = epoch.ok_or_else(|| invalid("epoch must be 1 or more"))?;
    if epoch < st.epoch {
        return Err((
            "vcs_claim_lost",
            "epoch is below the epoch in force".to_owned(),
        ));
    }
    st.epoch = epoch;
    st.rebind_grant = rq["grant"].as_str().map(str::to_owned);
    Ok(json!({"epoch": epoch}))
}

fn workspace(st: &mut State, rq: &Value) -> Answer {
    let sha = rq["sha"].as_str().unwrap_or("");
    let commit = rq["commit"].as_str().unwrap_or("");
    let generation = rq["generation"].as_i64().unwrap_or(0);
    if !is_hex(sha) || !is_sha(commit) {
        return Err(invalid("bad workspace report"));
    }
    if generation < 1 {
        return Err(("vcs_object_invalid", "generation below 1".to_owned()));
    }
    st.reports
        .push((sha.to_owned(), commit.to_owned(), generation));
    Ok(json!({}))
}

fn trees(st: &State, rq: &Value) -> Answer {
    let root = rq["sha"].as_str().unwrap_or("");
    let max = rq["max_size"].as_u64().unwrap_or(u64::MAX);
    let mut queue = std::collections::VecDeque::from([root.to_owned()]);
    let (mut out, mut total) = (vec![], 0u64);
    while let Some(id) = queue.pop_front() {
        match st.objects.get(&id) {
            Some((kind, data)) if kind == "tree" => {
                total += data.len() as u64;
                if total > max && !out.is_empty() {
                    break;
                }
                let tree = gix::objs::TreeRef::from_bytes(data, gix::hash::Kind::Sha1).unwrap();
                queue.extend(
                    tree.entries
                        .iter()
                        .filter(|e| e.mode.is_tree())
                        .map(|e| e.oid.to_string()),
                );
                out.push(json!({"type": "tree", "data": B64.encode(data)}));
            }
            None if out.is_empty() => return Err(not_found()),
            _ => {}
        }
    }
    Ok(json!({"objects": out}))
}

fn walk(st: &mut State, rq: &Value) -> Answer {
    let start = rq["sha"].as_str().unwrap_or("");
    if st.walk_repeats
        && let Some((kind, data)) = st.objects.get(start)
        && kind == "commit"
    {
        let one = json!({"type": "commit", "data": B64.encode(data)});
        return Ok(json!({"objects": [one.clone(), one]}));
    }
    if st.walk_unrelated {
        let other = st
            .objects
            .iter()
            .find(|(sha, (kind, _))| kind == "commit" && sha.as_str() != start);
        if let Some((_, (_, data))) = other {
            return Ok(json!({"objects": [{"type": "commit", "data": B64.encode(data)}]}));
        }
    }
    st.walk_limits.push(rq["limit"].as_u64().unwrap_or(1000));
    let limit = usize::try_from(rq["limit"].as_u64().unwrap_or(1000)).unwrap_or(1000);
    let mut queue = std::collections::VecDeque::from([start.to_owned()]);
    let (mut held, mut out) = (HashSet::new(), vec![]);
    while out.len() < limit {
        let Some(id) = queue.pop_front() else { break };
        if held.contains(&id) {
            continue;
        }
        match st.objects.get(&id) {
            Some((kind, data)) if kind == "commit" => {
                for line in String::from_utf8_lossy(data).lines() {
                    match line.strip_prefix("parent ") {
                        Some(parent) => queue.push_back(parent.to_owned()),
                        None if line.is_empty() => break,
                        None => {}
                    }
                }
                out.push(json!({"type": "commit", "data": B64.encode(data)}));
                held.insert(id);
            }
            Some(_) => return Err(invalid("not a commit")),
            None if out.is_empty() => return Err(not_found()),
            None => {}
        }
    }
    Ok(json!({"objects": out}))
}

fn getbatch(st: &mut State, rq: &Value) -> Answer {
    let max = rq["max_size"].as_u64();
    let (mut datas, mut large, mut total) = (vec![], vec![], 0u64);
    for (i, sha) in sha_list(rq)?.into_iter().enumerate() {
        let (_, d) = st.objects.get(sha).ok_or_else(not_found)?;
        if max.is_some_and(|m| d.len() as u64 > m) {
            large.push(i);
            datas.push(String::new());
            continue;
        }
        total += d.len() as u64;
        datas.push(B64.encode(d));
    }
    if total > MAX_OBJECT_BYTES {
        return Err(("vcs_object_too_large", "answer too large".to_owned()));
    }
    Ok(json!({"datas": datas, "large": large}))
}

fn opheads(st: &mut State, rq: &Value) -> Answer {
    let Some((generation, heads)) = st.opheads.clone() else {
        return Err(("unknown_op", "unknown op".to_owned()));
    };
    st.cached_reads += u64::from(rq["cached"].as_bool() == Some(true));
    let swapped: Vec<String> = rq["heads"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(|h| h.as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default();
    match rq["expect"].as_i64() {
        Some(_) if !swapped.is_empty() && st.fail_swap.is_some() => {
            let code: &'static str = Box::leak(st.fail_swap.clone().unwrap().into_boxed_str());
            Err((code, "the swap is set to fail".to_owned()))
        }
        Some(e) if !swapped.is_empty() => {
            if let Some(ms) = st.stall_swap_ms.take() {
                std::thread::sleep(std::time::Duration::from_millis(ms));
            }
            if e != generation {
                return Err(("vcs_generation_conflict", "the generation moved".to_owned()));
            }
            for h in &swapped {
                let named = |d: &Vec<u8>| {
                    st.op_objects.keys().any(|(k, id)| {
                        k == "views"
                            && hex::decode(id).is_ok_and(|v| d.windows(v.len()).any(|w| w == v))
                    })
                };
                if !st
                    .op_objects
                    .get(&("operations".to_owned(), h.clone()))
                    .is_some_and(named)
                {
                    st.swapped_unstored.push(h.clone());
                }
            }
            if let Some(dir) = st.readonly_after_swap.take() {
                std::fs::set_permissions(dir, std::os::unix::fs::PermissionsExt::from_mode(0o555))
                    .unwrap();
            }
            st.swaps += 1;
            st.opheads = Some((generation + 1, swapped.clone()));
            Ok(json!({"gen": generation + 1, "heads": swapped}))
        }
        _ => Ok(json!({"gen": generation, "heads": heads})),
    }
}

fn commit_small(st: &mut State, rq: &Value) -> Answer {
    if st.small_refused {
        return Err(("unknown_op", "unknown op".to_owned()));
    }
    if let Some(code) = st.fail_small.clone() {
        let code: &'static str = Box::leak(code.into_boxed_str());
        return Err((code, code.to_owned()));
    }
    let (generation, _) = st
        .opheads
        .clone()
        .ok_or_else(|| ("unknown_op", "unknown op".to_owned()))?;
    let objects = rq["objects"]
        .as_array()
        .ok_or_else(|| invalid("bad objects"))?;
    let ops = rq["ops"].as_array().ok_or_else(|| invalid("bad ops"))?;
    if rq["id"].as_str().is_none_or(str::is_empty)
        || rq["heads"].as_array().is_none_or(Vec::is_empty)
        || objects.len() + ops.len() > 128
        || rq["expect"].as_i64().is_none_or(|e| e < 0)
    {
        return Err(invalid("bad commitsmall"));
    }
    if rq["expect"].as_i64() != Some(generation) {
        return Err(("vcs_generation_conflict", "the generation moved".to_owned()));
    }
    for o in objects {
        store(st, &o["type"], &o["data"])?;
    }
    for o in ops {
        let kind = o["type"]
            .as_str()
            .filter(|k| ["operations", "views"].contains(k));
        let sha = o["sha"].as_str().filter(|s| is_hex(s));
        let (Some(kind), Some(sha)) = (kind, sha) else {
            return Err(invalid("bad op object name"));
        };
        let data = decode(&o["data"], "data is not base64")?;
        st.op_objects
            .insert((kind.to_owned(), sha.to_owned()), data);
    }
    opheads(
        st,
        &json!({"op": "opheads", "expect": generation, "heads": rq["heads"]}),
    )
}

fn op_object(st: &mut State, rq: &Value) -> Answer {
    if rq["op"].as_str() == Some("putop")
        && let Some(ms) = st.stall_putop_ms.take()
    {
        std::thread::sleep(std::time::Duration::from_millis(ms));
    }
    let kind = rq["type"]
        .as_str()
        .filter(|k| ["operations", "views"].contains(k));
    let sha = rq["sha"].as_str().filter(|s| is_hex(s));
    let (Some(kind), Some(sha)) = (kind, sha) else {
        return Err(invalid("bad op object name"));
    };
    let key = (kind.to_owned(), sha.to_owned());
    if rq["op"] == "putop" {
        let data = decode(&rq["data"], "data is not base64")?;
        st.op_objects.insert(key, data);
        return Ok(json!({}));
    }
    let data = st.op_objects.get(&key).ok_or_else(not_found)?;
    Ok(json!({"data": B64.encode(data)}))
}

fn refs(st: &mut State, rq: &Value) -> Answer {
    let name = rq["name"].as_str().unwrap_or_default();
    let view = |n: &str, r: &(String, i64)| json!({"name": n, "commit": r.0, "generation": r.1});
    if rq["op"] == "refs" {
        if !name.is_empty() && !valid_ref_name(name) {
            return Err(invalid("bad ref name"));
        }
        if name.is_empty() {
            let all: Vec<Value> = st.refs.iter().map(|(n, r)| view(n, r)).collect();
            return Ok(json!({ "refs": all }));
        }
        let home = st.home.clone();
        let Some(found) = st.refs.get(name) else {
            let mut rs = fail(st, "vcs_not_found", "not found");
            if let Some(home) = home {
                rs["home"] = home.into();
            }
            return Ok(rs);
        };
        let mut found = view(name, found);
        if let Some(home) = home {
            found["home"] = home.into();
        }
        return Ok(json!({ "ref": found }));
    }
    if st.home.is_none() && rq["wait"].as_bool().unwrap_or(false) {
        return Err(invalid("a wait of a repo that has no home"));
    }
    let delete = rq["delete"].as_bool().unwrap_or(false);
    let expect = rq["expect"].as_i64().unwrap_or(0);
    let commit = rq["commit"].as_str().unwrap_or("");
    let bad = !valid_ref_name(name) || expect < 0 || (delete && expect < 1);
    if bad || (!delete && !is_sha(commit)) {
        return Err(invalid("bad swapref"));
    }
    st.ref_swaps.push(name.to_owned());
    if st.busy_ref.as_deref() == Some(name) {
        return Err(("vcs_busy", "the repository is moving".to_owned()));
    }
    if st.home_pushing {
        return Err(("vcs_home_pushing", "the commit is on its way".to_owned()));
    }
    let stored = st.refs.get(name).cloned();
    if stored.as_ref().map_or(0, |r| r.1) != expect {
        let mut rs = fail(st, "vcs_generation_conflict", "the ref moved");
        if let Some(r) = &stored {
            rs["ref"] = view(name, r);
        }
        return Ok(rs);
    }
    if delete {
        st.refs.remove(name);
        return Ok(json!({}));
    }
    st.ref_counter += 1;
    let next = (commit.to_owned(), st.ref_counter);
    st.refs.insert(name.to_owned(), next.clone());
    Ok(json!({"ref": view(name, &next)}))
}

fn meet_putops<'a>(
    state: &'a Mutex<State>,
    mut st: std::sync::MutexGuard<'a, State>,
) -> std::sync::MutexGuard<'a, State> {
    st.putops_inflight += 1;
    st.putops_peak = st.putops_peak.max(st.putops_inflight);
    let give_up = std::time::Instant::now() + std::time::Duration::from_secs(1);
    while st.putops_inflight < st.hold_putops && std::time::Instant::now() < give_up {
        drop(st);
        std::thread::yield_now();
        st = state.lock().unwrap();
    }
    st.putops_inflight -= 1;
    st
}

fn serve(conn: UnixStream, state: Arc<Mutex<State>>) {
    let mut w = conn.try_clone().unwrap();
    let mut uploads = Uploads::default();
    for line in BufReader::new(conn).lines() {
        let Ok(line) = line else { return };
        let mut st = state.lock().unwrap();
        st.lines += 1;
        let dropped = st.drop_request_of.clone().filter(|op| {
            serde_json::from_str::<Value>(&line).is_ok_and(|v| v["op"] == op.as_str())
        });
        if dropped.is_some() {
            st.drop_request_of = None;
            hold_drop(&state, st);
            return;
        }
        let rs = reply(&mut st, &line, &mut uploads);
        let request = serde_json::from_str::<Value>(&line).unwrap_or_default();
        if st.mute || (st.mute_whoami && request["op"] == "whoami") {
            return;
        }
        note_overlap(&mut st, &request);
        let delayed = st.delay_only.is_empty() || st.delay_only.iter().any(|k| line.contains(k));
        st = delay_read(&state, st, &request, delayed);
        let lost = st.lose_answer_of.clone().filter(|op| {
            serde_json::from_str::<Value>(&line).is_ok_and(|v| v["op"] == op.as_str())
        });
        if lost.is_some() {
            st.lose_answer_of = None;
            return;
        }
        if st.hold_gets > 0 && delayed && request["op"] == "get" {
            st = hold_get(&state, st);
        }
        if st.hold_walk && request["op"] == "walk" {
            drop(st);
            hold_while(&state, |st| st.hold_walk);
            st = state.lock().unwrap();
        }
        if st.hold_putops > 0 && request["op"] == "putop" {
            st = meet_putops(&state, st);
        }
        st = stall(&state, st, &line);
        if st.hold_putop && request["op"] == "putop" {
            drop(st);
            hold_while(&state, |st| st.hold_putop);
            st = state.lock().unwrap();
        }
        st = hold_blobappend(&state, st, &request);
        let delay = (st.delay_putbatch_ms > 0 || st.hold_putbatch) && request["op"] == "putbatch";
        if delay {
            let ms = st.delay_putbatch_ms;
            drop(st);
            wait_putbatch(&state, ms);
            let mut after = state.lock().unwrap();
            after.putbatches_answered += 1;
            after.putbatches_waiting -= 1;
            st = after;
        }
        let no_newline = st.no_newline_of.clone();
        if reply_is_lost(st, &request) {
            return;
        }
        let mut out = serde_json::to_vec(&rs).unwrap();
        out.push(b'\n');
        if no_newline.is_some() && no_newline.as_deref() == request["op"].as_str() {
            out.pop();
        }
        if w.write_all(&out).is_err() || out.last() != Some(&b'\n') {
            return;
        }
        if request["op"] == "putbatch" {
            state.lock().unwrap().putbatches_acked += 1;
        }
    }
}

fn delay_read<'a>(
    state: &'a Mutex<State>,
    mut st: MutexGuard<'a, State>,
    request: &Value,
    delayed: bool,
) -> MutexGuard<'a, State> {
    let read = request["op"]
        .as_str()
        .filter(|op| matches!(*op, "get" | "getop" | "getbatch"))
        .map(str::to_owned);
    let Some(op) = read.filter(|_| st.read_delay_ms > 0 && delayed) else {
        return st;
    };
    let delay = std::time::Duration::from_millis(st.read_delay_ms);
    let n = *st
        .reads_inflight
        .entry(op.clone())
        .and_modify(|n| *n += 1)
        .or_insert(1);
    let peak = st.reads_peak.entry(op.clone()).or_default();
    *peak = (*peak).max(n);
    let all = st.reads_inflight.values().sum();
    st.reads_peak_all = st.reads_peak_all.max(all);
    drop(st);
    std::thread::sleep(delay);
    let mut st = state.lock().unwrap();
    *st.reads_inflight.get_mut(&op).unwrap() -= 1;
    st
}

fn reply_is_lost(mut st: MutexGuard<'_, State>, request: &Value) -> bool {
    let lost = st
        .lose_reply_after_apply
        .as_deref()
        .is_some_and(|op| request["op"].as_str() == Some(op));
    if lost {
        st.lose_reply_after_apply = None;
    }
    lost
}

fn wait_putbatch(state: &Mutex<State>, ms: u64) {
    if ms > 0 {
        return std::thread::sleep(std::time::Duration::from_millis(ms));
    }
    hold_while(state, |st| st.hold_putbatch);
}

fn hold_blobappend<'a>(
    state: &'a Mutex<State>,
    st: MutexGuard<'a, State>,
    request: &Value,
) -> MutexGuard<'a, State> {
    if !(st.hold_blobappend && request["op"] == "blobappend") {
        return st;
    }
    drop(st);
    hold_while(state, |st| st.hold_blobappend);
    state.lock().unwrap()
}

fn hold_drop(state: &Mutex<State>, mut st: MutexGuard<'_, State>) {
    if st.hold_drop {
        st.drop_waiting = true;
        drop(st);
        hold_while(state, |st| st.hold_drop);
    }
}

fn hold_while(state: &Mutex<State>, held: impl Fn(&State) -> bool) {
    let give_up = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while held(&state.lock().unwrap()) && std::time::Instant::now() < give_up {
        std::thread::sleep(std::time::Duration::from_millis(2));
    }
}

fn note_overlap(st: &mut State, request: &Value) {
    let waiting = st.putbatches_waiting > 0;
    match request["op"].as_str() {
        Some("putop") if waiting => st.putops_during_putbatch += 1,
        Some("opheads")
            if waiting && request["heads"].as_array().is_some_and(|h| !h.is_empty()) =>
        {
            st.swaps_during_putbatch += 1;
        }
        Some("putbatch") if st.delay_putbatch_ms > 0 || st.hold_putbatch => {
            st.putbatches_waiting += 1;
        }
        _ => {}
    }
}

fn hold_get<'a>(state: &'a Mutex<State>, mut st: MutexGuard<'a, State>) -> MutexGuard<'a, State> {
    st.gets_held += 1;
    let held = st.gets_held;
    let peak = st.reads_peak.entry("get".into()).or_default();
    *peak = (*peak).max(held);
    let give_up = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while st.reads_peak["get"] < st.hold_gets && std::time::Instant::now() < give_up {
        drop(st);
        std::thread::yield_now();
        st = state.lock().unwrap();
    }
    st.gets_held -= 1;
    st
}

fn stall<'a>(
    state: &'a Mutex<State>,
    mut st: MutexGuard<'a, State>,
    line: &str,
) -> MutexGuard<'a, State> {
    let named = (!st.stalled || st.stall_every)
        && st
            .stall
            .as_deref()
            .is_some_and(|op| serde_json::from_str::<Value>(line).is_ok_and(|v| v["op"] == op));
    if named {
        st.stalled = true;
        while st.stall.is_some() {
            drop(st);
            std::thread::sleep(std::time::Duration::from_millis(1));
            st = state.lock().unwrap();
        }
    }
    st
}

fn reply(st: &mut State, line: &str, up: &mut Uploads) -> Value {
    if line.len() > st.max_line {
        return fail(st, "line_too_long", "the request line is too long");
    }
    let Ok(rq) = serde_json::from_str::<Value>(line) else {
        return fail(st, "invalid_request", "not JSON");
    };
    let op = rq["op"].as_str().unwrap_or("").to_owned();
    *st.ops.entry(op.clone()).or_default() += 1;
    st.arrived.notify_all();
    st.log.push(op.clone());
    if let Some((_, fails, code)) = st.fail_after.clone().filter(|(after, _, _)| *after == op) {
        st.failing.insert(fails, code);
    }
    if let Some(tp) = rq["traceparent"].as_str() {
        st.traceparents.push(tp.to_owned());
    }
    let result = if st.unsupported.contains(&op) {
        Err(("unknown_op", "unknown op".to_owned()))
    } else {
        answer(st, &rq, up)
    };
    match result {
        Ok(mut v) => {
            if st.codeless
                && let Some(o) = v.as_object_mut()
            {
                o.remove("code");
            }
            v
        }
        Err((code, err)) => fail(st, code, &err),
    }
}

/// An in-memory object store.
#[derive(Debug, Default)]
pub struct MemStore {
    objects: Mutex<HashMap<gix::ObjectId, (Kind, Vec<u8>)>>,
}

impl MemStore {
    pub fn len(&self) -> usize {
        self.objects.lock().unwrap().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn all(&self) -> HashMap<gix::ObjectId, (Kind, Vec<u8>)> {
        self.objects.lock().unwrap().clone()
    }
}

impl ObjectStore for MemStore {
    fn get(&self, id: &gix::ObjectId) -> StoreResult<(Kind, Vec<u8>)> {
        let found = self.objects.lock().unwrap().get(id).cloned();
        found.ok_or_else(|| StoreError::NotFound(id.to_string()))
    }

    fn put(&self, kind: Kind, data: &[u8]) -> StoreResult<gix::ObjectId> {
        let id = hash_object(kind, data);
        let mut objects = self.objects.lock().unwrap();
        objects.entry(id).or_insert_with(|| (kind, data.to_vec()));
        Ok(id)
    }
}
pub struct Fixture {
    pub daemon: FakeDaemon,
    pub backend: NativeBackend,
    pub dir: tempfile::TempDir,
}

impl Fixture {
    pub fn new() -> Self {
        Self::with(FakeDaemon::start(true))
    }

    pub fn with(daemon: FakeDaemon) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(CtlClient::new(daemon.path()));
        let backend = NativeBackend::new(store, dir.path(), true).unwrap();
        Self {
            daemon,
            backend,
            dir,
        }
    }

    pub fn tree(&self, files: &BTreeMap<&str, &str>) -> TreeId {
        self.tree_at(RepoPath::root(), files)
    }

    fn tree_at(&self, dir: &RepoPath, files: &BTreeMap<&str, &str>) -> TreeId {
        let mut entries: BTreeMap<&str, TreeValue> = BTreeMap::new();
        let mut below: BTreeMap<&str, BTreeMap<&str, &str>> = BTreeMap::new();
        for (name, body) in files {
            match name.split_once('/') {
                Some((head, rest)) => {
                    below.entry(head).or_default().insert(rest, body);
                }
                None => {
                    let id = block_on(self.backend.write_file(dir, &mut body.as_bytes())).unwrap();
                    let file = TreeValue::File {
                        id,
                        executable: false,
                        copy_id: CopyId::placeholder(),
                    };
                    entries.insert(name, file);
                }
            }
        }
        for (head, sub) in &below {
            let path = dir.join(&RepoPathComponentBuf::new(*head).unwrap());
            entries.insert(head, TreeValue::Tree(self.tree_at(&path, sub)));
        }
        let entries = entries
            .into_iter()
            .map(|(name, v)| (RepoPathComponentBuf::new(name).unwrap(), v))
            .collect();
        let t = Tree::from_sorted_entries(entries);
        let id = block_on(self.backend.write_tree(dir, &t)).unwrap();
        self.backend.object_store().flush_deferred().unwrap();
        id
    }

    pub fn commit(&self, tree: TreeId, seed: u8) -> String {
        self.commit_on(
            &[self.backend.root_commit_id().clone()],
            tree,
            u32::from(seed),
        )
    }

    /// Writes a commit with the given parents, and returns its ID.
    pub fn commit_on(&self, parents: &[CommitId], tree: TreeId, seed: u32) -> String {
        let change_id = ChangeId::from_bytes(
            &[
                seed.to_le_bytes(),
                seed.to_le_bytes(),
                seed.to_le_bytes(),
                seed.to_le_bytes(),
            ]
            .concat(),
        );
        self.commit_with_change(parents, tree, change_id, &format!("commit {seed}\n"))
    }

    /// Writes a commit with the given parents and change ID, as a land that rebases a commit does,
    /// and returns its ID.
    pub fn commit_with_change(
        &self,
        parents: &[CommitId],
        tree: TreeId,
        change_id: ChangeId,
        description: &str,
    ) -> String {
        let sig = Signature {
            name: "t".into(),
            email: "t@example.com".into(),
            timestamp: Timestamp {
                timestamp: MillisSinceEpoch(1_700_000_000_000),
                tz_offset: 0,
            },
        };
        let c = Commit {
            parents: parents.to_vec(),
            predecessors: vec![],
            root_tree: Merge::resolved(tree),
            conflict_labels: Merge::resolved(String::new()),
            change_id,
            description: description.to_owned(),
            author: sig.clone(),
            committer: sig,
            secure_sig: None,
        };
        let (id, _) = block_on(self.backend.write_commit(c, None)).unwrap();
        self.backend.object_store().flush_deferred().unwrap();
        id.hex()
    }

    pub fn jj(&self, cwd: &Path, args: &[&str]) -> String {
        self.jj_env(cwd, args, &[])
    }

    pub fn jj_env(&self, cwd: &Path, args: &[&str], env: &[(&str, &str)]) -> String {
        let (ok, text) = self.jj_try(cwd, args, env);
        assert!(ok, "jj {args:?} failed:\n{text}");
        text
    }
}

impl Default for Fixture {
    fn default() -> Self {
        Self::new()
    }
}

pub fn write_tree(dir: &Path, files: &BTreeMap<&str, &str>) {
    for (name, body) in files {
        let path = dir.join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, body).unwrap();
    }
}

impl Fixture {
    /// Runs `jj` and returns whether it succeeded and what it printed. An `env` value of `UNSET`
    /// removes the variable.
    pub fn jj_try(&self, cwd: &Path, args: &[&str], env: &[(&str, &str)]) -> (bool, String) {
        let out = self.command(cwd, args, env).output().unwrap();
        let text = format!(
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        (out.status.success(), text)
    }

    pub fn command(&self, cwd: &Path, args: &[&str], env: &[(&str, &str)]) -> Command {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_jj"));
        cmd.args(args)
            .current_dir(cwd)
            .env("HOME", self.dir.path())
            .env("XDG_CONFIG_HOME", self.dir.path())
            .env("JJ_CONFIG", self.dir.path().join("none.toml"))
            .env("JJ_USER", "t")
            .env("JJ_EMAIL", "t@example.com")
            .env_remove("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT")
            .env_remove("MOTTE_SMALL_COMMIT")
            .env("MOTTE_VFS_SOCK", self.daemon.path());
        if std::env::var_os("MOTTE_TEST_VIA_SERVER").is_some() {
            cmd.env("MOTTE_JJ_SERVER", "eager")
                .env("MOTTE_JJ_SERVER_DIR", self.dir.path().join("servers"))
                .env("MOTTE_JJ_SERVER_IDLE_SECS", "60");
        }
        for (k, v) in env {
            if *v == UNSET {
                cmd.env_remove(k);
            } else {
                cmd.env(k, v);
            }
        }
        cmd
    }

    /// Makes a mount directory holding `files`, a daemon that shows their tree, and a workspace
    /// initialized on a commit of that tree with `extra` arguments of `jj motte init`.
    pub fn workspace(&self, files: &BTreeMap<&str, &str>, extra: &[&str]) -> Workspace {
        let tree = self.tree(files);
        let commit = self.commit(tree.clone(), 1);
        self.daemon.state.lock().unwrap().base_tree = tree.hex();
        let mount = self.dir.path().join("mount");
        let jj_root = self.dir.path().join("jjroot");
        std::fs::create_dir(&mount).unwrap();
        write_tree(&mount, files);
        let mut args = vec![
            "motte",
            "init",
            "--sock",
            self.daemon.path().to_str().unwrap(),
            "--commit",
            &commit,
            "--jj-root",
            jj_root.to_str().unwrap(),
        ];
        args.extend_from_slice(extra);
        self.jj(&mount, &args);
        Workspace {
            mount,
            jj_root,
            commit,
        }
    }
}

pub struct Workspace {
    pub mount: PathBuf,
    pub jj_root: PathBuf,
    pub commit: String,
}

/// Stores an object in the fake daemon and returns its SHA.
pub fn put(d: &FakeDaemon, kind: &str, data: &[u8]) -> String {
    let sha = hash_object(kind_of(kind).unwrap(), data).to_string();
    let mut st = d.state.lock().unwrap();
    st.objects
        .insert(sha.clone(), (kind.to_owned(), data.to_vec()));
    sha
}

pub type Posts = std::sync::mpsc::Receiver<Vec<u8>>;

/// Accepts OTLP/HTTP posts.
pub fn collector() -> (String, Posts) {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", l.local_addr().unwrap());
    let (tx, got) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        for conn in l.incoming() {
            let Ok(mut conn) = conn else { return };
            let mut r = BufReader::new(conn.try_clone().unwrap());
            let mut line = String::new();
            let mut len = 0;
            loop {
                line.clear();
                r.read_line(&mut line).unwrap();
                if line.trim().is_empty() {
                    break;
                }
                if let Some(v) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                    len = v.trim().parse().unwrap();
                }
            }
            let mut body = vec![0; len];
            r.read_exact(&mut body).unwrap();
            tx.send(body).unwrap();
            conn.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                .unwrap();
        }
    });
    (url, got)
}

pub fn span_attrs(body: &[u8], name: &str) -> Option<BTreeMap<String, String>> {
    use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest as Request;
    use opentelemetry_proto::tonic::common::v1::any_value::Value;
    use prost::Message as _;
    let spans = Request::decode(body).unwrap().resource_spans;
    let span = spans.into_iter().flat_map(|r| r.scope_spans);
    let span = span.flat_map(|s| s.spans).find(|s| s.name == name)?;
    let text = |a: opentelemetry_proto::tonic::common::v1::KeyValue| match a.value?.value? {
        Value::StringValue(s) => Some((a.key, s)),
        Value::IntValue(i) => Some((a.key, i.to_string())),
        Value::BoolValue(b) => Some((a.key, b.to_string())),
        _ => None,
    };
    Some(span.attributes.into_iter().filter_map(text).collect())
}
