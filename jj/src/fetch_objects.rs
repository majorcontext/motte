use std::collections::{HashMap, HashSet};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use gix::objs::Find as _;
use gix::objs::FindHeader as _;
use gix::objs::Kind;
use jj_lib::backend::CommitId;
use jj_lib::index::Index;
use motte_jj::ctl::{
    Code, CtlClient, HASH_KIND, MAX_OBJECT_BYTES, ObjectStore as _, StoreError, hash_object,
};

use crate::init_cmd::WALK_LIMIT;
use crate::push::{Fail, Outcome, blob_fail, store_fail};
use crate::push_git::Git;

/// Most objects, and bytes, that one `putbatch` carries.
const BATCH_OBJECTS: usize = 64;
const BATCH_BYTES: usize = 8 << 20;
const RAW_BYTES: usize = 64 << 20;
const COMMIT_SEED: usize = 4096;
const PREFETCH_COMMITS: usize = 16384;
const PREFETCH_WORKERS: usize = 8;
/// Most bytes of daemon reads that the first pass of `store` keeps for the second; a fetch that
/// changes many directories reads the rest from the daemon again rather than hold every old tree.
const FETCHED_BYTES: usize = 64 << 20;
/// Most new trees that the read ahead of `store` compares, which bounds what it notes for them.
const READ_AHEAD_TREES: usize = 16384;

#[derive(Default)]
struct Fetched {
    objects: HashMap<gix::ObjectId, Vec<u8>>,
    bytes: usize,
    cap: usize,
}

impl Fetched {
    fn new(cap: usize) -> Self {
        Self {
            cap,
            ..Self::default()
        }
    }

    fn get(&self, id: &gix::ObjectId) -> Option<&Vec<u8>> {
        self.objects.get(id)
    }

    fn keep(&mut self, id: gix::ObjectId, data: &[u8]) {
        if self.bytes + data.len() > self.cap || self.objects.contains_key(&id) {
            return;
        }
        self.bytes += data.len();
        self.objects.insert(id, data.to_vec());
    }
}

pub enum Walk {
    /// The new commits, parents first, those among them whose parents origin did not send (the
    /// shallow roots), and the bytes of those that came from the daemon, as far as they fit.
    Done {
        commits: Vec<gix::ObjectId>,
        shallow: Vec<gix::ObjectId>,
        raw: HashMap<gix::ObjectId, Vec<u8>>,
    },
    /// A parent is in neither the transport repo nor the daemon: fetch more history.
    Deeper,
    /// A walk of `Rule::Proof` met a bound, and says which.
    Stopped(&'static str),
}

/// Where a walk reads and when it ends.
#[derive(Clone, Copy)]
pub enum Rule {
    /// A transport repo, then the daemon. Until the `last` attempt, a missing parent asks for more
    /// history. With `whole`, a commit that only the daemon holds counts as missing.
    Git { last: bool, whole: bool },
    /// The daemon alone.
    Store,
    /// The daemon alone, for a proof that needs the bytes of every commit before `until`.
    Proof { until: std::time::Instant },
}

impl Rule {
    fn over(self) -> bool {
        matches!(self, Self::Proof { until } if std::time::Instant::now() >= until)
    }
}

pub(crate) const SLOW: &str = "slow";
pub(crate) const TOO_MANY: &str = "too_many";

pub struct Stored {
    pub objects: u64,
    pub bytes: u64,
}

/// An object of the transport repo, if there is one, or else of the daemon, which holds what
/// origin sent before.
fn read(
    ctl: &CtlClient,
    odb: Option<&gix::odb::Handle>,
    id: &gix::ObjectId,
) -> Result<Option<(Vec<u8>, bool)>, Fail> {
    let mut buf = vec![];
    let local = match odb {
        Some(odb) => {
            let header = odb
                .try_header(id)
                .map_err(|e| Fail::new(Outcome::Network, format!("cannot read {id}: {e}")))?;
            if header.is_some_and(|h| h.size > MAX_OBJECT_BYTES) {
                return Err(Fail::new(
                    Outcome::Refused,
                    format!("object {id} is over 16 MiB and cannot be a commit or a tree"),
                ));
            }
            odb.try_find(id, &mut buf)
                .map_err(|e| Fail::new(Outcome::Network, format!("cannot read {id}: {e}")))?
                .is_some()
        }
        None => false,
    };
    if local {
        return Ok(Some((buf, true)));
    }
    match ctl.get(id) {
        Ok((_, data)) => Ok(Some((data, false))),
        Err(StoreError::NotFound(_)) => Ok(None),
        Err(e) => Err(store_fail(e, "fetched")),
    }
}

async fn prefetch(
    ctl: &CtlClient,
    index: &dyn Index,
    tips: &[gix::ObjectId],
) -> Result<HashMap<gix::ObjectId, Vec<u8>>, Fail> {
    let mut todo = vec![];
    for tip in tips {
        let id = CommitId::from_bytes(tip.as_bytes());
        if !index.has_id(&id).await.unwrap_or(false) {
            todo.push(*tip);
        }
    }
    let (held, lost) = (Mutex::new(HashMap::new()), Mutex::new(None));
    let next = AtomicUsize::new(0);
    let bytes = AtomicUsize::new(0);
    std::thread::scope(|scope| {
        for _ in 0..motte_jj::stores::prefetch_width()
            .min(PREFETCH_WORKERS)
            .min(todo.len())
        {
            scope.spawn(motte_jj::context::bound_with(
                Some(ctl.context().clone()),
                || {
                    while let Some(tip) = todo.get(next.fetch_add(1, Ordering::Relaxed)) {
                        let walked = ctl.walk(tip, WALK_LIMIT);
                        if let Err(e) = &walked
                            && e.is(&Code::ClaimLost)
                        {
                            *lost.lock().unwrap() = walked.err();
                            return;
                        }
                        if let Ok(Some(commits)) = walked {
                            let mut held = held.lock().unwrap();
                            for raw in commits {
                                let total =
                                    bytes.fetch_add(raw.len(), Ordering::Relaxed) + raw.len();
                                if total > RAW_BYTES || held.len() >= PREFETCH_COMMITS {
                                    break;
                                }
                                held.insert(hash_object(Kind::Commit, &raw), raw);
                            }
                        }
                    }
                },
            ));
        }
    });
    match lost.into_inner().unwrap() {
        Some(e) => Err(store_fail(e, "fetched")),
        None => Ok(held.into_inner().unwrap()),
    }
}

fn retain(
    held: &mut HashMap<gix::ObjectId, Vec<u8>>,
    kept: &mut usize,
    id: gix::ObjectId,
    raw: Vec<u8>,
) -> bool {
    let fits = held.len() < COMMIT_SEED && *kept + raw.len() <= RAW_BYTES;
    if fits {
        *kept += raw.len();
        held.insert(id, raw);
    }
    fits
}

pub(crate) fn parse<'a>(
    id: &gix::ObjectId,
    raw: &'a [u8],
) -> Result<gix::objs::CommitRef<'a>, Fail> {
    gix::objs::CommitRef::from_bytes(raw, HASH_KIND)
        .map_err(|e| Fail::new(Outcome::Refused, format!("bad commit {id}: {e}")))
}

/// Where a walk reads its commits.
struct Commits<'a> {
    ctl: &'a CtlClient,
    odb: Option<&'a gix::odb::Handle>,
    index: &'a dyn Index,
    whole: bool,
    asked: bool,
    held: HashMap<gix::ObjectId, Vec<u8>>,
}

impl<'a> Commits<'a> {
    async fn new(
        ctl: &'a CtlClient,
        odb: Option<&'a gix::odb::Handle>,
        index: &'a dyn Index,
        tips: &[gix::ObjectId],
        whole: bool,
    ) -> Result<Self, Fail> {
        Ok(Self {
            ctl,
            odb,
            index,
            whole,
            asked: odb.is_none(),
            held: match odb {
                None => prefetch(ctl, index, tips).await?,
                Some(_) => HashMap::new(),
            },
        })
    }

    /// The bytes of a commit, and whether they are of the transport repo.
    async fn read(&mut self, id: &gix::ObjectId) -> Result<Option<(Vec<u8>, bool)>, Fail> {
        if self.odb.is_some_and(|odb| !absent(odb, id)) {
            return read(self.ctl, self.odb, id);
        }
        if self.whole {
            return Ok(None);
        }
        if !self.asked {
            // One request for the history below, which the walk otherwise reads commit by commit.
            self.held = prefetch(self.ctl, self.index, &[*id]).await?;
            self.asked = true;
        }
        match self.held.remove(id) {
            Some(raw) => Ok(Some((raw, false))),
            None => read(self.ctl, self.odb, id),
        }
    }
}

/// The parents of a commit that jj can represent.
fn parents(id: &gix::ObjectId, raw: &[u8]) -> Result<Vec<gix::ObjectId>, Fail> {
    let commit = parse(id, raw)?;
    if let Some(encoding) = commit.encoding
        && !encoding.eq_ignore_ascii_case(b"utf-8")
    {
        return Err(Fail::new(
            Outcome::Refused,
            format!("commit {id} has the encoding {encoding}, which jj cannot represent"),
        ));
    }
    Ok(commit.parents().collect())
}

/// Walks from `tips` to the commits that the jj index holds, and refuses a commit whose message
/// jj cannot represent. A commit that only the daemon holds joins the walk, because jj has not
/// indexed it, and its parents may be missing. At the last attempt a missing parent ends the walk
/// at its child, a shallow root, and without a transport repo a parent more than `WALK_LIMIT`
/// commits from its tip counts as missing; otherwise the walk asks for more history. A commit in `known`,
/// a root that an earlier fetch recorded, stays a root and the walk stops there.
pub async fn walk(
    ctl: &CtlClient,
    odb: Option<&gix::odb::Handle>,
    index: &dyn Index,
    known: &HashSet<CommitId>,
    tips: &[gix::ObjectId],
    rule: Rule,
) -> Result<Walk, Fail> {
    let (last, whole) = match rule {
        Rule::Git { last, whole } => (last, whole),
        Rule::Store | Rule::Proof { .. } => (true, false),
    };
    if rule.over() {
        return Ok(Walk::Stopped(SLOW));
    }
    let mut from = Commits::new(ctl, odb, index, tips, whole).await?;
    let (mut raw_commits, mut kept) = (HashMap::new(), 0usize);
    let (mut seen, mut missing) = (HashSet::new(), HashSet::new());
    let (mut commits, mut shallow) = (vec![], HashSet::new());
    let limit = WALK_LIMIT * tips.len();
    let mut stack: Vec<(gix::ObjectId, bool, Option<gix::ObjectId>, usize)> =
        tips.iter().map(|t| (*t, false, None, 0)).collect();
    while let Some((id, expanded, child, depth)) = stack.pop() {
        if expanded {
            commits.push(id);
            continue;
        }
        if rule.over() {
            return Ok(Walk::Stopped(SLOW));
        }
        let jj_id = CommitId::from_bytes(id.as_bytes());
        if index.has_id(&jj_id).await.unwrap_or(false) {
            continue;
        }
        if known.contains(&jj_id) {
            if seen.insert(id) {
                commits.push(id);
                shallow.insert(id);
            }
            continue;
        }
        if let (true, Some(c), true) = (last, child, missing.contains(&id)) {
            shallow.insert(c);
            continue;
        }
        if !seen.insert(id) {
            continue;
        }
        let beyond = odb.is_none() && depth >= WALK_LIMIT;
        let found = if beyond { None } else { from.read(&id).await? };
        let Some((raw, local)) = found else {
            match child {
                Some(c) if last => {
                    missing.insert(id);
                    shallow.insert(c);
                    continue;
                }
                _ => return Ok(Walk::Deeper),
            }
        };
        if odb.is_some() && seen.len() - missing.len() > limit {
            return Err(Fail::new(
                Outcome::Refused,
                format!("more than {limit} new commits; fetch fewer bookmarks"),
            ));
        }
        let parents = parents(&id, &raw)?;
        stack.push((id, true, None, 0));
        stack.extend(parents.into_iter().map(|p| (p, false, Some(id), depth + 1)));
        if !local
            && !retain(&mut raw_commits, &mut kept, id, raw)
            && matches!(rule, Rule::Proof { .. })
        {
            return Ok(Walk::Stopped(TOO_MANY));
        }
    }
    Ok(Walk::Done {
        commits,
        shallow: shallow.into_iter().collect(),
        raw: raw_commits,
    })
}

/// Writes the commits and the trees and blobs that differ from the first parent to the daemon,
/// parents first, and each commit after its tree. A commit of `shallow` differs from nothing: the
/// daemon can hold a parent of it, but not with all of its objects. A commit that only the daemon
/// holds has nothing to write, and the caller has proven it.
pub fn store(
    ctl: &CtlClient,
    git: &Git,
    odb: &gix::odb::Handle,
    commits: &[gix::ObjectId],
    shallow: &[gix::ObjectId],
) -> Result<Stored, Fail> {
    let sent: Vec<gix::ObjectId> = commits
        .iter()
        .filter(|id| !absent(odb, id))
        .copied()
        .collect();
    let commits = sent.as_slice();
    let mut plan = Writer::new(ctl, git, odb, true);
    plan.roots.extend(shallow);
    plan.read_ahead(commits)?;
    plan.pass(commits)?;
    let plan_fetched = std::mem::take(&mut plan.fetched);
    let wanted: Vec<gix::ObjectId> = plan
        .blobs
        .into_iter()
        .filter(|id| !odb.try_header(id).is_ok_and(|h| h.is_some()))
        .collect();
    let mut proven = HashSet::new();
    if !wanted.is_empty() {
        let held = match ctl.has(&wanted) {
            Ok(held) => held,
            Err(e) if e.is(&Code::UnknownOp) => vec![false; wanted.len()],
            Err(e) => return Err(store_fail(e, "fetched")),
        };
        let mut absent = vec![];
        for (id, held) in wanted.into_iter().zip(held) {
            if held {
                proven.insert(id);
            } else {
                absent.push(id);
            }
        }
        if !absent.is_empty() {
            git.fetch_blobs(&absent)?;
        }
    }
    let mut w = Writer::new(ctl, git, odb, false);
    w.roots.extend(shallow);
    w.fetched = plan_fetched;
    w.proven = proven;
    w.pass(commits)?;
    w.flush()?;
    Ok(w.done)
}

/// Whether the transport repo surely lacks the object. One that it holds but cannot read is not
/// absent: the copy of the daemon must not hide that error.
pub(crate) fn absent(odb: &gix::odb::Handle, id: &gix::ObjectId) -> bool {
    matches!(odb.try_header(id), Ok(None))
}

pub(crate) struct Change {
    pub mode: gix::objs::tree::EntryMode,
    pub id: gix::ObjectId,
    /// The tree that the old tree holds at the same name.
    pub old_tree: Option<gix::ObjectId>,
}

/// The entries of the tree `raw` whose object differs from the one that `old` holds at their name.
pub(crate) fn changed(
    id: &gix::ObjectId,
    raw: &[u8],
    old: Option<&[u8]>,
) -> Result<Vec<Change>, Fail> {
    let old: HashMap<&gix::bstr::BStr, (gix::objs::tree::EntryMode, gix::ObjectId)> = old
        .and_then(|r| gix::objs::TreeRef::from_bytes(r, HASH_KIND).ok())
        .map(|t| {
            t.entries
                .iter()
                .map(|e| (e.filename, (e.mode, e.oid.to_owned())))
                .collect()
        })
        .unwrap_or_default();
    let tree = gix::objs::TreeRef::from_bytes(raw, HASH_KIND)
        .map_err(|e| Fail::new(Outcome::Refused, format!("bad tree {id}: {e}")))?;
    Ok(tree
        .entries
        .iter()
        .filter_map(|entry| {
            let prior = old.get(entry.filename);
            let id = entry.oid.to_owned();
            prior.is_none_or(|(_, o)| *o != id).then(|| Change {
                mode: entry.mode,
                id,
                old_tree: prior.filter(|(m, _)| m.is_tree()).map(|(_, o)| *o),
            })
        })
        .collect())
}

struct Writer<'a> {
    ctl: &'a CtlClient,
    git: &'a Git,
    odb: &'a gix::odb::Handle,
    queue: Vec<(Kind, Vec<u8>)>,
    queued: usize,
    seen: HashSet<gix::ObjectId>,
    done: Stored,
    planning: bool,
    blobs: Vec<gix::ObjectId>,
    /// Daemon reads of one call of `store`, so the write pass does not repeat those of the plan.
    fetched: Fetched,
    /// Blobs that the daemon answered present, so the write pass does not read them to know.
    proven: HashSet<gix::ObjectId>,
    roots: HashSet<gix::ObjectId>,
}

impl<'a> Writer<'a> {
    fn new(ctl: &'a CtlClient, git: &'a Git, odb: &'a gix::odb::Handle, planning: bool) -> Self {
        Self {
            ctl,
            git,
            odb,
            queue: vec![],
            queued: 0,
            seen: HashSet::new(),
            done: Stored {
                objects: 0,
                bytes: 0,
            },
            planning,
            blobs: vec![],
            fetched: Fetched::new(FETCHED_BYTES),
            proven: HashSet::new(),
            roots: HashSet::new(),
        }
    }

    /// The commit whose tree the tree of `id` is compared with.
    fn base(&self, id: &gix::ObjectId, commit: &gix::objs::CommitRef<'_>) -> Option<gix::ObjectId> {
        commit.parents().next().filter(|_| !self.roots.contains(id))
    }

    fn lacks(&self, id: &gix::ObjectId) -> bool {
        self.fetched.get(id).is_none() && absent(self.odb, id)
    }

    /// The bytes of an object that `fetch_all` or the transport repo has, and whether they are of
    /// the transport repo. It asks the daemon for nothing.
    fn at_hand(&mut self, id: &gix::ObjectId) -> Option<(Vec<u8>, bool)> {
        if self.lacks(id) {
            return None;
        }
        self.read(id).ok().flatten()
    }

    /// Reads the parents and the trees that `pass` compares with, one level of the trees at a
    /// time and the objects of a level together, because `pass` alone waits for one after the
    /// other. It decides nothing but a lost claim: `pass` reads again what this leaves out, and
    /// reports the other errors.
    fn read_ahead(&mut self, commits: &[gix::ObjectId]) -> Result<(), Fail> {
        self.fetch_all(commits.to_vec())?;
        let mut heads = vec![];
        for id in commits {
            if let Some((raw, _)) = self.at_hand(id)
                && let Ok(commit) = parse(id, &raw)
            {
                heads.push((commit.tree(), self.base(id, &commit)));
            }
        }
        self.fetch_all(heads.iter().filter_map(|(_, p)| *p).collect())?;
        let (mut seen, mut level) = (HashSet::new(), vec![]);
        for (tree, parent) in heads {
            let old = parent
                .and_then(|p| Some((p, self.at_hand(&p)?.0)))
                .and_then(|(p, raw)| parse(&p, &raw).ok().map(|c| c.tree()));
            if seen.len() < READ_AHEAD_TREES && seen.insert(tree) {
                level.push((tree, old));
            }
        }
        while !level.is_empty() {
            let ids = level.iter().flat_map(|(tree, old)| [Some(*tree), *old]);
            self.fetch_all(ids.flatten().collect())?;
            let mut next = vec![];
            for (tree, old) in level {
                let old_raw = old.and_then(|o| self.at_hand(&o));
                if old.is_some() && old_raw.is_none() {
                    continue;
                }
                let Some((raw, true)) = self.at_hand(&tree) else {
                    continue;
                };
                let old_raw = old_raw.as_ref().map(|(raw, _)| raw.as_slice());
                for change in changed(&tree, &raw, old_raw).unwrap_or_default() {
                    if change.mode.is_tree()
                        && seen.len() < READ_AHEAD_TREES
                        && seen.insert(change.id)
                    {
                        next.push((change.id, change.old_tree));
                    }
                }
            }
            level = next;
        }
        Ok(())
    }

    /// Reads the objects of `ids` that neither the transport repo nor `fetched` has, several at
    /// a time, and keeps those that fit. Only a lost claim is an error.
    fn fetch_all(&mut self, mut ids: Vec<gix::ObjectId>) -> Result<(), Fail> {
        let mut seen = HashSet::new();
        ids.retain(|id| seen.insert(*id) && self.lacks(id));
        let (ctl, next) = (self.ctl, AtomicUsize::new(0));
        let stop = AtomicBool::new(self.fetched.bytes >= self.fetched.cap);
        let (fetched, lost) = (Mutex::new(&mut self.fetched), Mutex::new(None));
        std::thread::scope(|scope| {
            for _ in 0..motte_jj::stores::prefetch_width()
                .min(PREFETCH_WORKERS)
                .min(ids.len())
            {
                scope.spawn(motte_jj::context::bound_with(
                    Some(ctl.context().clone()),
                    || {
                        while !stop.load(Ordering::Relaxed)
                            && let Some(id) = ids.get(next.fetch_add(1, Ordering::Relaxed))
                        {
                            match ctl.get(id) {
                                Ok((_, data)) => {
                                    let mut fetched = fetched.lock().unwrap();
                                    fetched.keep(*id, &data);
                                    if fetched.get(id).is_none() {
                                        stop.store(true, Ordering::Relaxed);
                                    }
                                }
                                Err(e) if e.is(&Code::ClaimLost) => {
                                    *lost.lock().unwrap() = Some(store_fail(e, "fetched"));
                                    stop.store(true, Ordering::Relaxed);
                                }
                                Err(_) => {}
                            }
                        }
                    },
                ));
            }
        });
        lost.into_inner().unwrap().map_or(Ok(()), Err)
    }

    fn read(&mut self, id: &gix::ObjectId) -> Result<Option<(Vec<u8>, bool)>, Fail> {
        if let Some(data) = self.fetched.get(id) {
            return Ok(Some((data.clone(), false)));
        }
        let got = read(self.ctl, Some(self.odb), id)?;
        if let Some((data, false)) = &got {
            self.fetched.keep(*id, data);
        }
        Ok(got)
    }

    fn pass(&mut self, commits: &[gix::ObjectId]) -> Result<(), Fail> {
        let mut trees: HashMap<gix::ObjectId, gix::ObjectId> = HashMap::new();
        for id in commits {
            let (raw, local) = self.read(id)?.expect("the walk read it");
            let (tree, first) = {
                let commit = parse(id, &raw)?;
                (commit.tree(), self.base(id, &commit))
            };
            let old = match first {
                Some(p) => match trees.get(&p) {
                    Some(t) => Some(*t),
                    None => self
                        .read(&p)?
                        .and_then(|(r, _)| parse(&p, &r).ok().map(|c| c.tree())),
                },
                None => None,
            };
            self.tree(tree, old)?;
            if local {
                self.queue(Kind::Commit, raw)?;
            }
            trees.insert(*id, tree);
        }
        Ok(())
    }

    fn queue(&mut self, kind: Kind, data: Vec<u8>) -> Result<(), Fail> {
        if self.planning {
            return Ok(());
        }
        self.queued += data.len();
        self.done.objects += 1;
        self.done.bytes += data.len() as u64;
        self.queue.push((kind, data));
        if self.queue.len() >= BATCH_OBJECTS || self.queued >= BATCH_BYTES {
            self.flush()?;
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<(), Fail> {
        let batch: Vec<(Kind, &[u8])> =
            self.queue.iter().map(|(k, d)| (*k, d.as_slice())).collect();
        self.ctl
            .put_many(&batch)
            .map_err(|e| store_fail(e, "fetched"))?;
        self.queue.clear();
        self.queued = 0;
        Ok(())
    }

    /// Stores a blob over 16 MiB: git writes it to a temporary file, and the daemon takes it in
    /// chunks, so that no step holds it. The daemon names it, and the name must be the one that
    /// origin sent.
    fn large(&mut self, id: gix::ObjectId, size: u64) -> Result<(), Fail> {
        let io = |e: std::io::Error| Fail::new(Outcome::Network, format!("cannot spool {id}: {e}"));
        let mut file = tempfile::tempfile().map_err(io)?;
        self.git.cat_blob(&id, file.try_clone().map_err(io)?)?;
        let stored = self
            .ctl
            .put_blob_file(size, &mut file)
            .map_err(|e| blob_fail(&e, "fetched"))?;
        if stored != id {
            return Err(Fail::new(
                Outcome::Network,
                format!("the daemon named blob {id} {stored}"),
            ));
        }
        self.done.objects += 1;
        self.done.bytes += size;
        Ok(())
    }

    /// An object that the transport repo lacks was left out of the pack because origin assumed
    /// the base had it; the daemon must hold it.
    fn missing(&self, id: &gix::ObjectId) -> Result<(), Fail> {
        if self.proven.contains(id) {
            return Ok(());
        }
        match self.ctl.get(id) {
            Ok(_) => Ok(()),
            Err(e) if e.is(&Code::ObjectTooLarge) => Ok(()),
            Err(StoreError::NotFound(_)) => Err(Fail::new(
                Outcome::Network,
                format!("origin did not send object {id}"),
            )),
            Err(e) => Err(store_fail(e, "fetched")),
        }
    }

    fn tree(&mut self, id: gix::ObjectId, old: Option<gix::ObjectId>) -> Result<(), Fail> {
        if !self.seen.insert(id) {
            return Ok(());
        }
        let Some((raw, local)) = self.read(&id)? else {
            return Err(Fail::new(
                Outcome::Network,
                format!("origin did not send tree {id}"),
            ));
        };
        if !local {
            return Ok(());
        }
        let old_raw = match old {
            Some(o) => self.read(&o)?.map(|(r, _)| r),
            None => None,
        };
        for change in changed(&id, &raw, old_raw.as_deref())? {
            let oid = change.id;
            if change.mode.is_tree() {
                self.tree(oid, change.old_tree)?;
            } else if !change.mode.is_commit() && self.seen.insert(oid) {
                if self.planning {
                    self.blobs.push(oid);
                    continue;
                }
                let header = self
                    .odb
                    .try_header(&oid)
                    .map_err(|e| Fail::new(Outcome::Network, format!("cannot read {oid}: {e}")))?;
                match header {
                    Some(h) if h.size > MAX_OBJECT_BYTES => self.large(oid, h.size)?,
                    Some(_) => {
                        let mut buf = vec![];
                        let found = self.odb.try_find(&oid, &mut buf).map_err(|e| {
                            Fail::new(Outcome::Network, format!("cannot read {oid}: {e}"))
                        })?;
                        if found.is_some() {
                            self.queue(Kind::Blob, buf)?;
                        } else {
                            self.missing(&oid)?;
                        }
                    }
                    None => self.missing(&oid)?,
                }
            }
        }
        self.queue(Kind::Tree, raw)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Without a bound, a fetch that changes many directories keeps every old tree until it ends.
    #[test]
    fn the_kept_reads_of_a_fetch_stay_within_their_bound() {
        let id = |b: u8| gix::ObjectId::from_bytes_or_panic(&[b; 20]);
        let mut f = Fetched::new(10);
        f.keep(id(1), &[0; 6]);
        f.keep(id(2), &[0; 6]);
        f.keep(id(3), &[0; 4]);
        assert_eq!(f.get(&id(1)).map(Vec::len), Some(6));
        assert!(f.get(&id(2)).is_none(), "a read past the bound was kept");
        assert_eq!(f.get(&id(3)).map(Vec::len), Some(4));
        assert_eq!(f.bytes, 10);
    }

    #[test]
    fn an_object_that_the_transport_repo_cannot_read_is_not_absent() {
        let dir = tempfile::tempdir().unwrap();
        let id = gix::ObjectId::from_bytes_or_panic(&[0xab; 20]);
        let odb = gix::odb::at(dir.path().to_owned(), HASH_KIND).unwrap();
        assert!(absent(&odb, &id));
        std::fs::create_dir(dir.path().join("ab")).unwrap();
        std::fs::write(dir.path().join("ab").join("ab".repeat(19)), "damaged").unwrap();
        assert!(!absent(&odb, &id));
    }
}
