use std::collections::{HashMap, HashSet};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use gix::ObjectId;
use gix::objs::Kind;
use jj_lib::repo::Repo as _;
use motte_jj::ctl::{Code, CtlClient, HAS_BATCH, ObjectStore as _, StoreError};
use motte_jj::trace;

use crate::fetch::{self, Tip};
use crate::fetch_objects::{self, Change, Rule, SLOW, TOO_MANY, Walk};
use crate::push::{self, Fail, Outcome, store_fail};

/// Longest time of a proof, after which the fetch asks git.
const PROOF_SECONDS: u64 = 10;
const WORKERS: usize = 32;
const MAX_TREES: usize = 16384;
const MAX_BYTES: usize = 64 << 20;

/// New commits that the store holds whole, so that a fetch needs no git to record them.
pub(crate) struct Held {
    pub commits: Vec<ObjectId>,
    pub raw: HashMap<ObjectId, Vec<u8>>,
    pub trees: usize,
}

pub(crate) const MISSING: &str = "missing";

pub(crate) enum Miss {
    /// Why the store does not prove that it holds the commits. The fetch asks git instead, and
    /// after `MISSING` it asks for every new commit, because the store lacks an object of one.
    Doubt(&'static str),
    Lost(Fail),
}

impl Miss {
    /// What two reads that failed at the same time say together. A busy answer beside a missing
    /// object must not hide that the store lacks it.
    fn or(self, other: Self) -> Self {
        let rank = |m: &Self| match m {
            Self::Lost(_) => 2,
            Self::Doubt(why) => i32::from(*why == MISSING),
        };
        if rank(&other) > rank(&self) {
            other
        } else {
            self
        }
    }
}

impl From<StoreError> for Miss {
    fn from(e: StoreError) -> Self {
        match e {
            e if e.is(&Code::ClaimLost) => Self::Lost(store_fail(e, "fetched")),
            StoreError::NotFound(_) => Self::Doubt(MISSING),
            e if e.is(&Code::UnknownOp) => Self::Doubt("old_daemon"),
            _ => Self::Doubt("daemon"),
        }
    }
}

impl From<Fail> for Miss {
    fn from(f: Fail) -> Self {
        match f.outcome {
            Outcome::ClaimLost => Self::Lost(f),
            Outcome::Network => Self::Doubt("daemon"),
            _ => Self::Doubt("refused"),
        }
    }
}

/// When a proof that starts now ends.
pub(crate) fn proof_end() -> Instant {
    let set = std::env::var("MOTTE_FETCH_PROOF_SECONDS").ok();
    let set = set.and_then(|v| v.parse().ok()).unwrap_or(PROOF_SECONDS);
    Instant::now() + Duration::from_secs(set.min(3600))
}

fn in_time(until: Instant) -> Result<(), Miss> {
    if Instant::now() < until {
        Ok(())
    } else {
        Err(Miss::Doubt(SLOW))
    }
}

/// The new commits of `tip`, which origin named, when the store holds every object of them. That
/// it holds the commit proves nothing about its trees: any workspace can have stored it.
pub(crate) async fn take(
    ctl: &CtlClient,
    repo: &jj_lib::repo::ReadonlyRepo,
    tip: &Tip,
) -> Result<Held, Miss> {
    let until = proof_end();
    in_time(until)?;
    let id = push::to_oid(&tip.id);
    ctl.get(&id).map_err(|e| match e {
        StoreError::NotFound(_) => Miss::Doubt("not_held"),
        e => e.into(),
    })?;
    let known = fetch::known_roots(repo)?;
    let walk_span = trace::span("jj.fetch.walk");
    let walked = fetch_objects::walk(
        ctl,
        None,
        repo.index(),
        &known,
        &[id],
        Rule::Proof { until },
    )
    .await?;
    drop(walk_span);
    let (commits, shallow, raw) = match walked {
        Walk::Done {
            commits,
            shallow,
            raw,
        } => (commits, shallow, raw),
        Walk::Deeper => return Err(Miss::Doubt(MISSING)),
        Walk::Stopped(why) => return Err(Miss::Doubt(why)),
    };
    if !shallow.is_empty() {
        return Err(Miss::Doubt("shallow"));
    }
    let trees = prove(ctl, &commits, &raw, until)?;
    Ok(Held {
        commits,
        raw,
        trees,
    })
}

/// Proves that the store holds each tree and blob of `commits`, and returns how many trees it
/// read. The commits come parents first, and the first parent of each is one of them or is in the
/// jj index. The proof trusts the tree of an indexed parent, as every fetch does, and covers what
/// differs from it. A merge is no exception, because its second parent is a commit of the list or
/// of the index too.
pub(crate) fn prove(
    ctl: &CtlClient,
    commits: &[ObjectId],
    raw: &HashMap<ObjectId, Vec<u8>>,
    until: Instant,
) -> Result<usize, Miss> {
    let _span = trace::span("jj.fetch.prove");
    let mut heads = vec![];
    for id in commits {
        let raw = raw.get(id).ok_or(Miss::Doubt(TOO_MANY))?;
        let commit = fetch_objects::parse(id, raw)?;
        heads.push((commit.tree(), commit.parents().next()));
    }
    let mut old = Reads::new(ctl, Kind::Commit, until);
    old.take(
        heads
            .iter()
            .filter_map(|(_, p)| *p)
            .filter(|p| !raw.contains_key(p))
            .collect(),
    )?;
    let mut trees = Reads::new(ctl, Kind::Tree, until);
    // A pair and not the new tree alone: two trees that each replace the other in turn would
    // otherwise each count as proven by the other.
    let (mut seen, mut level) = (HashSet::new(), vec![]);
    for (tree, parent) in heads {
        let before = match parent {
            Some(p) => {
                let raw = raw.get(&p).or_else(|| old.held.get(&p));
                let raw = raw.ok_or(Miss::Doubt(MISSING))?;
                Some(fetch_objects::parse(&p, raw)?.tree())
            }
            None => None,
        };
        if before != Some(tree) && seen.insert((tree, before)) {
            level.push((tree, before));
        }
    }
    // The daemon can answer a read of a tree from the cache of its node, which proves nothing about
    // the store. `has` asks the store, so it gets the trees and commits too.
    let mut new: HashSet<ObjectId> = commits.iter().copied().collect();
    while !level.is_empty() {
        if seen.len() > MAX_TREES {
            return Err(Miss::Doubt(TOO_MANY));
        }
        let ids = level.iter().flat_map(|(tree, old)| [Some(*tree), *old]);
        trees.take(ids.flatten().collect())?;
        let mut next = vec![];
        for (tree, old) in level {
            new.insert(tree);
            let old = old.map(|o| trees.held[&o].as_slice());
            for Change { mode, id, old_tree } in
                fetch_objects::changed(&tree, &trees.held[&tree], old)?
            {
                if mode.is_tree() {
                    if seen.insert((id, old_tree)) {
                        next.push((id, old_tree));
                    }
                } else if !mode.is_commit() {
                    new.insert(id);
                }
            }
        }
        level = next;
    }
    let new: Vec<ObjectId> = new.into_iter().collect();
    for some in new.chunks(HAS_BATCH) {
        in_time(until)?;
        if ctl.has(some)?.contains(&false) {
            return Err(Miss::Doubt(MISSING));
        }
    }
    Ok(trees.held.len())
}

struct Reads<'a> {
    ctl: &'a CtlClient,
    kind: Kind,
    until: Instant,
    held: HashMap<ObjectId, Vec<u8>>,
    bytes: usize,
}

impl<'a> Reads<'a> {
    fn new(ctl: &'a CtlClient, kind: Kind, until: Instant) -> Self {
        Self {
            ctl,
            kind,
            until,
            held: HashMap::new(),
            bytes: 0,
        }
    }

    /// Reads the objects of `ids` that it does not hold, each once and several at a time.
    fn take(&mut self, mut ids: Vec<ObjectId>) -> Result<(), Miss> {
        let mut seen = HashSet::new();
        ids.retain(|id| !self.held.contains_key(id) && seen.insert(*id));
        let (ctl, kind, until) = (self.ctl, self.kind, self.until);
        let (next, stop) = (AtomicUsize::new(0), AtomicBool::new(false));
        let bytes = AtomicUsize::new(self.bytes);
        let (got, miss) = (Mutex::new(&mut self.held), Mutex::new(None::<Miss>));
        let one = |id: &ObjectId| -> Result<(), Miss> {
            in_time(until)?;
            let (found, data) = ctl.get(id)?;
            if found != kind {
                return Err(Miss::Doubt("refused"));
            }
            if bytes.fetch_add(data.len(), Ordering::Relaxed) + data.len() > MAX_BYTES {
                return Err(Miss::Doubt(TOO_MANY));
            }
            got.lock().unwrap().insert(*id, data);
            Ok(())
        };
        std::thread::scope(|scope| {
            for _ in 0..motte_jj::stores::prefetch_width()
                .min(WORKERS)
                .min(ids.len())
            {
                scope.spawn(motte_jj::context::bound_with(
                    Some(ctl.context().clone()),
                    || {
                        while !stop.load(Ordering::Relaxed)
                            && let Some(id) = ids.get(next.fetch_add(1, Ordering::Relaxed))
                        {
                            if let Err(e) = one(id) {
                                stop.store(true, Ordering::Relaxed);
                                let mut miss = miss.lock().unwrap();
                                *miss = Some(match miss.take() {
                                    Some(first) => first.or(e),
                                    None => e,
                                });
                            }
                        }
                    },
                ));
            }
        });
        self.bytes = bytes.into_inner();
        miss.into_inner().unwrap().map_or(Ok(()), Err)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_missing_object_outranks_another_doubt_and_a_lost_claim_outranks_both_in_any_order() {
        let lost = || Miss::Lost(Fail::new(Outcome::ClaimLost, "lost"));
        let (busy, missing) = (|| Miss::Doubt("daemon"), || Miss::Doubt(MISSING));
        for both in [busy().or(missing()), missing().or(busy())] {
            assert!(matches!(both, Miss::Doubt(MISSING)));
        }
        for all in [
            lost().or(missing()),
            missing().or(lost()),
            busy().or(lost()),
        ] {
            assert!(matches!(all, Miss::Lost(_)));
        }
    }
}
