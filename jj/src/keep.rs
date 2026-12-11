use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};

use gix::objs::Kind;

pub const OBJECT_BYTES_CAP: usize = 8 << 20;
pub const OBJECT_BYTES_EACH: usize = 256 << 10;
pub const ENTRY_OVERHEAD: usize = 128;
pub const ENTRY_CAP: usize = 8192;
pub const INSTANCE_CAP: usize = 64;

pub type Instance = Arc<str>;
pub type Token = (u64, u64);

#[derive(Default, Debug, Clone, Copy, PartialEq, Eq)]
pub struct Counts {
    pub hits: u64,
    pub misses: u64,
    pub inserts: u64,
    pub evictions: u64,
    pub entries: usize,
    pub bytes: usize,
}

struct Known {
    epoch: u64,
    generation: u64,
}

#[derive(Default)]
struct State {
    instances: HashMap<Instance, Known>,
    objects: HashMap<(Instance, gix::ObjectId), (u64, Kind, Vec<u8>)>,
    order: BTreeMap<u64, (Instance, gix::ObjectId)>,
    tick: u64,
    next: u64,
    era: u64,
    counts: Counts,
}

static STATE: Mutex<Option<State>> = Mutex::new(None);
static BROKEN: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
static FORCED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

fn with<T: Default>(f: impl FnOnce(&mut State) -> T) -> T {
    let Ok(mut g) = STATE.lock() else {
        BROKEN.store(true, std::sync::atomic::Ordering::SeqCst);
        return T::default();
    };
    f(g.get_or_insert_with(State::default))
}

pub fn enable() {
    FORCED.store(true, std::sync::atomic::Ordering::SeqCst);
}

pub fn enabled() -> bool {
    use std::sync::atomic::Ordering;
    static ENV: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    if BROKEN.load(Ordering::SeqCst) {
        return false;
    }
    FORCED.load(Ordering::SeqCst)
        || *ENV.get_or_init(|| {
            std::env::var("MOTTE_JJ_KEEP").is_ok_and(|v| v.eq_ignore_ascii_case("on"))
        })
}

fn token(s: &State, instance: &Instance) -> Token {
    (s.era, s.instances.get(instance).map_or(0, |k| k.generation))
}

fn forget(s: &mut State, instance: &Instance) {
    let keys: Vec<_> = s
        .objects
        .keys()
        .filter(|(i, _)| i == instance)
        .cloned()
        .collect();
    for key in keys {
        if let Some((tick, _, d)) = s.objects.remove(&key) {
            s.order.remove(&tick);
            s.counts.bytes -= d.len() + ENTRY_OVERHEAD;
        }
    }
}

fn bump(s: &mut State, instance: &Instance, epoch: Option<u64>) {
    s.next += 1;
    let generation = s.next;
    let known = s.instances.entry(instance.clone()).or_insert(Known {
        epoch: epoch.unwrap_or(0),
        generation,
    });
    known.generation = generation;
    if let Some(e) = epoch {
        known.epoch = e;
    }
    forget(s, instance);
}

fn limit_instances(s: &mut State) {
    if s.instances.len() > INSTANCE_CAP {
        s.era += 1;
        s.instances.clear();
        s.objects.clear();
        s.order.clear();
        s.counts.bytes = 0;
    }
}

/// A lower epoch is an older observation that raced a newer one, so it must not undo it.
pub fn observe(instance: &Instance, epoch: u64) -> Token {
    with(|s| {
        if s.instances.get(instance).is_none_or(|k| epoch > k.epoch) {
            bump(s, instance, Some(epoch));
        }
        limit_instances(s);
        token(s, instance)
    })
}

pub fn drop_instance(instance: &Instance) {
    with(|s| {
        bump(s, instance, None);
        limit_instances(s);
    });
}

pub fn token_of(instance: &Instance) -> Token {
    with(|s| token(s, instance))
}

pub fn object(instance: &Instance, oid: &gix::ObjectId) -> Option<(Kind, Vec<u8>)> {
    with(|s| {
        let key = (instance.clone(), *oid);
        let Some(entry) = s.objects.get_mut(&key) else {
            s.counts.misses += 1;
            return None;
        };
        s.tick += 1;
        let old = std::mem::replace(&mut entry.0, s.tick);
        let found = (entry.1, entry.2.clone());
        if let Some(k) = s.order.remove(&old) {
            s.order.insert(s.tick, k);
        }
        s.counts.hits += 1;
        Some(found)
    })
}

pub fn keep_object(instance: &Instance, seen: Token, oid: gix::ObjectId, kind: Kind, data: &[u8]) {
    if data.len() > OBJECT_BYTES_EACH {
        return;
    }
    with(|s| {
        if token(s, instance) != seen {
            return;
        }
        let key = (instance.clone(), oid);
        if s.objects.contains_key(&key) {
            return;
        }
        let cost = data.len() + ENTRY_OVERHEAD;
        while s.counts.bytes + cost > OBJECT_BYTES_CAP || s.objects.len() >= ENTRY_CAP {
            let Some((_, oldest)) = s.order.pop_first() else {
                return;
            };
            if let Some((_, _, d)) = s.objects.remove(&oldest) {
                s.counts.bytes -= d.len() + ENTRY_OVERHEAD;
                s.counts.evictions += 1;
            }
        }
        s.tick += 1;
        s.order.insert(s.tick, key.clone());
        s.counts.bytes += cost;
        s.objects.insert(key, (s.tick, kind, data.to_vec()));
        s.counts.inserts += 1;
    });
}

pub fn counts() -> Counts {
    with(|s| {
        let mut c = s.counts;
        c.entries = s.objects.len();
        c
    })
}

#[doc(hidden)]
pub fn reset() {
    with(|s| {
        let era = s.era + 1;
        *s = State::default();
        s.era = era;
    });
}
