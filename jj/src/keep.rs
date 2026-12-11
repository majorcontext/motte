use std::collections::{BTreeMap, HashMap};
use std::os::unix::fs::MetadataExt as _;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use gix::objs::Kind;

pub const OBJECT_BYTES_CAP: usize = 8 << 20;
pub const OBJECT_BYTES_EACH: usize = 256 << 10;
pub const ENTRY_OVERHEAD: usize = 128;
pub const ENTRY_CAP: usize = 8192;

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct SockId {
    path: PathBuf,
    dev: u64,
    ino: u64,
    ctime: (i64, i64),
    mtime: (i64, i64),
}

impl SockId {
    pub fn of(path: &Path) -> Option<Self> {
        if !enabled() {
            return None;
        }
        let m = std::fs::metadata(path).ok()?;
        Some(Self {
            path: path.to_owned(),
            dev: m.dev(),
            ino: m.ino(),
            ctime: (m.ctime(), m.ctime_nsec()),
            mtime: (m.mtime(), m.mtime_nsec()),
        })
    }
}

#[derive(Default, Debug, Clone, Copy, PartialEq, Eq)]
pub struct Counts {
    pub hits: u64,
    pub misses: u64,
    pub inserts: u64,
    pub evictions: u64,
    pub entries: usize,
    pub bytes: usize,
}

#[derive(Default)]
struct State {
    who: HashMap<SockId, Option<String>>,
    generation: HashMap<SockId, u64>,
    era: u64,
    next: u64,
    objects: HashMap<(SockId, gix::ObjectId), (u64, Kind, Vec<u8>)>,
    order: BTreeMap<u64, (SockId, gix::ObjectId)>,
    tick: u64,
    counts: Counts,
}

static STATE: Mutex<Option<State>> = Mutex::new(None);
static BROKEN: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
const RETIRED_LIMIT: usize = 1024;

pub type Token = (u64, u64);

fn with<T: Default>(f: impl FnOnce(&mut State) -> T) -> T {
    let Ok(mut g) = STATE.lock() else {
        BROKEN.store(true, std::sync::atomic::Ordering::SeqCst);
        return T::default();
    };
    f(g.get_or_insert_with(State::default))
}

static FORCED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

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

fn token(s: &State, id: &SockId) -> Token {
    (s.era, s.generation.get(id).copied().unwrap_or(0))
}

pub fn generation(id: &SockId) -> Token {
    with(|s| token(s, id))
}

fn forget(s: &mut State, gone: impl Fn(&SockId) -> bool) {
    let ids: Vec<SockId> = s
        .who
        .keys()
        .chain(s.objects.keys().map(|(k, _)| k))
        .filter(|k| gone(k))
        .cloned()
        .collect();
    for id in ids {
        s.next += 1;
        let next = s.next;
        s.generation.insert(id.clone(), next);
        s.who.remove(&id);
    }
    let keys: Vec<_> = s.objects.keys().filter(|(k, _)| gone(k)).cloned().collect();
    for key in keys {
        if let Some((tick, _, d)) = s.objects.remove(&key) {
            s.order.remove(&tick);
            s.counts.bytes -= d.len() + ENTRY_OVERHEAD;
        }
    }
    if s.generation.len() > RETIRED_LIMIT {
        s.era += 1;
        s.generation.clear();
    }
}

pub fn drop_sock(id: &SockId) {
    with(|s| {
        forget(s, |k| k == id);
        s.next += 1;
        let next = s.next;
        s.generation.insert(id.clone(), next);
    });
}

fn retire_replaced(s: &mut State, id: &SockId) {
    forget(s, |k| k.path == id.path && k != id);
}

pub fn who(id: &SockId) -> Option<Option<String>> {
    with(|s| s.who.get(id).cloned())
}

pub fn keep_who(id: SockId, generation_seen: Token, who: Option<String>) {
    with(|s| {
        if token(s, &id) == generation_seen {
            retire_replaced(s, &id);
            s.who.insert(id, who);
        }
    });
}

pub fn object(id: &SockId, oid: &gix::ObjectId) -> Option<(Kind, Vec<u8>)> {
    with(|s| {
        let key = (id.clone(), *oid);
        let Some(entry) = s.objects.get_mut(&key) else {
            s.counts.misses += 1;
            return None;
        };
        s.tick += 1;
        let old = std::mem::replace(&mut entry.0, s.tick);
        let found = (entry.1, entry.2.clone());
        let moved = s.order.remove(&old);
        if let Some(k) = moved {
            s.order.insert(s.tick, k);
        }
        s.counts.hits += 1;
        Some(found)
    })
}

pub fn keep_object(
    id: SockId,
    generation_seen: Token,
    oid: gix::ObjectId,
    kind: Kind,
    data: &[u8],
) {
    if data.len() > OBJECT_BYTES_EACH {
        return;
    }
    with(|s| {
        if token(s, &id) != generation_seen {
            return;
        }
        retire_replaced(s, &id);
        let key = (id, oid);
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
