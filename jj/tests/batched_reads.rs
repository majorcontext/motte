mod common;

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Condvar, Mutex};

use common::{FakeDaemon, Fixture, write_tree};
use futures::future::join_all;
use gix::objs::Kind;
use jj_lib::backend::CommitId;
use jj_lib::object_id::ObjectId as _;
use motte_jj::ctl::{ObjectStore, StoreError, StoreResult, hash_object};
use motte_jj::read_pool::{Answer, ReadPool};
use pollster::block_on;

#[derive(Default)]
struct Calls {
    permits: usize,
    entered: usize,
    singles: usize,
    batches: Vec<Vec<gix::ObjectId>>,
}

/// A store whose reads wait at a gate that lets a set number of calls through, so a test decides which reads are queued when the workers
/// come back for more.
#[derive(Debug, Default)]
struct Gated {
    objects: Mutex<HashMap<gix::ObjectId, (Kind, Vec<u8>)>>,
    calls: Mutex<Calls>,
    changed: Condvar,
}

impl std::fmt::Debug for Calls {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Calls")
    }
}

impl Gated {
    fn add(&self, kind: Kind, body: &str) -> gix::ObjectId {
        let id = hash_object(kind, body.as_bytes());
        self.objects
            .lock()
            .unwrap()
            .insert(id, (kind, body.as_bytes().to_vec()));
        id
    }

    fn enter(&self, batch: Option<&[gix::ObjectId]>) {
        let mut c = self.calls.lock().unwrap();
        c.entered += 1;
        match batch {
            Some(ids) => c.batches.push(ids.to_vec()),
            None => c.singles += 1,
        }
        self.changed.notify_all();
        let mut c = self.changed.wait_while(c, |c| c.permits == 0).unwrap();
        c.permits -= 1;
    }

    fn wait_entered(&self, n: usize) {
        let c = self.calls.lock().unwrap();
        drop(self.changed.wait_while(c, |c| c.entered < n).unwrap());
    }

    fn release(&self, calls: usize) {
        self.calls.lock().unwrap().permits += calls;
        self.changed.notify_all();
    }

    fn open(&self) {
        self.release(usize::MAX / 2);
    }
}

impl ObjectStore for Gated {
    fn get(&self, id: &gix::ObjectId) -> StoreResult<(Kind, Vec<u8>)> {
        self.enter(None);
        let found = self.objects.lock().unwrap().get(id).cloned();
        found.ok_or_else(|| StoreError::NotFound(id.to_string()))
    }

    fn get_many_blobs(&self, ids: &[gix::ObjectId], _: u64) -> StoreResult<Vec<Option<Vec<u8>>>> {
        self.enter(Some(ids));
        let objects = self.objects.lock().unwrap();
        ids.iter()
            .map(|id| match objects.get(id) {
                Some((Kind::Blob, data)) => Ok(Some(data.clone())),
                _ => Err(StoreError::NotFound(id.to_string())),
            })
            .collect()
    }

    fn put(&self, _: Kind, _: &[u8]) -> StoreResult<gix::ObjectId> {
        unreachable!("the pool never writes")
    }
}

/// Parks both workers of a pool inside the store, queues `rest`, opens the gate and returns the
/// answers in order.
fn read_while_parked(store: &Arc<Gated>, rest: &[(gix::ObjectId, Kind)]) -> Vec<Answer> {
    let pool = ReadPool::start(store.clone());
    let park: Vec<_> = (0..2)
        .map(|i| {
            let id = store.add(Kind::Blob, &format!("park {i}"));
            let rx = pool.submit(id, Kind::Blob);
            store.wait_entered(i + 1);
            rx
        })
        .collect();
    let queued: Vec<_> = rest.iter().map(|(id, k)| pool.submit(*id, *k)).collect();
    store.open();
    block_on(join_all(park.into_iter().chain(queued)))
        .into_iter()
        .map(Result::unwrap)
        .skip(2)
        .collect()
}

fn reads(f: &Fixture) -> (usize, usize) {
    let st = f.daemon.state.lock().unwrap();
    let count = |op: &str| st.log.iter().filter(|o| o.as_str() == op).count();
    (count("get"), count("getbatch"))
}

/// Catches a pool that sends the queued blob reads one request for each, or one after another: the
/// reads that wait while both workers are busy must go out in one `getbatch`.
#[test]
fn queued_blob_reads_make_one_batch_request() {
    let store = Arc::new(Gated::default());
    let reads: Vec<_> = (0..38)
        .map(|i| (store.add(Kind::Blob, &format!("body {i}")), Kind::Blob))
        .collect();
    let answers = read_while_parked(&store, &reads);
    for (i, a) in answers.into_iter().enumerate() {
        assert_eq!(a.unwrap(), (Kind::Blob, format!("body {i}").into_bytes()));
    }
    let c = store.calls.lock().unwrap();
    let sizes: Vec<_> = c.batches.iter().map(Vec::len).collect();
    assert_eq!((c.singles, sizes), (2, vec![38]));
}

/// Catches a pool that starts the single reads of a failed batch after its backend dropped: such a
/// read can hang on a daemon that does not answer, and nobody awaits it.
#[test]
fn a_dropped_pool_starts_no_read_of_a_failed_batch() {
    let store = Arc::new(Gated::default());
    let pool = ReadPool::start(store.clone());
    let park: Vec<_> = (0..2)
        .map(|i| {
            let rx = pool.submit(store.add(Kind::Blob, &format!("park {i}")), Kind::Blob);
            store.wait_entered(i + 1);
            rx
        })
        .collect();
    let absent = hash_object(Kind::Blob, b"absent");
    let batch: Vec<_> = [
        absent,
        store.add(Kind::Blob, "a"),
        store.add(Kind::Blob, "b"),
    ]
    .into_iter()
    .map(|id| pool.submit(id, Kind::Blob))
    .collect();
    store.release(1);
    store.wait_entered(3);
    drop(pool);
    store.open();
    let answers = block_on(join_all(batch));
    assert!(answers.iter().all(Result::is_err), "{answers:?}");
    drop(park);
    assert_eq!(store.calls.lock().unwrap().singles, 2);
}

/// Catches a batch that fails every read in it when one object is absent or of another kind, and a
/// pool that hands back a tree or a commit as the content of a blob.
#[test]
fn an_absent_or_wrong_object_fails_only_its_own_read() {
    let store = Arc::new(Gated::default());
    let tree = store.add(Kind::Tree, "");
    let absent = hash_object(Kind::Blob, b"absent");
    let mut reads = vec![(absent, Kind::Blob), (tree, Kind::Blob)];
    for i in 0..6 {
        reads.push((store.add(Kind::Blob, &format!("body {i}")), Kind::Blob));
    }
    let answers = read_while_parked(&store, &reads);
    assert!(
        matches!(answers[0], Err(StoreError::NotFound(_))),
        "{answers:?}"
    );
    assert_eq!(answers[1].as_ref().unwrap().0, Kind::Tree);
    for (i, a) in answers[2..].iter().enumerate() {
        assert_eq!(a.as_ref().unwrap().1, format!("body {i}").into_bytes());
    }
    let c = store.calls.lock().unwrap();
    assert_eq!(c.batches.iter().map(Vec::len).collect::<Vec<_>>(), [8]);
}

/// Starts a workspace on the commit of `files`, and checks out its parent and then the commit again,
/// with the daemon logging only the second checkout.
fn checkout_back(
    f: &Fixture,
    files: &BTreeMap<&str, &str>,
    hold: &[gix::ObjectId],
) -> std::path::PathBuf {
    let small = f.commit(f.tree(&[("a", "1")].into()), 1);
    let tree = f.tree(files);
    let big = f.commit_on(&[CommitId::try_from_hex(&small).unwrap()], tree.clone(), 2);
    f.daemon.state.lock().unwrap().base_tree = tree.hex();
    let (mount, root) = (f.dir.path().join("mount"), f.dir.path().join("jjroot"));
    std::fs::create_dir(&mount).unwrap();
    write_tree(&mount, files);
    let sock = f.daemon.path().to_str().unwrap();
    let init = ["motte", "init", "--sock", sock, "--commit", &big];
    f.jj(
        &mount,
        &[&init[..], &["--jj-root", root.to_str().unwrap()]].concat(),
    );
    f.jj(&mount, &["new", &small]);
    {
        let mut st = f.daemon.state.lock().unwrap();
        st.log.clear();
        st.reads_peak.clear();
        st.delay_only = hold.iter().map(ToString::to_string).collect();
        st.hold_gets = if hold.is_empty() { 0 } else { 4 };
    }
    f.jj(&mount, &["new", &big]);
    mount
}

/// Catches a checkout that reads the blobs of a window with one request for each blob.
#[test]
fn a_checkout_reads_the_blobs_of_a_window_in_batches() {
    common::ensure_context();
    let f = Fixture::with(FakeDaemon::full());
    let names: Vec<String> = (0..600).map(|i| format!("f{i:04}")).collect();
    let bodies: Vec<String> = (0..600).map(|i| format!("body {i}")).collect();
    let many: BTreeMap<&str, &str> = names
        .iter()
        .map(String::as_str)
        .zip(bodies.iter().map(String::as_str))
        .collect();
    let mount = checkout_back(&f, &many, &[]);
    let (gets, batches) = reads(&f);
    assert!(
        gets + batches <= 24 && batches >= 2,
        "{gets} get and {batches} getbatch requests for 600 blobs"
    );
    assert_eq!(
        std::fs::read_to_string(mount.join("f0599")).unwrap(),
        "body 599"
    );
}

/// Catches a checkout that reads the blobs that a batch leaves out, for their size, one after
/// another: each costs a round trip, and a tree of source files has many. The daemon holds each of
/// these reads until four are in flight, and gives up after ten seconds.
#[test]
fn a_checkout_reads_the_blobs_over_the_batch_limit_in_parallel() {
    common::ensure_context();
    let f = Fixture::with(FakeDaemon::full());
    let names: Vec<String> = (0..8).map(|i| format!("f{i}")).collect();
    let bodies: Vec<String> = (0..8)
        .map(|i| format!("{i}{}", "x".repeat(300 << 10)))
        .collect();
    let many: BTreeMap<&str, &str> = names
        .iter()
        .map(String::as_str)
        .zip(bodies.iter().map(String::as_str))
        .collect();
    let held: Vec<_> = bodies
        .iter()
        .map(|b| hash_object(Kind::Blob, b.as_bytes()))
        .collect();
    checkout_back(&f, &many, &held);
    let peak = f.daemon.state.lock().unwrap().reads_peak.clone();
    assert!(
        peak.get("get").copied().unwrap_or(0) >= 4,
        "reads of one at a time: {peak:?}"
    );
}
