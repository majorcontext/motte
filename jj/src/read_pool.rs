//! The backend suspends on these reads, so that the reads of jj-lib are in flight together and the
//! blobs among them share one `getbatch` request.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};

use futures::channel::oneshot;
use gix::objs::Kind;

use crate::ctl::{ObjectStore, READ_BATCH_BLOB, StoreResult};

const WORKERS: usize = 2;
const BATCH: usize = 256;
const SINGLE_FANOUT: usize = 8;

pub type Answer = StoreResult<(Kind, Vec<u8>)>;

struct Job {
    id: gix::ObjectId,
    kind: Kind,
    tx: oneshot::Sender<Answer>,
    local: Arc<AtomicBool>,
}

#[derive(Default)]
struct Queue {
    jobs: Vec<Job>,
    closed: bool,
}

struct Shared {
    queue: Mutex<Queue>,
    wake: Condvar,
    stopped: AtomicBool,
}

impl Shared {
    fn stopped(&self) -> bool {
        self.stopped.load(Ordering::Acquire)
    }
}

pub struct ReadPool {
    shared: Arc<Shared>,
}

impl ReadPool {
    pub fn start(store: Arc<dyn ObjectStore>) -> Self {
        let shared = Arc::new(Shared {
            queue: Mutex::new(Queue::default()),
            wake: Condvar::new(),
            stopped: AtomicBool::new(false),
        });
        for _ in 0..WORKERS {
            let (shared, store) = (shared.clone(), store.clone());
            let ctx = store.command_context();
            std::thread::spawn(crate::context::bound_with(ctx, move || {
                work(&shared, store.as_ref())
            }));
        }
        Self { shared }
    }

    pub fn submit(&self, id: gix::ObjectId, kind: Kind) -> oneshot::Receiver<Answer> {
        self.submit_sourced(id, kind).0
    }

    pub fn submit_sourced(
        &self,
        id: gix::ObjectId,
        kind: Kind,
    ) -> (oneshot::Receiver<Answer>, Arc<AtomicBool>) {
        let (tx, rx) = oneshot::channel();
        let local = Arc::new(AtomicBool::new(false));
        self.shared.queue.lock().unwrap().jobs.push(Job {
            id,
            kind,
            tx,
            local: local.clone(),
        });
        self.shared.wake.notify_one();
        (rx, local)
    }
}

/// A worker ends after the request that it is in, so a daemon that never answers holds its thread
/// until the command ends. The reads that nobody awaits any more are not sent.
impl Drop for ReadPool {
    fn drop(&mut self) {
        self.shared.stopped.store(true, Ordering::Release);
        let mut q = self.shared.queue.lock().unwrap();
        q.closed = true;
        q.jobs.clear();
        drop(q);
        self.shared.wake.notify_all();
    }
}

fn work(shared: &Shared, store: &dyn ObjectStore) {
    loop {
        let jobs: Vec<Job> = {
            let mut q = shared.queue.lock().unwrap();
            while q.jobs.is_empty() && !q.closed {
                q = shared.wake.wait(q).unwrap();
            }
            if q.jobs.is_empty() {
                return;
            }
            let n = q.jobs.len().min(BATCH);
            q.jobs.drain(..n).collect()
        };
        if shared.stopped() {
            return;
        }
        let (blobs, rest): (Vec<Job>, Vec<Job>) =
            jobs.into_iter().partition(|j| j.kind == Kind::Blob);
        if blobs.len() > 1 {
            read_blobs(shared, store, blobs);
        } else {
            read_each(shared, store, blobs);
        }
        read_each(shared, store, rest);
    }
}

fn read_blobs(shared: &Shared, store: &dyn ObjectStore, jobs: Vec<Job>) {
    let ids: Vec<gix::ObjectId> = jobs.iter().map(|j| j.id).collect();
    let Ok(datas) = store.get_many_blobs(&ids, READ_BATCH_BLOB) else {
        return read_each(shared, store, jobs);
    };
    let (mut single, mut done) = (vec![], vec![]);
    for (job, data) in jobs.into_iter().zip(datas) {
        match data {
            Some(d) => done.push((job.tx, d)),
            None => single.push(job),
        }
    }
    for (tx, d) in done {
        let _ = tx.send(Ok((Kind::Blob, d)));
    }
    read_each(shared, store, single);
}

/// Reads one object for each job, a few at a time. A failed batch lands here too, so that an absent
/// object fails its own read and no other.
fn read_each(shared: &Shared, store: &dyn ObjectStore, jobs: Vec<Job>) {
    if jobs.len() <= 1 {
        for job in jobs.into_iter().filter(|_| !shared.stopped()) {
            answer(job, store);
        }
        return;
    }
    let lanes = jobs.len().min(SINGLE_FANOUT);
    let mut groups: Vec<Vec<Job>> = (0..lanes).map(|_| Vec::new()).collect();
    for (i, job) in jobs.into_iter().enumerate() {
        groups[i % lanes].push(job);
    }
    std::thread::scope(|s| {
        for group in groups {
            s.spawn(crate::context::bound_with(
                crate::context::try_current(),
                move || {
                    for job in group {
                        if shared.stopped() {
                            return;
                        }
                        answer(job, store);
                    }
                },
            ));
        }
    });
}

fn answer(job: Job, store: &dyn ObjectStore) {
    let got = store.get(&job.id);
    job.local
        .store(crate::ctl::take_local_read(), Ordering::Release);
    let _ = job.tx.send(got);
}
