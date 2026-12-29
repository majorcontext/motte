//! The uploads of the objects that do not fit the batch that a command defers.
//!
//! They go up while the command goes on, a few at a time and within a bound of memory. The command
//! waits for all of them before it writes an operation, so no operation names an object that the
//! daemon lacks. That wait has no time limit, as the upload of one object by the command itself has
//! none. The end of a command waits for a limited time only: what still goes up then belongs to no
//! operation.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use gix::ObjectId;

use crate::context::CommandContext;
use crate::ctl::{Held, StoreError, StoreResult};

const MAX_UPLOADS: usize = 4;
const MAX_BYTES: usize = 32 << 20;

#[derive(Default)]
pub(crate) struct Uploads {
    state: Mutex<State>,
    ended: Condvar,
}

#[derive(Default)]
struct State {
    running: Vec<(PathBuf, Arc<Held>)>,
    failed: Option<StoreError>,
    /// An upload failed, so an object that the command may name is stored nowhere.
    lost: bool,
}

fn size(group: &Held) -> usize {
    group.iter().map(|(_, _, d)| d.len()).sum()
}

impl Uploads {
    /// Makes the objects readable as an upload that runs. The caller must then call `run`.
    pub(crate) fn add(&self, path: &Path, group: Held) -> Upload {
        let group = Arc::new(group);
        let mut state = self.state.lock().unwrap();
        let bytes: usize = state.running.iter().map(|(_, g)| size(g)).sum();
        let room = state.running.len() < MAX_UPLOADS && bytes + size(&group) <= MAX_BYTES;
        state.running.push((path.to_owned(), group.clone()));
        Upload { group, room }
    }

    fn end(&self, group: &Arc<Held>, sent: StoreResult<()>) {
        let mut state = self.state.lock().unwrap();
        state.running.retain(|(_, g)| !Arc::ptr_eq(g, group));
        if let Err(e) = sent {
            state.lost = true;
            state.failed.get_or_insert(e);
        }
        self.ended.notify_all();
    }

    pub(crate) fn get(&self, path: &Path, id: &ObjectId) -> Option<(gix::objs::Kind, Vec<u8>)> {
        let state = self.state.lock().unwrap();
        let mut groups = state.running.iter().filter(|(p, _)| p == path);
        groups.find_map(|(_, g)| {
            let (_, kind, data) = g.iter().find(|(i, _, _)| i == id)?;
            Some((*kind, data.clone()))
        })
    }

    /// Waits while one of the objects goes up, for a read that only the daemon answers.
    pub(crate) fn wait_for(&self, path: &Path, ids: &[ObjectId]) {
        let state = self.state.lock().unwrap();
        let _ended = self.ended.wait_while(state, |s| {
            let mut groups = s.running.iter().filter(|(p, _)| p == path);
            groups.any(|(_, g)| g.iter().any(|(i, _, _)| ids.contains(i)))
        });
    }

    /// Waits until no upload runs. It returns the first failure once, and then another error for as
    /// long as the command lives.
    pub(crate) fn settle(&self) -> StoreResult<()> {
        let state = self.state.lock().unwrap();
        let mut state = self
            .ended
            .wait_while(state, |s| !s.running.is_empty())
            .unwrap();
        match state.failed.take() {
            Some(e) => Err(e),
            None if state.lost => Err(StoreError::Local(
                "an object of this command was not stored".into(),
            )),
            None => Ok(()),
        }
    }

    /// Waits at most `timeout` until no upload runs. It returns whether none runs, and the first
    /// failure that nobody has seen, also when another upload still runs.
    pub(crate) fn drain(&self, timeout: Duration) -> (bool, StoreResult<()>) {
        let state = self.state.lock().unwrap();
        let (mut state, _) = self
            .ended
            .wait_timeout_while(state, timeout, |s| !s.running.is_empty())
            .unwrap();
        let idle = state.running.is_empty();
        (idle, state.failed.take().map_or(Ok(()), Err))
    }
}

pub(crate) struct Upload {
    group: Arc<Held>,
    room: bool,
}

impl Upload {
    /// Sends the objects on a thread of their own, or on this one when enough uploads run.
    pub(crate) fn run(
        self,
        ctx: &Arc<CommandContext>,
        send: impl FnOnce(&Held) -> StoreResult<()> + Send + 'static,
    ) {
        let Self { group, room } = self;
        let owner = ctx.clone();
        let job = crate::context::bound_with(Some(ctx.clone()), move || {
            let sent = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| send(&group)))
                .unwrap_or_else(|_| Err(StoreError::Local("an object upload panicked".into())));
            owner.uploads.end(&group, sent);
        });
        if room {
            std::thread::spawn(job);
        } else {
            job();
        }
    }
}
