use std::cell::RefCell;
use std::collections::{BTreeMap, HashSet};
use std::marker::PhantomData;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64};
use std::sync::{Arc, Condvar, Mutex, OnceLock};

use crate::ctl::{Background, Batch};
use crate::stores::Pending;
use crate::trace::State;

type OpHeads = BTreeMap<PathBuf, (i64, Vec<String>)>;

#[derive(Default)]
pub struct CommandContext {
    pub(crate) deferred: Mutex<BTreeMap<PathBuf, Batch>>,
    pub(crate) flushing: Mutex<()>,
    pub(crate) background: Mutex<Background>,
    pub(crate) background_idle: Condvar,
    pub(crate) last_opheads: Mutex<OpHeads>,
    pub(crate) loaded: Mutex<OpHeads>,
    pub(crate) unswapped: Mutex<Vec<Pending>>,
    pub(crate) flushed: Mutex<Option<(PathBuf, HashSet<String>)>>,
    pub(crate) local_only: AtomicBool,
    pub(crate) warned_local_only: AtomicBool,
    pub(crate) trace: OnceLock<State>,
    pub(crate) sockets: Mutex<BTreeMap<PathBuf, PathBuf>>,
    pub abandoned: AtomicBool,
    pub(crate) ended: AtomicBool,
    pub(crate) closed: AtomicBool,
    pub(crate) retry_stalled_update: AtomicBool,
    pub quiet: AtomicBool,
    pub force_full: AtomicBool,
    pub last_snapshot: [AtomicU64; 2],
}

thread_local! {
    static CURRENT: RefCell<Option<Arc<CommandContext>>> = const { RefCell::new(None) };
}

pub struct Guard {
    installed: Option<Arc<CommandContext>>,
    previous: Option<Arc<CommandContext>>,
    _thread: PhantomData<*const ()>,
}

impl Drop for Guard {
    fn drop(&mut self) {
        CURRENT.with(|c| {
            let mut slot = c.borrow_mut();
            debug_assert!(
                match (&*slot, &self.installed) {
                    (Some(now), Some(mine)) => Arc::ptr_eq(now, mine),
                    (None, None) => true,
                    _ => false,
                },
                "command contexts were ended out of order"
            );
            *slot = self.previous.take();
        });
    }
}

pub fn begin() -> (Arc<CommandContext>, Guard) {
    let fresh = Arc::<CommandContext>::default();
    (fresh.clone(), install(Some(fresh)))
}

fn install(ctx: Option<Arc<CommandContext>>) -> Guard {
    let previous = CURRENT.with(|c| c.replace(ctx.clone()));
    Guard {
        installed: ctx,
        previous,
        _thread: PhantomData,
    }
}

pub fn try_current() -> Option<Arc<CommandContext>> {
    CURRENT.with(|c| c.borrow().clone())
}

#[derive(Debug)]
pub struct NoContext;

impl std::fmt::Display for NoContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("no command context on this thread")
    }
}

impl std::error::Error for NoContext {}

#[track_caller]
pub fn current() -> Arc<CommandContext> {
    try_current().expect(
        "no command context on this thread: begin one, or run the work through context::bound_with",
    )
}

pub fn require() -> Result<Arc<CommandContext>, NoContext> {
    try_current().ok_or(NoContext)
}

pub fn bound_with<R>(
    ctx: Option<Arc<CommandContext>>,
    f: impl FnOnce() -> R,
) -> impl FnOnce() -> R {
    move || {
        let _guard = install(ctx);
        f()
    }
}

impl CommandContext {
    fn seal(&self) {
        let _admission = self.deferred.lock().unwrap_or_else(|e| e.into_inner());
        self.ended.store(true, std::sync::atomic::Ordering::SeqCst);
    }

    fn close(&self) {
        let left = {
            let mut deferred = self.deferred.lock().unwrap_or_else(|e| e.into_inner());
            self.closed.store(true, std::sync::atomic::Ordering::SeqCst);
            std::mem::take(&mut *deferred)
        };
        drop(left);
    }

    pub fn finish(self: &Arc<Self>) -> Result<(), crate::ctl::StoreError> {
        self.seal();
        let stored = crate::ctl::flush_all_deferred(self);
        match &stored {
            Ok(()) => crate::stores::settle_unswapped(self),
            Err(e) => {
                eprintln!("Error: cannot store the objects that this command wrote: {e}");
                crate::stores::discard_unswapped_ops(self);
            }
        }
        self.close();
        crate::trace::shutdown(self);
        stored
    }
}

impl std::fmt::Debug for CommandContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CommandContext")
    }
}
