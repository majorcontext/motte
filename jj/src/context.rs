use std::cell::RefCell;
use std::collections::{BTreeMap, HashSet};
use std::marker::PhantomData;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64};
use std::sync::{Arc, Condvar, Mutex, OnceLock};

use crate::ctl::{Background, Batch};
use crate::stores::Pending;
use crate::trace::State;

/// The sizes of the stores that the command read, for its span: the side table of the commits
/// (entries and bytes) and the first view that it read (local bookmarks and remote bookmarks).
#[derive(Default)]
struct Counts {
    extras: OnceLock<(u64, u64)>,
    view: OnceLock<(u64, u64)>,
    flushed: OnceLock<u64>,
}

/// The wait of a blocking step that the command records on its span.
const BLOCKED_AFTER: std::time::Duration = std::time::Duration::from_secs(1);

type Open = (u64, &'static str, String, std::time::Instant);

/// The blocking steps that a command has open, the longest wait that it saw, and the channel
/// that ends the stall report when the command ends.
#[derive(Default)]
pub(crate) struct Stall {
    open: Mutex<Vec<Open>>,
    next: AtomicU64,
    blocked: Mutex<Option<(String, u64)>>,
    stop: Mutex<Option<std::sync::mpsc::Sender<()>>>,
    startup: Mutex<Option<Step>>,
    finished: Mutex<bool>,
}

/// A blocking step of a command: a lock wait, the load of the workspace or a daemon call. It
/// ends when the guard drops, and a step that took a second or more is kept for the span of the
/// command.
pub struct Step(Option<(Arc<CommandContext>, u64)>);

impl Drop for Step {
    fn drop(&mut self) {
        let Some((ctx, id)) = self.0.take() else {
            return;
        };
        let mut open = ctx.stall.open.lock().unwrap_or_else(|e| e.into_inner());
        let Some(at) = open.iter().rposition(|o| o.0 == id) else {
            return;
        };
        let (_, label, detail, since) = open.remove(at);
        drop(open);
        let spent = since.elapsed();
        if spent >= BLOCKED_AFTER {
            let ms = spent.as_millis() as u64;
            let mut blocked = ctx.stall.blocked.lock().unwrap_or_else(|e| e.into_inner());
            if blocked.as_ref().is_none_or(|(_, longest)| ms > *longest) {
                let named = if label == "daemon" {
                    format!("{label} {detail}")
                } else {
                    label.to_owned()
                };
                *blocked = Some((named, ms));
            }
        }
    }
}

pub type Pair = (u64, u64);

impl CommandContext {
    pub fn step(self: &Arc<Self>, label: &'static str, detail: impl Into<String>) -> Step {
        self.step_since(label, detail, std::time::Instant::now())
    }

    fn step_since(
        self: &Arc<Self>,
        label: &'static str,
        detail: impl Into<String>,
        since: std::time::Instant,
    ) -> Step {
        let id = self
            .stall
            .next
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.stall
            .open
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push((id, label, detail.into(), since));
        Step(Some((self.clone(), id)))
    }

    pub fn note_extras(&self, entries: u64, bytes: u64) {
        let _ = self.counts.extras.set((entries, bytes));
    }

    pub fn note_view(&self, local_bookmarks: u64, remote_bookmarks: u64) {
        let _ = self.counts.view.set((local_bookmarks, remote_bookmarks));
    }

    pub fn note_flushed(&self, lines: u64) {
        let _ = self.counts.flushed.set(lines);
    }

    /// The length of the flushed file in lines of 129 bytes, rounded up, when the command first asked
    /// about it, or `None` when it did not.
    pub fn flushed_lines(&self) -> Option<u64> {
        self.counts.flushed.get().copied()
    }

    /// The side table of the commits as (entries, bytes), and the first view as (local bookmarks,
    /// remote bookmarks); each is `None` when the command did not load it.
    pub fn store_counts(&self) -> (Option<Pair>, Option<Pair>) {
        (
            self.counts.extras.get().copied(),
            self.counts.view.get().copied(),
        )
    }

    /// The longest blocking step that took a second or more, with its time in milliseconds.
    pub fn blocked(&self) -> Option<(String, u64)> {
        self.stall
            .blocked
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Opens the step that covers the start of the command, until the dispatch hook runs, and
    /// starts the stall report when `MOTTE_JJ_STALL_REPORT_S` asks for one.
    pub fn start_stall_watch(self: &Arc<Self>) {
        *self.stall.startup.lock().unwrap_or_else(|e| e.into_inner()) =
            Some(self.step("startup", ""));
        let Some(secs) = std::env::var("MOTTE_JJ_STALL_REPORT_S")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .filter(|s| *s > 0)
        else {
            return;
        };
        let (stop, wait) = std::sync::mpsc::channel::<()>();
        *self.stall.stop.lock().unwrap_or_else(|e| e.into_inner()) = Some(stop);
        let ctx = self.clone();
        std::thread::spawn(move || {
            if let Err(std::sync::mpsc::RecvTimeoutError::Timeout) =
                wait.recv_timeout(std::time::Duration::from_secs(secs))
            {
                ctx.report_if_running(secs);
            }
        });
    }

    /// Prints the stall report unless the command has finished. It holds the flag while it prints, so
    /// the end of the command waits for a report that is under way and none comes after it.
    fn report_if_running(&self, secs: u64) -> bool {
        let finished = self
            .stall
            .finished
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if *finished {
            return false;
        }
        eprintln!("{}", self.stall_report(secs));
        true
    }

    pub fn startup_done(&self) {
        drop(
            self.stall
                .startup
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take(),
        );
    }

    fn stall_report(&self, secs: u64) -> String {
        let open = self.stall.open.lock().unwrap_or_else(|e| e.into_inner());
        let mut text = format!("jj: still running after {secs} s;");
        if open.is_empty() {
            text.push_str(" no blocking step is open, so the wait is in jj's own code");
        }
        for (_, label, detail, since) in open.iter().rev() {
            text.push_str(&format!(
                " in {label} {detail} for {} ms;",
                since.elapsed().as_millis()
            ));
        }
        text
    }
}

/// Opens a blocking step on the current command, or none when no command runs on the thread.
pub fn step(label: &'static str, detail: impl Into<String>) -> Step {
    match try_current() {
        Some(ctx) => ctx.step(label, detail),
        None => Step(None),
    }
}

type OpHeads = BTreeMap<PathBuf, (i64, Vec<String>)>;

/// What a command knows of the flushed file besides its contents: the lines that it appended to the
/// file itself, each after a newline, and the operations that it wrote, which no file lists yet.
#[derive(Default)]
pub(crate) struct Flushed {
    pub(crate) repo: Option<PathBuf>,
    pub(crate) appended: String,
    pub(crate) written: HashSet<String>,
}

#[derive(Default)]
pub(crate) struct Tally {
    get: AtomicU64,
    getbatch: AtomicU64,
    walk: AtomicU64,
    whoami: AtomicU64,
    keep_hits: AtomicU64,
    keep_misses: AtomicU64,
}

/// The counts of a command, read once.
pub struct Observed {
    pub get: u64,
    pub getbatch: u64,
    pub walk: u64,
    pub whoami: u64,
    pub keep_hits: u64,
    pub keep_misses: u64,
    pub error_class: Option<&'static str>,
}

#[derive(Default)]
pub struct CommandContext {
    pub(crate) deferred: Mutex<BTreeMap<PathBuf, Batch>>,
    pub(crate) flushing: Mutex<()>,
    pub(crate) uploads: crate::uploads::Uploads,
    pub(crate) background: Mutex<Background>,
    pub(crate) background_idle: Condvar,
    pub(crate) last_opheads: Mutex<OpHeads>,
    pub(crate) loaded: Mutex<OpHeads>,
    pub(crate) unswapped: Mutex<Vec<Pending>>,
    pub(crate) flushed: Mutex<Flushed>,
    pub(crate) local_only: AtomicBool,
    pub(crate) warned_local_only: AtomicBool,
    pub(crate) trace: OnceLock<State>,
    pub(crate) marks: Mutex<BTreeMap<&'static str, std::time::Instant>>,
    pub(crate) notes: Mutex<BTreeMap<&'static str, i64>>,
    pub(crate) outcome: Mutex<Option<&'static str>>,
    pub(crate) command: OnceLock<&'static str>,
    pub(crate) error_class: Mutex<Option<&'static str>>,
    pub(crate) tally: Tally,
    pub(crate) resident: AtomicBool,
    pub(crate) sockets: Mutex<BTreeMap<PathBuf, PathBuf>>,
    pub(crate) bindings: Mutex<BTreeMap<PathBuf, crate::ctl::Binding>>,
    pub(crate) probes: Mutex<BTreeMap<PathBuf, crate::ctl::Conn>>,
    pub abandoned: AtomicBool,
    /// The shared command lock of the command, which a long wait gives back.
    pub command_lock: Mutex<Option<std::fs::File>>,
    pub(crate) ended: AtomicBool,
    pub(crate) closed: AtomicBool,
    pub(crate) retry_stalled_update: AtomicBool,
    pub(crate) small_refused: AtomicBool,
    pub(crate) stall: Stall,
    counts: Counts,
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

pub fn stage(label: &'static str) {
    if let Ok(ctx) = require() {
        ctx.marks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry(label)
            .or_insert_with(std::time::Instant::now);
    }
}

const COMMANDS: &[&str] = &[
    "abandon",
    "absorb",
    "arrange",
    "bench",
    "bisect",
    "bookmark",
    "commit",
    "config",
    "converge",
    "debug",
    "describe",
    "diff",
    "diffedit",
    "duplicate",
    "edit",
    "evolog",
    "file",
    "fix",
    "gerrit",
    "git",
    "help",
    "interdiff",
    "log",
    "metaedit",
    "motte",
    "new",
    "next",
    "operation",
    "parallelize",
    "prev",
    "rebase",
    "redo",
    "resolve",
    "restore",
    "revert",
    "root",
    "run",
    "show",
    "sign",
    "simplify-parents",
    "sparse",
    "split",
    "squash",
    "status",
    "tag",
    "undo",
    "unsign",
    "util",
    "version",
    "workspace",
];
const NESTED: &[(&str, &str, &str)] = &[
    ("bookmark", "list", "bookmark list"),
    ("file", "show", "file show"),
    ("file", "list", "file list"),
    ("file", "annotate", "file annotate"),
    ("file", "search", "file search"),
    ("file", "track", "file track"),
    ("file", "untrack", "file untrack"),
    ("operation", "log", "operation log"),
    ("operation", "show", "operation show"),
    ("operation", "diff", "operation diff"),
    ("motte", "init", "motte init"),
    ("motte", "dirty", "motte dirty"),
    ("motte", "rebind", "motte rebind"),
    ("motte", "verify", "motte verify"),
    ("motte", "flush", "motte flush"),
    ("motte", "sync", "motte sync"),
    ("motte", "snapshot", "motte snapshot"),
    ("motte", "restore", "motte restore"),
    ("motte", "rematerialize", "motte rematerialize"),
    ("motte", "attach", "motte attach"),
    ("motte", "changes", "motte changes"),
    ("motte", "push", "motte push"),
    ("motte", "fetch", "motte fetch"),
    ("motte", "follow", "motte follow"),
];

/// The name of a command for its span: a fixed word, never an argument.
pub fn command_name(top: &str, sub: Option<&str>) -> &'static str {
    let Some(top) = COMMANDS.iter().find(|c| **c == top) else {
        return "other";
    };
    sub.and_then(|sub| NESTED.iter().find(|(t, s, _)| t == top && *s == sub))
        .map_or(top, |(_, _, name)| name)
}

pub fn note(key: &'static str, value: i64) {
    if let Ok(ctx) = require() {
        ctx.notes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(key, value);
    }
}

pub fn between(from: &str, to: &str) -> Option<i64> {
    let ctx = try_current()?;
    let marks = ctx.marks.lock().unwrap_or_else(|e| e.into_inner());
    let (a, b) = (marks.get(from)?, marks.get(to)?);
    Some(b.saturating_duration_since(*a).as_micros() as i64)
}

/// Notes the class of a failure of the store that the command returns.
pub fn note_failure(e: &crate::ctl::StoreError) {
    if let Some(ctx) = try_current() {
        ctx.note_error(crate::ctl::error_class(e));
    }
}

pub fn notes() -> Vec<(&'static str, i64)> {
    try_current().map_or_else(Vec::new, |ctx| {
        let notes = ctx.notes.lock().unwrap_or_else(|e| e.into_inner());
        notes.iter().map(|(k, v)| (*k, *v)).collect()
    })
}

pub fn begin() -> (Arc<CommandContext>, Guard) {
    let fresh = Arc::<CommandContext>::default();
    fresh
        .marks
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert("begin", std::time::Instant::now());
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

    pub fn set_command(&self, name: &'static str) {
        let _ = self.command.set(name);
    }

    pub fn set_resident(&self) {
        self.resident
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }

    pub fn count_request(&self, op: &str) {
        let counter = match op {
            "get" => &self.tally.get,
            "getbatch" => &self.tally.getbatch,
            "walk" => &self.tally.walk,
            "whoami" => &self.tally.whoami,
            _ => return,
        };
        counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    pub fn count_keep(&self, hit: bool) {
        let counter = if hit {
            &self.tally.keep_hits
        } else {
            &self.tally.keep_misses
        };
        counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    pub fn note_error(&self, class: &'static str) {
        self.error_class
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get_or_insert(class);
    }

    pub fn observed(&self) -> Observed {
        let load = |c: &AtomicU64| c.load(std::sync::atomic::Ordering::Relaxed);
        Observed {
            get: load(&self.tally.get),
            getbatch: load(&self.tally.getbatch),
            walk: load(&self.tally.walk),
            whoami: load(&self.tally.whoami),
            keep_hits: load(&self.tally.keep_hits),
            keep_misses: load(&self.tally.keep_misses),
            error_class: *self.error_class.lock().unwrap_or_else(|e| e.into_inner()),
        }
    }

    pub fn note_exit(&self, code: u8) {
        let class = match code {
            0 => "ok",
            1 => "user_error",
            2 => "usage_error",
            3 => "broken_pipe",
            255 => "internal_error",
            _ => "other",
        };
        *self.outcome.lock().unwrap_or_else(|e| e.into_inner()) = Some(class);
    }

    pub fn finish(self: &Arc<Self>) -> Result<(), crate::ctl::StoreError> {
        self.seal();
        let stored = crate::ctl::flush_all_deferred(self);
        match &stored {
            Ok(()) => crate::stores::settle_unswapped(self),
            Err(e) => {
                let mut outcome = self.outcome.lock().unwrap_or_else(|e| e.into_inner());
                if *outcome == Some("ok") {
                    *outcome = Some("store_error");
                }
                drop(outcome);
                self.note_error(crate::ctl::error_class(e));
                eprintln!("Error: cannot store the objects that this command wrote: {e}");
                crate::stores::discard_unswapped_ops(self);
            }
        }
        self.startup_done();
        *self
            .stall
            .finished
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = true;
        drop(
            self.stall
                .stop
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take(),
        );
        crate::trace::shutdown(self);
        self.close();
        stored
    }
}

impl std::fmt::Debug for CommandContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CommandContext")
    }
}

#[cfg(test)]
mod stall_tests {
    use super::*;

    #[test]
    fn a_read_and_a_write_of_one_group_get_names_that_differ() {
        assert_eq!(command_name("bookmark", Some("list")), "bookmark list");
        assert_eq!(command_name("bookmark", Some("create")), "bookmark");
        assert_eq!(command_name("file", Some("zzsentinel")), "file");
        assert_eq!(command_name("zzsentinel", Some("show")), "other");
    }

    #[test]
    fn every_top_level_command_of_the_vendored_cli_has_a_name() {
        let app = jj_cli::commands::default_app();
        for sub in app.get_subcommands() {
            assert!(
                COMMANDS.contains(&sub.get_name()),
                "{} is not in COMMANDS",
                sub.get_name()
            );
        }
    }

    #[test]
    fn the_first_counts_of_a_command_win() {
        let (ctx, _guard) = begin();
        assert_eq!(ctx.store_counts(), (None, None));
        ctx.note_extras(3, 120);
        ctx.note_extras(9, 900);
        ctx.note_view(2, 5);
        ctx.note_view(7, 7);
        assert_eq!(ctx.store_counts(), (Some((3, 120)), Some((2, 5))));
        assert_eq!(ctx.flushed_lines(), None);
        ctx.note_flushed(4);
        ctx.note_flushed(8);
        assert_eq!(ctx.flushed_lines(), Some(4));
    }

    #[test]
    fn a_step_of_a_second_or_more_is_kept_with_its_time_and_the_longest_wins() {
        let ctx = Arc::<CommandContext>::default();
        let long = std::time::Instant::now() - std::time::Duration::from_secs(3);
        let short = std::time::Instant::now() - std::time::Duration::from_secs(2);
        drop(ctx.step("daemon", "get"));
        assert_eq!(ctx.blocked(), None);
        drop(ctx.step_since("command_lock", "/secret/path", short));
        assert_eq!(ctx.blocked().unwrap().0, "command_lock");
        drop(ctx.step_since("daemon", "token", long));
        drop(ctx.step_since("daemon", "dirty", short));
        let (step, ms) = ctx.blocked().unwrap();
        assert_eq!(step, "daemon token");
        assert!((3000..4000).contains(&ms), "{ms}");
    }

    #[test]
    fn a_command_that_never_dispatches_releases_its_context_when_it_finishes() {
        let ctx = Arc::<CommandContext>::default();
        ctx.start_stall_watch();
        let weak = Arc::downgrade(&ctx);
        ctx.finish().unwrap();
        drop(ctx);
        assert!(weak.upgrade().is_none());
    }

    #[test]
    fn a_stall_report_does_not_print_after_the_command_finished() {
        let ctx = Arc::<CommandContext>::default();
        assert!(ctx.report_if_running(1));
        ctx.finish().unwrap();
        assert!(!ctx.report_if_running(1));
    }
}
