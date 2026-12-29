//! The snapshot of overlay mode. The daemon lists what differs between the mount and its base. The
//! shim settles those paths, and the paths where the last snapshot tree differs from the base, with
//! jj's own rules, and reads a file again only when its `lstat` or the host change time that the daemon
//! sent changed.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::atomic::Ordering;
use std::time::Instant;

use futures::StreamExt as _;
use jj_lib::backend::{MergedTreeValueExt as _, TreeId};
use jj_lib::matchers::{EverythingMatcher, Visit};
use jj_lib::merged_tree::{MergedTree, TreeDiffEntry};
use jj_lib::repo_path::{RepoPath, RepoPathBuf};
use jj_lib::working_copy::{SnapshotError, SnapshotOptions, SnapshotStats};

use super::cache::FileCache;
use super::settled::Settled;
use super::{Built, IgnoreCtx, Item, LockedVfsWorkingCopy, is_reserved, now_ns, snap_err};
use crate::control_name::{control_root, left_out};
use crate::ctl::{DirtyEntry, DirtyReply, TokenReply, token_settled};

const MAX_ROOTS: usize = 256;

/// Whether the snapshot leaves the tree as it is at a path of the dirty set.
fn leaves_out(mount: &Path, entry: &DirtyEntry) -> bool {
    is_reserved(&entry.path) || left_out(mount, &entry.path, entry.kind == "deleted")
}

fn removed_by_ancestor(items: &BTreeMap<String, Item>, path: &str) -> bool {
    path.match_indices('/').any(|(i, _)| {
        items.get(&path[..i]).is_some_and(|it| {
            matches!(it.kind.as_str(), "deleted" | "file" | "symlink")
                || (it.kind == "dir" && it.opaque)
        })
    })
}

impl LockedVfsWorkingCopy {
    fn save_after_flush(
        &self,
        cache: Option<FileCache>,
        settled: Settled,
    ) -> Result<(), SnapshotError> {
        let state = self.state_path.clone();
        if let Some(cache) = cache {
            let state = state.clone();
            self.ctl
                .after_flush(move || {
                    if let Err(e) = cache.save(&state) {
                        eprintln!("warning: cannot write the snapshot cache: {e}");
                    }
                })
                .map_err(|e| snap_err("cannot register the snapshot cache write", e))?;
        }
        self.ctl
            .after_flush(move || {
                if let Err(e) = settled.save(&state) {
                    eprintln!("warning: cannot write the settled token: {e}");
                }
            })
            .map_err(|e| snap_err("cannot register the settled token write", e))
    }

    pub(super) async fn snapshot_overlay(
        &mut self,
        options: &SnapshotOptions<'_>,
        mut reply: DirtyReply,
        skip: Vec<String>,
        op: &mut crate::trace::Op,
        t_all: Instant,
    ) -> Result<(MergedTree, SnapshotStats), SnapshotError> {
        let start_ns = now_ns();
        let _paths = crate::backend::path_reads(&self.store);
        let base_id = TreeId::try_from_hex(&reply.base_tree)
            .filter(|_| reply.base_tree.len() == 40)
            .ok_or_else(|| snap_err("the daemon names no base tree", reply.base_tree.clone()))?;
        let base = MergedTree::resolved(self.store.clone(), base_id);
        let n_entries = reply.entries.len();
        self.name_left_out(options, &reply.entries)?;
        let step = Instant::now();
        let items = self
            .overlay_items(&base, std::mem::take(&mut reply.entries))
            .await?;
        op.set("items_us", step.elapsed().as_micros() as i64);
        op.set("candidates", items.len() as i64);
        op.set("dirty_files", n_entries as i64);
        let ctx = self.ctl.context().clone();
        ctx.last_snapshot[0].store(n_entries as u64, Ordering::Relaxed);
        ctx.last_snapshot[1].store(0, Ordering::Relaxed);
        let step = Instant::now();
        let loaded = FileCache::load(&self.state_path, &reply.base_tree, &self.st.mount);
        op.set("cache_us", step.elapsed().as_micros() as i64);
        let full = ctx.force_full.load(Ordering::Relaxed);
        let step = Instant::now();
        let built = self
            .build_tree(options, &items, Some(&loaded), !full, start_ns)
            .await?;
        op.set("build_us", step.elapsed().as_micros() as i64);
        for (at, key) in ["read_us", "put_us", "tree_us"].into_iter().enumerate() {
            op.set(key, built.parts_us[at]);
        }
        op.set("total_entries", n_entries as i64);
        op.set("ignored_entries", built.ignored as i64);
        let recordable =
            built.stats.untracked_paths.is_empty() && built.stats.invalid_utf8_paths.is_empty();
        let roots = recorded_roots(&skip, &built.ignored_roots);
        let next = self.next_skip_differs(options, &skip, &roots, &built.tree);
        let pending = next.await?;
        let mut settled = Settled::of(
            &self.st.mount,
            &reply,
            recordable,
            &built.tree,
            options.max_new_file_size,
            skip,
            roots,
        );
        settled.pending = pending;
        let Built {
            tree,
            stats,
            files,
            bytes,
            stamps,
            timing,
            ..
        } = built;
        let next = loaded.with_files(stamps);
        let step = Instant::now();
        self.save_after_flush((next != loaded).then_some(next), settled)?;
        op.set("save_us", step.elapsed().as_micros() as i64);
        if tree.tree_ids_and_labels() != self.tree.tree_ids_and_labels()
            || !self.st.unwritten.is_empty()
        {
            self.dirty = true;
        }
        self.tree = tree.clone();
        self.st.unwritten.clear();
        self.prune_conflict_markers().await?;
        op.set("bytes_read", bytes as i64);
        ctx.last_snapshot[1].store(bytes, Ordering::Relaxed);
        super::trace_line_if(format!(
            "snapshot(overlay): dirty_entries={n_entries} candidates={} files_read={files} bytes={bytes} {timing} total={:?}",
            items.len(),
            t_all.elapsed()
        ));
        Ok((tree, stats))
    }

    /// Whether the next snapshot would send another skip list than this one did. It asks `skip_roots`
    /// itself, so a root that the next snapshot refuses, for the cap, a rule or the tree, cannot keep
    /// the short path closed.
    async fn next_skip_differs(
        &self,
        options: &SnapshotOptions<'_>,
        skip: &[String],
        roots: &[String],
        tree: &MergedTree,
    ) -> Result<bool, SnapshotError> {
        let next = super::skip::skip_roots(
            &self.store,
            tree,
            &self.st.mount,
            options.base_ignores.clone(),
            options.force_tracking_matcher,
            roots,
        )
        .await?;
        Ok(next.iter().collect::<BTreeSet<_>>() != skip.iter().collect::<BTreeSet<_>>())
    }

    /// A skipped directory is not in the token, so a rule that stops ignoring one must be seen
    /// here. A request to force-track a path never reuses a snapshot: the last one left the path out
    /// under other options. The trust is that of the check that skips a publish and of the stamps:
    /// a settled token that two walks share means no entry outside the skip list changed. A rule
    /// outside the upper directory, such as the global ignore file, is not in the token.
    pub(super) fn unchanged_since_last(
        &self,
        options: &SnapshotOptions<'_>,
        last: Option<&Settled>,
        before: Option<&BarrierBefore>,
        op: &mut crate::trace::Op,
    ) -> Option<(MergedTree, SnapshotStats)> {
        if !self.short_path_open(options) {
            return None;
        }
        let last = last.filter(|l| !l.pending)?;
        let step = Instant::now();
        let mut ignore = IgnoreCtx::new(&self.st.mount, options.base_ignores.clone());
        for root in &last.skip {
            let rp = RepoPathBuf::from_internal_string(root.clone()).ok()?;
            if !ignore.dir_ignored(&rp).ok()? {
                return None;
            }
        }
        op.set("ignore_us", step.elapsed().as_micros() as i64);
        let asked = Instant::now();
        let shown = self.ctl.token(&last.skip);
        op.set("token_us", asked.elapsed().as_micros() as i64);
        let shown = shown.ok()?;
        if let Some(before) = before.filter(|b| b.skip == last.skip) {
            note_barrier(op, before, &shown.token);
        }
        if !last.holds(
            &shown.token,
            &shown.base_tree,
            &self.tree,
            options.max_new_file_size,
        ) {
            return None;
        }
        Some(self.unchanged_result(op))
    }

    /// The probe runs only under tracing and on a client that gives up, because the answer
    /// serves no one but the span and a lost one must not hold the command.
    pub(super) fn barrier_before(
        &self,
        last: Option<&Settled>,
        op: &crate::trace::Op,
    ) -> Option<BarrierBefore> {
        let last = last?;
        if !op.recording() || !sampled(0) {
            return None;
        }
        let probe = self.ctl.speculative_peer(PROBE_TIMEOUT);
        let first = probe.token(&last.skip).ok().filter(TokenReply::settled)?;
        let control = if sampled(1) {
            probe
                .token(&last.skip)
                .ok()
                .filter(TokenReply::settled)
                .map(|again| again.token != first.token)
        } else {
            None
        };
        Some(BarrierBefore {
            token: first.token,
            skip: last.skip.clone(),
            control,
        })
    }

    fn short_path_open(&self, options: &SnapshotOptions<'_>) -> bool {
        !self.ctl.context().force_full.load(Ordering::Relaxed)
            && self.st.unwritten.is_empty()
            && options.force_tracking_matcher.visit(RepoPath::root()) == Visit::Nothing
    }

    fn unchanged_result(&self, op: &mut crate::trace::Op) -> (MergedTree, SnapshotStats) {
        op.set("unchanged", 1);
        let ctx = self.ctl.context();
        ctx.last_snapshot[0].store(0, Ordering::Relaxed);
        ctx.last_snapshot[1].store(0, Ordering::Relaxed);
        (self.tree.clone(), SnapshotStats::default())
    }

    /// The token to send as `since` with the `dirty` call, when the last snapshot settled one, its
    /// daemon understands `since`, and the short path is open under the same `skip`. `skip` comes
    /// from `skip_roots`, which has already dropped each root that is no longer ignored.
    pub(super) fn fold_since<'a>(
        &self,
        options: &SnapshotOptions<'_>,
        last: Option<&'a Settled>,
        skip: &[String],
    ) -> Option<&'a str> {
        let last = last.filter(|l| l.fold && !l.token.is_empty())?;
        let same =
            skip.iter().collect::<BTreeSet<_>>() == last.skip.iter().collect::<BTreeSet<_>>();
        (self.short_path_open(options)
            && same
            && last.same_inputs(&self.tree, options.max_new_file_size))
        .then_some(last.token.as_str())
    }

    /// The snapshot that a folded `dirty` answer stands for, when it found the upper directory
    /// under the token of the last snapshot and the same base tree.
    pub(super) fn folded_unchanged(
        &self,
        options: &SnapshotOptions<'_>,
        last: Option<&Settled>,
        reply: &DirtyReply,
        op: &mut crate::trace::Op,
    ) -> Option<(MergedTree, SnapshotStats)> {
        let held = reply.unchanged
            && last?.holds(
                &reply.token,
                &reply.base_tree,
                &self.tree,
                options.max_new_file_size,
            );
        held.then(|| self.unchanged_result(op))
    }

    /// Names each nested control directory that the snapshot leaves out, once for as long as it is there.
    fn name_left_out(
        &mut self,
        options: &SnapshotOptions<'_>,
        entries: &[DirtyEntry],
    ) -> Result<(), SnapshotError> {
        let roots: BTreeSet<&str> = entries
            .iter()
            .filter(|e| !is_reserved(&e.path) && leaves_out(&self.st.mount, e))
            .filter_map(|e| control_root(&e.path))
            .collect();
        let mut ignore = IgnoreCtx::new(&self.st.mount, options.base_ignores.clone());
        let mut left_out = BTreeSet::new();
        for root in roots.into_iter().take(MAX_ROOTS) {
            let path = RepoPathBuf::from_internal_string(root)
                .map_err(|e| snap_err(format!("invalid path {root:?} from daemon"), e))?;
            if !ignore.dir_ignored(&path)? && !ignore.is_ignored(&path)? {
                left_out.insert(root.to_owned());
            }
        }
        if left_out == self.st.left_out {
            return Ok(());
        }
        let new: Vec<&String> = left_out.difference(&self.st.left_out).collect();
        if let Some(first) = new.first() {
            let more = match new.len() {
                1 => String::new(),
                n => format!(" and {} more", n - 1),
            };
            eprintln!(
                "warning: the snapshot leaves out {first:?}{more}: a nested .git or .jj belongs to another repository"
            );
        }
        self.st.left_out = left_out;
        self.dirty = true;
        Ok(())
    }

    /// Every path to settle: the dirty set, and each path where the last snapshot tree differs from
    /// the base or that a checkout left unwritten. A path outside the dirty set holds its base
    /// entry, unless an ancestor in the dirty set removed the base subtree.
    async fn overlay_items(
        &self,
        base: &MergedTree,
        entries: Vec<DirtyEntry>,
    ) -> Result<BTreeMap<String, Item>, SnapshotError> {
        let mut items: BTreeMap<String, Item> = BTreeMap::new();
        let (kept, entries): (Vec<_>, Vec<_>) = entries
            .into_iter()
            .partition(|e| leaves_out(&self.st.mount, e));
        let kept: BTreeSet<String> = kept.into_iter().map(|e| e.path).collect();
        for e in entries {
            items.insert(
                e.path,
                Item {
                    kind: e.kind,
                    opaque: e.opaque,
                    known: None,
                    host_ctime_ns: e.host_ctime_ns,
                },
            );
        }
        let mut candidates: BTreeSet<String> = self.st.unwritten.clone();
        let mut diff = self.tree.diff(base, &EverythingMatcher);
        while let Some(TreeDiffEntry { path, values }) = diff.next().await {
            values?;
            candidates.insert(path.as_internal_file_string().to_owned());
        }
        drop(diff);
        let mut settled: BTreeMap<String, Item> = BTreeMap::new();
        for path in candidates {
            if is_reserved(&path) || kept.contains(&path) || items.contains_key(&path) {
                continue;
            }
            let removed = removed_by_ancestor(&items, &path);
            if control_root(&path).is_some() {
                let rp = RepoPathBuf::from_internal_string(path.clone())
                    .map_err(|e| snap_err(format!("invalid path {path:?}"), e))?;
                // The mount does not show a control name of its base, so its absence says nothing of the entry.
                let hidden = !removed && base.path_value(&rp).await?.is_present();
                if hidden || left_out(&self.st.mount, &path, true) {
                    continue;
                }
            }
            let item = if removed {
                Item::of("deleted")
            } else {
                let rp = RepoPathBuf::from_internal_string(path.clone())
                    .map_err(|e| snap_err(format!("invalid path {path:?}"), e))?;
                if self.tree.path_value(&rp).await?.as_resolved().is_none() {
                    settled.insert(path, Item::of("file"));
                    continue;
                }
                let value = base.path_value(&rp).await?;
                if value.is_file_like() {
                    Item {
                        known: Some(value),
                        ..Item::of("base")
                    }
                } else if value.is_absent() {
                    Item::of("deleted")
                } else if value.is_tree() {
                    Item::of("dir")
                } else {
                    continue;
                }
            };
            settled.insert(path, item);
        }
        items.extend(settled);
        Ok(items)
    }
}

fn recorded_roots(skip: &[String], found: &[String]) -> Vec<String> {
    skip.iter()
        .chain(found)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .take(MAX_ROOTS)
        .cloned()
        .collect()
}

pub(super) struct BarrierBefore {
    token: String,
    pub(super) skip: Vec<String>,
    control: Option<bool>,
}

const PROBE_TIMEOUT: std::time::Duration = std::time::Duration::from_millis(500);

fn check_every() -> u128 {
    std::env::var("MOTTE_BARRIER_CHECK_EVERY")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(4)
}

fn sampled(lane: u128) -> bool {
    let every = check_every();
    every != 0 && (now_ns() as u128 >> (10 + 4 * lane)).is_multiple_of(every)
}

pub(super) fn note_barrier(op: &mut crate::trace::Op, before: &BarrierBefore, after: &str) {
    if token_settled(after) {
        op.set("barrier_checked", 1);
        op.set("barrier_moved", i64::from(before.token != after));
        if let Some(moved) = before.control {
            op.set("control_moved", i64::from(moved));
        }
    }
}
