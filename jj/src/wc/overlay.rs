//! The snapshot of overlay mode. The daemon lists what differs between the mount and its base. The
//! shim settles those paths, and the paths where the last snapshot tree differs from the base, with
//! jj's own rules, and reads a file again only when its `lstat` or the host change time that the daemon
//! sent changed.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::Ordering;
use std::time::Instant;

use futures::StreamExt as _;
use jj_lib::backend::{MergedTreeValueExt as _, TreeId};
use jj_lib::matchers::{EverythingMatcher, Visit};
use jj_lib::merged_tree::{MergedTree, TreeDiffEntry};
use jj_lib::object_id::ObjectId as _;
use jj_lib::repo_path::{RepoPath, RepoPathBuf};
use jj_lib::working_copy::{SnapshotError, SnapshotOptions, SnapshotStats};

use super::cache::FileCache;
use super::settled::Settled;
use super::{Built, IgnoreCtx, Item, LockedVfsWorkingCopy, is_reserved, now_ns, snap_err};
use crate::ctl::{DirtyEntry, DirtyReply};

const MAX_ROOTS: usize = 256;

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
        let items = self
            .overlay_items(&base, std::mem::take(&mut reply.entries))
            .await?;
        op.set("dirty_files", n_entries as i64);
        let ctx = self.ctl.context().clone();
        ctx.last_snapshot[0].store(n_entries as u64, Ordering::Relaxed);
        ctx.last_snapshot[1].store(0, Ordering::Relaxed);
        let loaded = FileCache::load(&self.state_path, reply.mount_base(), &self.st.mount);
        let full = ctx.force_full.load(Ordering::Relaxed);
        let built = self
            .build_tree(options, &items, Some(&loaded), !full, start_ns)
            .await?;
        op.set("total_entries", n_entries as i64);
        op.set("ignored_entries", built.ignored as i64);
        let recordable =
            built.stats.untracked_paths.is_empty() && built.stats.invalid_utf8_paths.is_empty();
        let roots = recorded_roots(&skip, &built.ignored_roots);
        let settled = Settled::of(
            &self.st.mount,
            &reply,
            recordable,
            &built.tree,
            options.max_new_file_size,
            skip,
            roots,
        );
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
        self.save_after_flush((next != loaded).then_some(next), settled)?;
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

    /// A skipped directory is not in the token, so a rule that stops ignoring one must be seen
    /// here. A request to force-track a path never reuses a snapshot: the last one left the path out
    /// under other options. The trust is that of the check that skips a publish and of the stamps:
    /// a settled token that two walks share means no entry outside the skip list changed. A rule
    /// outside the upper directory, such as the global ignore file, is not in the token.
    pub(super) fn unchanged_since_last(
        &self,
        options: &SnapshotOptions<'_>,
        last: Option<&Settled>,
        op: &mut crate::trace::Op,
    ) -> Option<(MergedTree, SnapshotStats)> {
        if !self.short_path_open(options) {
            return None;
        }
        let last = last?;
        let mut ignore = IgnoreCtx::new(&self.st.mount, options.base_ignores.clone());
        for root in &last.skip {
            let rp = RepoPathBuf::from_internal_string(root.clone()).ok()?;
            if !ignore.dir_ignored(&rp).ok()? {
                return None;
            }
        }
        let asked = Instant::now();
        let shown = self.ctl.token(&last.skip);
        op.set("token_us", asked.elapsed().as_micros() as i64);
        let shown = shown.ok()?;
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

    pub(super) async fn snapshot_dirty(
        &mut self,
        options: &SnapshotOptions<'_>,
        last: Option<&Settled>,
        skip: Vec<String>,
        op: &mut crate::trace::Op,
        t_all: Instant,
    ) -> Result<(MergedTree, SnapshotStats), SnapshotError> {
        let since = self.fold_since(options, last, &skip);
        let rel_tree = since.and_then(|_| self.rel_tree());
        let rel = since.zip(rel_tree.as_deref());
        let mut reply = super::dirty_timed(&self.ctl, &skip, since, rel, op)?;
        if let Some(unchanged) = self.folded_unchanged(options, last, &reply, op) {
            return Ok(unchanged);
        }
        if reply.unchanged || !super::relative_answer(&reply, rel_tree.as_deref()) {
            reply = super::dirty_timed(&self.ctl, &skip, None, None, op)?;
        }
        let relative = !reply.mount_tree.is_empty();
        op.set("relative", i64::from(relative));
        let result = self
            .snapshot_overlay(options, reply, skip.clone(), op, t_all)
            .await?;
        if relative && super::rel_check_on() {
            return self.check_relative(options, skip, result, op, t_all).await;
        }
        Ok(result)
    }

    /// The tree of the last snapshot, as the `rel_tree` of a `dirty` call: the one tree that the working
    /// copy shows, unless it is a conflict.
    pub(super) fn rel_tree(&self) -> Option<String> {
        self.tree.tree_ids().as_resolved().map(|id| id.hex())
    }

    /// The check mode of the relative answer: the snapshot that the relative answer gave is built again
    /// from the whole dirty set over its tree. A different tree means that the relative answer left a
    /// change out; the result of the whole answer stands, and the mismatch is counted and reported.
    pub(super) async fn check_relative(
        &mut self,
        options: &SnapshotOptions<'_>,
        skip: Vec<String>,
        relative: (MergedTree, SnapshotStats),
        op: &mut crate::trace::Op,
        t_all: Instant,
    ) -> Result<(MergedTree, SnapshotStats), SnapshotError> {
        let whole = super::dirty_timed(&self.ctl, &skip, None, None, op)?;
        let result = self
            .snapshot_overlay(options, whole, skip, op, t_all)
            .await?;
        let same = result.0.tree_ids_and_labels() == relative.0.tree_ids_and_labels();
        op.set("rel_mismatch", i64::from(!same));
        if !same {
            eprintln!("warning: the relative dirty answer differed from the whole one");
        }
        Ok(result)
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

    /// Every path to settle: the dirty set, and each path where the last snapshot tree differs from
    /// the base or that a checkout left unwritten. A path outside the dirty set holds its base
    /// entry, unless an ancestor in the dirty set removed the base subtree.
    async fn overlay_items(
        &self,
        base: &MergedTree,
        entries: Vec<DirtyEntry>,
    ) -> Result<BTreeMap<String, Item>, SnapshotError> {
        let mut items: BTreeMap<String, Item> = BTreeMap::new();
        for e in entries.into_iter().filter(|e| !is_reserved(&e.path)) {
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
            if is_reserved(&path) || items.contains_key(&path) {
                continue;
            }
            let item = if removed_by_ancestor(&items, &path) {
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
