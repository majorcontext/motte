use std::io::Write as _;
use std::path::Path;

use futures::StreamExt as _;
use jj_cli::cli_util::CommandHelper;
use jj_cli::command_error::CommandError;
use jj_cli::ui::Ui;
use jj_lib::object_id::ObjectId as _;
use jj_lib::repo::Repo as _;
use jj_lib::repo_path::RepoPathBuf;

use crate::cmd_err;

/// What the walk of the mount must know of the tree: its submodules, and the nested control directories that it has. The
/// snapshot leaves those directories as they are in the tree while the mount has them, and the other ones out.
#[derive(Default)]
struct Known {
    links: std::collections::BTreeMap<String, gix::ObjectId>,
    control: std::collections::BTreeMap<String, Option<gix::objs::tree::Entry>>,
    /// The names of `control` that the base of the daemon has. The mount does not show them.
    hidden: std::collections::BTreeSet<String>,
}

impl Known {
    fn leaves_out(&self, path: &str, name: &std::ffi::OsStr) -> bool {
        let Some(name) = name.to_str() else {
            return false;
        };
        path == name && motte_jj::stores::is_reserved_root(name)
            || motte_jj::control_name::is_control_name(name)
    }
}

fn join(rel: &str, name: &std::ffi::OsStr) -> String {
    if rel.is_empty() {
        name.to_string_lossy().into_owned()
    } else {
        format!("{rel}/{}", name.to_string_lossy())
    }
}

fn is_empty_dir(dir: &Path) -> std::io::Result<bool> {
    Ok(std::fs::read_dir(dir)?.next().is_none())
}

fn tree_entry(
    at: &RepoPathBuf,
    value: jj_lib::backend::MergedTreeValue,
) -> Option<gix::objs::tree::Entry> {
    use gix::object::tree::EntryKind;
    use jj_lib::backend::TreeValue;
    let (kind, id) = match value.into_resolved().ok()?? {
        TreeValue::Tree(id) => (EntryKind::Tree, id.to_bytes()),
        TreeValue::File { id, executable, .. } if executable => {
            (EntryKind::BlobExecutable, id.to_bytes())
        }
        TreeValue::File { id, .. } => (EntryKind::Blob, id.to_bytes()),
        TreeValue::Symlink(id) => (EntryKind::Link, id.to_bytes()),
        TreeValue::GitSubmodule(id) => (EntryKind::Commit, id.to_bytes()),
    };
    Some(gix::objs::tree::Entry {
        mode: kind.into(),
        filename: at.components().next_back()?.as_internal_str().into(),
        oid: gix::ObjectId::try_from(&id[..]).ok()?,
    })
}

async fn known(
    tree: &jj_lib::merged_tree::MergedTree,
    base: &jj_lib::merged_tree::MergedTree,
) -> Result<Known, CommandError> {
    let mut out = Known::default();
    let mut entries = tree.entries();
    while let Some((p, v)) = entries.next().await {
        if let Some(root) = motte_jj::control_name::control_root(p.as_internal_file_string())
            && !out.control.contains_key(root)
        {
            let at = RepoPathBuf::from_internal_string(root).map_err(cmd_err)?;
            let value = tree.path_value(&at).await.map_err(cmd_err)?;
            out.control.insert(root.to_owned(), tree_entry(&at, value));
            if base.path_value(&at).await.map_err(cmd_err)?.is_present() {
                out.hidden.insert(root.to_owned());
            }
        }
        if let Ok(Ok(Some(jj_lib::backend::TreeValue::GitSubmodule(id)))) =
            v.map(|v| v.into_resolved())
        {
            let oid = gix::ObjectId::try_from(id.as_bytes()).map_err(cmd_err)?;
            out.links
                .insert(p.as_internal_file_string().to_owned(), oid);
        }
    }
    Ok(out)
}

fn hash_mount_dir(dir: &Path, rel: &str, known: &Known) -> std::io::Result<Option<gix::ObjectId>> {
    use std::os::unix::ffi::OsStrExt as _;
    use std::os::unix::fs::MetadataExt as _;
    let mut entries: Vec<gix::objs::tree::Entry> = vec![];
    for e in std::fs::read_dir(dir)? {
        let e = e?;
        let name = e.file_name();
        let p = join(rel, &name);
        if known.leaves_out(&p, &name) {
            entries.extend(known.control.get(&p).cloned().flatten());
            continue;
        }
        let md = std::fs::symlink_metadata(e.path())?;
        let (mode, oid) = if let Some(id) = known
            .links
            .get(&p)
            .filter(|_| md.is_dir() && is_empty_dir(&e.path()).unwrap_or(false))
        {
            (gix::object::tree::EntryKind::Commit, *id)
        } else if md.file_type().is_symlink() {
            let t = std::fs::read_link(e.path())?;
            (
                gix::object::tree::EntryKind::Link,
                motte_jj::ctl::hash_object(gix::objs::Kind::Blob, t.as_os_str().as_bytes()),
            )
        } else if md.is_file() {
            let data = std::fs::read(e.path())?;
            let kind = if md.mode() & 0o100 != 0 {
                gix::object::tree::EntryKind::BlobExecutable
            } else {
                gix::object::tree::EntryKind::Blob
            };
            (
                kind,
                motte_jj::ctl::hash_object(gix::objs::Kind::Blob, &data),
            )
        } else if md.is_dir() {
            match hash_mount_dir(&e.path(), &p, known)? {
                Some(id) => (gix::object::tree::EntryKind::Tree, id),
                None => continue,
            }
        } else {
            continue;
        };
        entries.push(gix::objs::tree::Entry {
            mode: mode.into(),
            filename: name.as_bytes().into(),
            oid,
        });
    }
    for root in &known.hidden {
        let (parent, name) = root.rsplit_once('/').unwrap_or(("", root));
        if parent == rel && !entries.iter().any(|e| e.filename == name) {
            entries.extend(known.control.get(root).cloned().flatten());
        }
    }
    if entries.is_empty() {
        return Ok(None);
    }
    entries.sort_unstable();
    use gix::objs::WriteTo as _;
    let mut buf = vec![];
    gix::objs::Tree { entries }.write_to(&mut buf)?;
    Ok(Some(motte_jj::ctl::hash_object(
        gix::objs::Kind::Tree,
        &buf,
    )))
}

fn mount_entries(
    dir: &Path,
    rel: &str,
    known: &Known,
    out: &mut std::collections::BTreeMap<String, String>,
) -> std::io::Result<()> {
    use std::os::unix::ffi::OsStrExt as _;
    use std::os::unix::fs::MetadataExt as _;
    for e in std::fs::read_dir(dir)? {
        let e = e?;
        let name = e.file_name();
        let p = join(rel, &name);
        if known.leaves_out(&p, &name) {
            continue;
        }
        let md = std::fs::symlink_metadata(e.path())?;
        if let Some(id) = known
            .links
            .get(&p)
            .filter(|_| md.is_dir() && is_empty_dir(&e.path()).unwrap_or(false))
        {
            out.insert(p, format!("G:{id}"));
        } else if md.file_type().is_symlink() {
            let t = std::fs::read_link(e.path())?;
            out.insert(
                p,
                format!(
                    "L:{}",
                    motte_jj::ctl::hash_object(gix::objs::Kind::Blob, t.as_os_str().as_bytes())
                ),
            );
        } else if md.is_file() {
            let data = std::fs::read(e.path())?;
            let k = if md.mode() & 0o100 != 0 { "X" } else { "F" };
            out.insert(
                p,
                format!(
                    "{k}:{}",
                    motte_jj::ctl::hash_object(gix::objs::Kind::Blob, &data)
                ),
            );
        } else if md.is_dir() {
            mount_entries(&e.path(), &p, known, out)?;
        }
    }
    Ok(())
}

async fn describe_mismatch(
    tree: &jj_lib::merged_tree::MergedTree,
    root: &Path,
    known: &Known,
) -> Vec<String> {
    let mut mount = std::collections::BTreeMap::new();
    let _ = mount_entries(root, "", known, &mut mount);
    let mut want = std::collections::BTreeMap::new();
    let mut entries = tree.entries();
    while let Some((p, v)) = entries.next().await {
        let path = p.as_internal_file_string();
        if motte_jj::control_name::left_out(root, path, true)
            || motte_jj::control_name::control_root(path).is_some_and(|r| known.hidden.contains(r))
        {
            continue;
        }
        let s = match v.map(|v| v.into_resolved()) {
            Ok(Ok(Some(jj_lib::backend::TreeValue::File { id, executable, .. }))) => {
                format!("{}:{}", if executable { "X" } else { "F" }, id.hex())
            }
            Ok(Ok(Some(jj_lib::backend::TreeValue::Symlink(id)))) => format!("L:{}", id.hex()),
            Ok(Ok(Some(jj_lib::backend::TreeValue::GitSubmodule(id)))) => format!("G:{}", id.hex()),
            other => format!("other:{other:?}"),
        };
        want.insert(p.as_internal_file_string().to_owned(), s);
    }
    let mut diffs = vec![];
    for (p, m) in &mount {
        match want.get(p) {
            None => diffs.push(format!("only in mount: {p} {m}")),
            Some(w) if w != m => diffs.push(format!("differs: {p} mount={m} tree={w}")),
            _ => {}
        }
    }
    for p in want.keys() {
        if !mount.contains_key(p) {
            diffs.push(format!("only in tree: {p}"));
        }
    }
    diffs.truncate(25);
    diffs
}

pub(crate) async fn verify(ui: &mut Ui, helper: &CommandHelper) -> Result<(), CommandError> {
    let ws = helper.workspace_helper(ui).await?;
    let wc_id = ws
        .get_wc_commit_id()
        .ok_or_else(|| cmd_err("no working-copy commit"))?
        .clone();
    let commit = ws
        .repo()
        .store()
        .get_commit_async(&wc_id)
        .await
        .map_err(cmd_err)?;
    let tree = commit.tree();
    let root = ws.workspace_root().to_owned();
    if !tree.tree_ids().is_resolved() {
        writeln!(ui.stdout(), "VERIFY-SKIP conflicted working-copy tree")?;
        return Ok(());
    }
    let want = tree.tree_ids().first().hex();
    let t = std::time::Instant::now();
    let repo_path = helper
        .workspace_loader()
        .map(|l| l.repo_path().to_owned())
        .unwrap_or_default();
    let ctl = crate::daemon(&repo_path).map_err(cmd_err)?;
    let base = ctl.dirty(&[], None).map_err(cmd_err)?.base_tree;
    let base = jj_lib::backend::TreeId::try_from_hex(&base)
        .ok_or_else(|| cmd_err("the daemon names no base tree"))?;
    let base = jj_lib::merged_tree::MergedTree::resolved(ws.repo().store().clone(), base);
    let known = known(&tree, &base).await?;
    let got = hash_mount_dir(&root, "", &known)
        .map_err(cmd_err)?
        .unwrap_or_else(|| gix::ObjectId::empty_tree(gix::hash::Kind::Sha1))
        .to_string();
    if got == want {
        writeln!(ui.stdout(), "VERIFY-OK tree={want} walk={:?}", t.elapsed())?;
        Ok(())
    } else {
        writeln!(ui.stdout(), "VERIFY-FAIL mount={got} tree={want}")?;
        for d in describe_mismatch(&tree, &root, &known).await {
            writeln!(ui.stdout(), "  {d}")?;
        }
        Err(cmd_err("mount does not match the working-copy tree"))
    }
}
