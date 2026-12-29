//! What a commit may show: a conflict that fits its tree, and no nested directory of a version control tool.

mod common;

use std::collections::BTreeMap;

use common::{Fixture, put, write_tree};
use futures::executor::block_on;
use gix::objs::Kind;
use jj_lib::backend::{Backend as _, CommitId, TreeId};
use jj_lib::merge::Merge;
use jj_lib::object_id::ObjectId as _;
use motte_jj::ctl::hash_object;

/// Stores a commit of the tree `line` with the header jj:trees of `sides`, and returns the tree that the backend reads.
fn read_root(f: &Fixture, line: &TreeId, sides: &[TreeId]) -> Merge<TreeId> {
    let header: Vec<String> = sides.iter().map(|id| id.hex()).collect();
    let text = format!(
        "tree {}\nauthor t <t@example.com> 1700000000 +0000\ncommitter t <t@example.com> 1700000000 +0000\njj:trees {}\n\nc\n",
        line.hex(),
        header.join(" ")
    );
    let id = CommitId::try_from_hex(put(&f.daemon, "commit", text.as_bytes())).unwrap();
    block_on(f.backend.read_commit(&id)).unwrap().root_tree
}

#[test]
fn a_commit_is_read_as_a_conflict_only_when_its_tree_shows_that_conflict() {
    let f = Fixture::new();
    let side =
        |body: &str| f.tree(&[("a", body), ("d/b", "b\n"), ("JJ-CONFLICT-README", "x")].into());
    let sides = [side("0\n"), side("1\n"), side("2\n")];
    let conflict = Merge::from_vec(sides.to_vec());
    let dir = |i: usize| {
        let mut files: BTreeMap<String, String> = BTreeMap::new();
        for (name, body) in [
            ("a", format!("{i}\n")),
            ("d/b", "b\n".into()),
            ("JJ-CONFLICT-README", "x".into()),
        ] {
            files.insert(name.into(), body);
        }
        files
    };
    let line = |parts: &[(&str, usize)], plain: &[(&str, &str)]| {
        let mut files: BTreeMap<String, String> = plain
            .iter()
            .map(|(n, b)| ((*n).into(), (*b).into()))
            .collect();
        for (name, i) in parts {
            files.extend(dir(*i).into_iter().map(|(n, b)| (format!("{name}/{n}"), b)));
        }
        f.tree(
            &files
                .iter()
                .map(|(n, b)| (n.as_str(), b.as_str()))
                .collect(),
        )
    };
    let dirs = [
        (".jjconflict-side-0", 0),
        (".jjconflict-base-0", 1),
        (".jjconflict-side-1", 2),
    ];
    let first = [
        ("a", "0\n"),
        ("d/b", "b\n"),
        ("JJ-CONFLICT-README", "how to read this"),
    ];
    for (what, tree) in [
        ("the tree of jj", line(&dirs, &first)),
        (
            "the tree of an earlier jj",
            line(&dirs, &[("README", "how to read this")]),
        ),
        ("the tree of the first jj with the header", line(&dirs, &[])),
    ] {
        assert_eq!(read_root(&f, &tree, &sides), conflict, "{what}");
    }
    let mut other = dirs;
    other[2].1 = 1;
    for (what, tree) in [
        ("a plain tree", sides[0].clone()),
        ("another side", line(&other, &first)),
        ("a readme that is a directory", {
            let mut more = first.to_vec();
            more[2] = ("JJ-CONFLICT-README/x", "x");
            line(&dirs, &more)
        }),
        ("a side less", line(&dirs[..2], &first)),
        ("another file", line(&dirs, &[("a", "9\n"), ("d/b", "b\n")])),
        ("a file more", line(&dirs, &[("README", "x"), ("z", "z\n")])),
    ] {
        assert_eq!(
            read_root(&f, &tree, &sides),
            Merge::resolved(tree.clone()),
            "{what}"
        );
    }
}

#[test]
fn a_header_that_names_an_absent_tree_is_read_from_the_tree_line() {
    let f = Fixture::new();
    let line = f.tree(&[("a", "0\n")].into());
    let sides = ["11", "22", "33"].map(|b| TreeId::try_from_hex(b.repeat(20)).unwrap());
    assert_eq!(read_root(&f, &line, &sides), Merge::resolved(line.clone()));
}

#[test]
fn a_conflict_that_the_backend_writes_is_read_back() {
    let f = Fixture::new();
    let sides: Vec<TreeId> = ["0", "1", "2"]
        .iter()
        .map(|b| f.tree(&[("a", *b), (".jjconflictx", *b)].into()))
        .collect();
    let id = CommitId::try_from_hex(f.commit(sides[0].clone(), 1)).unwrap();
    let mut commit = block_on(f.backend.read_commit(&id)).unwrap();
    commit.root_tree = Merge::from_vec(sides);
    let (id, _) = block_on(f.backend.write_commit(commit.clone(), None)).unwrap();
    f.backend.object_store().flush_deferred().unwrap();
    let raw = f
        .backend
        .object_store()
        .get(&gix::ObjectId::try_from(id.as_bytes()).unwrap())
        .unwrap();
    assert_eq!(raw.0, Kind::Commit);
    let cold = tempfile::tempdir().unwrap();
    let backend =
        motte_jj::backend::NativeBackend::new(f.backend.object_store().clone(), cold.path(), true)
            .unwrap();
    assert_eq!(
        block_on(backend.read_commit(&id)).unwrap().root_tree,
        commit.root_tree
    );
}

fn set(f: &Fixture, paths: &[(&str, &str)]) {
    f.daemon.state.lock().unwrap().entries = paths
        .iter()
        .map(|(p, kind)| serde_json::json!({"path": p, "kind": kind}))
        .collect();
}

fn list(f: &Fixture, mount: &std::path::Path, args: &[&str]) -> String {
    let text = f.jj(mount, args);
    let lines = text.lines().filter(|l| !l.contains("op heads"));
    lines.map(|l| format!("{l}\n")).collect()
}

#[test]
fn a_snapshot_leaves_out_a_nested_control_directory_and_names_it_once() {
    let f = Fixture::new();
    let ws = f.workspace(&[("a", "a\n"), ("old/.git/config", "0\n")].into(), &[]);
    let files: BTreeMap<&str, &str> = [
        ("sub/.git/config", "c\n"),
        ("sub/.git/HEAD", "h\n"),
        ("sub/src", "s\n"),
        ("old/.git/config", "1\n"),
        ("deps/x/.git/config", "c\n"),
        ("sub/own/.jj/x", "x\n"),
        (".gitignore", "deps\n.jj/\n"),
    ]
    .into();
    write_tree(&ws.mount, &files);
    let set = |paths: &[(&str, &str)]| set(&f, paths);
    let written: Vec<(&str, &str)> = files.keys().map(|p| (*p, "file")).collect();
    set(&written);
    let list = |args: &[&str]| list(&f, &ws.mount, args);
    let first = list(&["st"]);
    assert!(
        first.contains("sub/src") && !first.contains("config\n"),
        "{first}"
    );
    assert!(
        first.contains("leaves out \"old/.git\" and 1 more"),
        "{first}"
    );
    assert!(!list(&["st"]).contains("leaves out"));
    assert_eq!(list(&["file", "show", "old/.git/config"]), "0\n");
    let names = list(&["file", "list"]);
    assert_eq!(names, ".gitignore\na\nold/.git/config\nsub/src\n");

    std::fs::remove_dir_all(ws.mount.join("deps")).unwrap();
    let verify = list(&["motte", "verify"]);
    assert!(verify.contains("VERIFY-OK"), "{verify}");
    f.daemon.state.lock().unwrap().changes = ["sub/.git/config", "old/.git/config"]
        .map(|p| serde_json::json!({"path": p, "status": "added", "new_sha": "11".repeat(20), "new_mode": 0o100644, "size": 2}))
        .to_vec();
    let env = [("HARNESS_CHANGES_SCOPE", "uncommitted")];
    let base = |text: &str| -> String {
        let tree = f.tree(&[("a", "a\n"), ("old/.git/config", text)].into());
        let mut state = f.daemon.state.lock().unwrap();
        state.changes[1]["old_sha"] = hash_object(Kind::Blob, text.as_bytes()).to_string().into();
        state.changes[1]["old_mode"] = 0o100644.into();
        std::mem::replace(&mut state.base_tree, tree.hex())
    };
    // The daemon compares with its base, and the snapshot keeps what the working-copy commit has.
    let first_base = base("0\n");
    for text in ["0\n", "base\n"] {
        base(text);
        let shown = f.jj_env(&ws.mount, &["motte", "changes", "--json"], &env);
        assert!(!shown.contains(".git"), "{text}: {shown}");
    }
    f.daemon.state.lock().unwrap().base_tree = first_base;

    // One file of the directory is gone, or another tool put the parent in place again: the entry stays.
    for (path, kind, opaque) in [("old/.git/config", "deleted", false), ("old", "dir", true)] {
        set(&written);
        let entry = serde_json::json!({"path": path, "kind": kind, "opaque": opaque});
        let mut state = f.daemon.state.lock().unwrap();
        state.entries.retain(|e| e["path"] != path);
        state.entries.push(entry);
        drop(state);
        let names = list(&["file", "list"]);
        assert!(
            names.contains("old/.git/config\n"),
            "{path} {kind}: {names}"
        );
    }
}

#[test]
fn an_entry_below_a_control_name_goes_when_the_mount_has_no_such_name() {
    let f = Fixture::new();
    let ws = f.workspace(&[("a", "a\n"), ("old/.git/config", "0\n")].into(), &[]);
    let old = ws.mount.join("old");
    std::fs::remove_dir_all(old.join(".git")).unwrap();
    std::fs::write(old.join(".git"), "gitdir: ../x\n").unwrap();
    set(&f, &[("old/.git", "file"), ("old/.git/config", "deleted")]);
    assert!(list(&f, &ws.mount, &["file", "list"]).starts_with("a\nold/.git/config\n"));

    std::fs::remove_dir_all(&old).unwrap();
    std::fs::create_dir_all(ws.mount.join("elsewhere/.git")).unwrap();
    std::os::unix::fs::symlink("elsewhere", &old).unwrap();
    set(&f, &[("old", "deleted")]);
    assert_eq!(list(&f, &ws.mount, &["file", "list"]), "a\n");
}

/// The mount of a daemon does not show the control names of its base.
#[test]
fn an_entry_below_a_control_name_that_the_base_has_stays() {
    let f = Fixture::new();
    let ws = f.workspace(&[("a", "a\n"), ("old/.git/config", "0\n")].into(), &[]);
    std::fs::remove_dir_all(ws.mount.join("old/.git")).unwrap();
    let tree = |text| f.tree(&[("a", "a\n"), ("old/.git/config", text)].into());
    let target = f.commit(tree("1\n"), 7);
    let shown = |base: &str| {
        let env = [
            ("HARNESS_CHANGES_SCOPE", "uncommitted"),
            ("HARNESS_CHANGES_BASE", base),
        ];
        f.jj_env(&ws.mount, &["motte", "changes", "--json"], &env)
    };
    for text in ["0\n", "1\n", "2\n"] {
        f.daemon.state.lock().unwrap().base_tree = tree(text).hex();
        assert!(
            !shown(&ws.commit).contains(".git"),
            "{text}: {}",
            shown(&ws.commit)
        );
        assert!(
            shown(&target).contains("-1\\n+0\\n"),
            "{text}: {}",
            shown(&target)
        );
        let show = ["file", "show", "old/.git/config"];
        assert_eq!(list(&f, &ws.mount, &show), "0\n", "{text}");
        let verify = list(&f, &ws.mount, &["motte", "verify"]);
        assert!(verify.contains("VERIFY-OK"), "{text}: {verify}");
    }
}

#[test]
fn an_entry_below_a_control_name_that_the_base_lacks_goes_with_its_directory() {
    let f = Fixture::new();
    let ws = f.workspace(&[("a", "a\n"), ("sub/.git/config", "0\n")].into(), &[]);
    f.daemon.state.lock().unwrap().base_tree = f.tree(&[("a", "a\n")].into()).hex();
    let env = [("HARNESS_CHANGES_SCOPE", "uncommitted")];
    let shown = || f.jj_env(&ws.mount, &["motte", "changes", "--json"], &env);
    set(&f, &[("sub/.git/config", "file")]);
    assert!(!shown().contains(".git"), "{}", shown());
    assert!(list(&f, &ws.mount, &["file", "list"]).contains("sub/.git/config\n"));

    std::fs::remove_dir_all(ws.mount.join("sub")).unwrap();
    set(&f, &[]);
    assert!(shown().contains("\"deleted\""), "{}", shown());
    assert_eq!(list(&f, &ws.mount, &["file", "list"]), "a\n");
}
