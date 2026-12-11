//! A damaged file of the local op store, as a crash after a rename without a sync leaves it, is
//! never served. Each test names the failure it catches.

mod common;

use std::collections::BTreeMap;
use std::path::PathBuf;

use common::{FakeDaemon, Fixture, Workspace};

fn files() -> BTreeMap<&'static str, &'static str> {
    [("a", "1"), ("b", "2")].into()
}

type Saved = Vec<(PathBuf, Vec<u8>)>;

fn objects(ws: &Workspace) -> Saved {
    ["operations", "views"]
        .iter()
        .flat_map(|kind| {
            let dir = ws.jj_root.join(".jj/repo/op_store").join(kind);
            std::fs::read_dir(dir).unwrap().map(|e| e.unwrap().path())
        })
        .map(|p| {
            let data = std::fs::read(&p).unwrap();
            (p, data)
        })
        .collect()
}

fn damaged(f: &Fixture) -> (Workspace, Saved) {
    let ws = f.workspace(&files(), &[]);
    f.jj(&ws.mount, &["new"]);
    f.jj(&ws.mount, &["motte", "flush"]);
    let saved = objects(&ws);
    (ws, saved)
}

const OP_LOG: [&str; 4] = ["op", "log", "--no-graph", "--op-diff"];

fn log(f: &Fixture, ws: &Workspace) -> (bool, String) {
    f.jj_try(&ws.mount, &OP_LOG, &[])
}

/// Catches a read that serves a view or an operation whose file is empty, cut short or changed: an
/// empty file decodes, so only its hash tells.
#[test]
fn a_damaged_file_is_replaced_by_the_copy_of_the_daemon() {
    type Damage = fn(&[u8]) -> Vec<u8>;
    let kinds: [(&str, Damage); 3] = [
        ("empty", |_| Vec::new()),
        ("cut", |d| d[..d.len() / 2].to_vec()),
        ("changed", |d| {
            let mut d = d.to_vec();
            let at = d.len() / 2;
            d[at] ^= 1;
            d
        }),
    ];
    for (name, damage) in kinds {
        let f = Fixture::with(FakeDaemon::full());
        let (ws, saved) = damaged(&f);
        let (ok, before) = log(&f, &ws);
        assert!(ok, "{before}");
        for (path, data) in &saved {
            std::fs::write(path, damage(data)).unwrap();
        }
        let (ok, after) = log(&f, &ws);
        assert!(ok, "{name}: {after}");
        assert!(after.contains("new empty commit"), "{name}: {after}");
        assert!(objects(&ws) == saved, "{name}: a file was not replaced");
    }
}

/// Catches a recovery that deletes the only copy: an object that the daemon lacks is not repaired,
/// the command fails, and the file stays for a person to look at.
#[test]
fn a_damaged_file_that_the_daemon_lacks_fails_the_command_and_stays() {
    let f = Fixture::with(FakeDaemon::full());
    let (ws, saved) = damaged(&f);
    f.daemon.state.lock().unwrap().op_objects.clear();
    let path = saved
        .iter()
        .map(|(p, _)| p)
        .find(|p| p.parent().unwrap().ends_with("views"))
        .unwrap();
    std::fs::write(path, b"").unwrap();
    let (ok, out) = log(&f, &ws);
    assert!(!ok, "{out}");
    assert_eq!(std::fs::read(path).unwrap(), b"", "{out}");
}

/// Catches a repair that refuses the daemon's copy of an operation from before the root operation:
/// its file has no parent, so its ID is the hash of the struct without the root parent that a read
/// adds.
#[test]
fn a_damaged_operation_with_no_parent_on_disk_is_replaced_by_the_copy_of_the_daemon() {
    use jj_lib::object_id::ObjectId as _;
    use jj_lib::op_store::{OperationId, RootOperationData};
    let named = OperationId::new(vec![7; 64]);
    let f = Fixture::with(FakeDaemon::full());
    let (ws, saved) = damaged(&f);
    let parent = [&[18u8, 64][..], &[0u8; 64]].concat();
    let (_, with_root) = saved
        .iter()
        .find(|(_, d)| d.windows(66).any(|w| w == parent))
        .unwrap();
    let at = with_root.windows(66).position(|w| w == parent).unwrap();
    let bare = [&with_root[..at], &with_root[at + 66..]].concat();
    let scratch = tempfile::tempdir().unwrap();
    std::fs::create_dir(scratch.path().join("operations")).unwrap();
    std::fs::write(scratch.path().join("operations").join(named.hex()), &bare).unwrap();
    let store = jj_lib::simple_op_store::SimpleOpStore::load(
        scratch.path(),
        RootOperationData {
            root_commit_id: jj_lib::backend::CommitId::from_bytes(&[0; 20]),
        },
    );
    let op = pollster::block_on(jj_lib::op_store::OpStore::read_operation(&store, &named)).unwrap();
    let id = jj_lib::content_hash::blake2b_hash(&jj_lib::op_store::Operation {
        parents: vec![],
        ..op
    });
    let id = hex::encode(id);
    let path = ws.jj_root.join(".jj/repo/op_store/operations").join(&id);
    std::fs::write(&path, &bare).unwrap();
    f.daemon
        .state
        .lock()
        .unwrap()
        .op_objects
        .insert(("operations".into(), id.clone()), bare.clone());
    let show = |f: &Fixture| f.jj_try(&ws.mount, &["op", "show", &id, "--no-op-diff"], &[]);
    let (ok, out) = show(&f);
    assert!(ok, "{out}");
    std::fs::write(&path, b"").unwrap();
    let (ok, out) = show(&f);
    assert!(ok, "{out}");
    assert_eq!(std::fs::read(&path).unwrap(), bare);
}
