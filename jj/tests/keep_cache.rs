use gix::objs::Kind;
use motte_jj::ctl::hash_object;
use motte_jj::keep::{self, SockId};

fn sock(dir: &std::path::Path, name: &str) -> SockId {
    let path = dir.join(name);
    std::fs::write(&path, b"").unwrap();
    SockId::of(&path).unwrap()
}

#[test]
fn the_cache_holds_its_byte_and_entry_caps_and_drops_the_least_recently_used_first() {
    keep::enable();
    let dir = tempfile::tempdir().unwrap();
    let id = sock(dir.path(), "a");
    let token = keep::generation(&id);
    let big = vec![7u8; keep::OBJECT_BYTES_EACH];
    let mut ids = Vec::new();
    for i in 0..40u32 {
        let mut body = big.clone();
        body[..4].copy_from_slice(&i.to_le_bytes());
        let oid = hash_object(Kind::Blob, &body);
        keep::keep_object(id.clone(), token, oid, Kind::Blob, &body);
        keep::keep_object(id.clone(), token, oid, Kind::Blob, &body);
        ids.push(oid);
        if i % 4 == 0 {
            assert!(keep::object(&id, &ids[0]).is_some());
        }
    }
    let c = keep::counts();
    assert!(c.bytes <= keep::OBJECT_BYTES_CAP, "{c:?}");
    assert!(
        keep::object(&id, &ids[0]).is_some(),
        "a read object is kept longest"
    );
    assert!(
        keep::object(&id, &ids[1]).is_none(),
        "the oldest unread entry went first"
    );
    assert!(keep::object(&id, &ids[39]).is_some());
    keep::drop_sock(&id);
    assert!(keep::object(&id, &ids[39]).is_none());
    keep::keep_object(id.clone(), token, ids[39], Kind::Blob, b"late");
    assert!(
        keep::object(&id, &ids[39]).is_none(),
        "a read that began before the drop inserts nothing"
    );
}

#[test]
fn a_replaced_socket_file_retires_the_entries_of_the_old_one() {
    keep::enable();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("s");
    std::fs::write(&path, b"").unwrap();
    let old = SockId::of(&path).unwrap();
    let oid = hash_object(Kind::Blob, b"x");
    keep::keep_object(old.clone(), keep::generation(&old), oid, Kind::Blob, b"x");
    std::fs::remove_file(&path).unwrap();
    std::fs::write(&path, b"other").unwrap();
    let new = SockId::of(&path).unwrap();
    assert_ne!(old, new);
    keep::keep_who(new.clone(), keep::generation(&new), Some("w".into()));
    assert!(keep::object(&old, &oid).is_none());
}
