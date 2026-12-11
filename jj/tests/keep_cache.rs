use gix::objs::Kind;
use motte_jj::ctl::hash_object;
use motte_jj::keep::{self, Instance};

static SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn isolated() -> std::sync::MutexGuard<'static, ()> {
    let guard = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    keep::enable();
    keep::reset();
    guard
}

fn instance(name: &str) -> Instance {
    name.into()
}

fn blob(i: u32, len: usize) -> (gix::ObjectId, Vec<u8>) {
    let mut body = vec![7u8; len.max(4)];
    body[..4].copy_from_slice(&i.to_le_bytes());
    (hash_object(Kind::Blob, &body), body)
}

#[test]
fn the_cache_holds_its_byte_cap_and_drops_the_least_recently_used_first() {
    let _serial = isolated();
    let id = instance("bytes");
    let token = keep::observe(&id, 1);
    let mut ids = Vec::new();
    for i in 0..40u32 {
        let (oid, body) = blob(i, keep::OBJECT_BYTES_EACH);
        keep::keep_object(&id, token, oid, Kind::Blob, &body);
        keep::keep_object(&id, token, oid, Kind::Blob, &body);
        ids.push(oid);
        if i % 4 == 0 {
            assert!(keep::object(&id, &ids[0]).is_some());
        }
    }
    assert!(keep::counts().bytes <= keep::OBJECT_BYTES_CAP);
    assert!(
        keep::object(&id, &ids[0]).is_some(),
        "a read object is kept longest"
    );
    assert!(
        keep::object(&id, &ids[1]).is_none(),
        "the oldest unread entry went first"
    );
    assert!(keep::object(&id, &ids[39]).is_some());
}

#[test]
fn more_tiny_objects_than_the_entry_cap_leave_the_entry_cap_and_not_the_byte_cap_binding() {
    let _serial = isolated();
    let id = instance("tiny");
    let token = keep::observe(&id, 1);
    let total = keep::ENTRY_CAP as u32 + 500;
    let mut first = None;
    for i in 0..total {
        let (oid, body) = blob(i, 4);
        first.get_or_insert(oid);
        keep::keep_object(&id, token, oid, Kind::Blob, &body);
    }
    let (oid, _) = blob(total - 1, 4);
    assert!(keep::object(&id, &oid).is_some());
    assert!(keep::object(&id, &first.unwrap()).is_none());
    let c = keep::counts();
    assert_eq!(c.entries, keep::ENTRY_CAP, "{c:?}");
    assert!(
        c.bytes < keep::OBJECT_BYTES_CAP,
        "the byte cap was not what bound: {c:?}"
    );
}

#[test]
fn a_dropped_or_new_epoch_instance_serves_nothing_and_fences_a_read_that_began_before() {
    let _serial = isolated();
    let id = instance("fence");
    let (oid, body) = blob(1, 16);
    let old = keep::observe(&id, 1);
    keep::keep_object(&id, old, oid, Kind::Blob, &body);
    assert!(keep::object(&id, &oid).is_some());
    keep::observe(&id, 2);
    assert!(
        keep::object(&id, &oid).is_none(),
        "a new epoch ends the kept objects"
    );
    keep::keep_object(&id, old, oid, Kind::Blob, &body);
    assert!(
        keep::object(&id, &oid).is_none(),
        "a read that began under the old epoch inserts nothing"
    );
    let (other, other_body) = blob(2, 16);
    let fresh = keep::observe(&id, 2);
    keep::keep_object(&id, fresh, other, Kind::Blob, &other_body);
    keep::drop_instance(&id);
    keep::keep_object(&id, fresh, oid, Kind::Blob, &body);
    assert!(keep::object(&id, &other).is_none() && keep::object(&id, &oid).is_none());
    let empty = instance("never-seen");
    let before = keep::token_of(&empty);
    keep::drop_instance(&empty);
    assert_ne!(
        before,
        keep::token_of(&empty),
        "a drop fences even an instance with no entries"
    );
}

#[test]
fn one_instance_never_serves_the_objects_of_another() {
    let _serial = isolated();
    let (a, b) = (instance("a-inst"), instance("b-inst"));
    let (oid, body) = blob(9, 16);
    let token = keep::observe(&a, 1);
    keep::observe(&b, 1);
    keep::keep_object(&a, token, oid, Kind::Blob, &body);
    assert!(keep::object(&a, &oid).is_some());
    assert!(keep::object(&b, &oid).is_none());
}

#[test]
fn a_read_that_began_before_a_drop_cannot_place_its_reply_after_a_newer_fill() {
    let _serial = isolated();
    let id = instance("barrier");
    let (oid, body) = blob(7, 16);
    let old = keep::observe(&id, 1);
    keep::drop_instance(&id);
    let new = keep::token_of(&id);
    assert_ne!(old, new);
    keep::keep_object(&id, new, oid, Kind::Blob, &body);
    keep::keep_object(&id, old, oid, Kind::Blob, b"stale reply");
    assert_eq!(keep::object(&id, &oid).unwrap().1, body);
}

#[test]
fn an_older_observation_of_the_epoch_never_replaces_a_newer_one() {
    let _serial = isolated();
    let id = instance("epochs");
    let (oid, body) = blob(11, 16);
    let newer = keep::observe(&id, 5);
    keep::keep_object(&id, newer, oid, Kind::Blob, &body);
    assert_eq!(
        keep::observe(&id, 3),
        newer,
        "an older epoch changes nothing"
    );
    assert!(keep::object(&id, &oid).is_some());
    assert_ne!(keep::observe(&id, 6), newer);
    assert!(keep::object(&id, &oid).is_none());
}
