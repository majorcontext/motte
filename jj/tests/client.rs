//! The control client against the fake daemon: error codes, the daemon that sends none, lost
//! answers and size limits. Each test names the failure it catches.

mod common;

use common::FakeDaemon;
use gix::objs::Kind;
use motte_jj::ctl::{Code, CtlClient, MAX_OBJECT_BYTES, ObjectStore, RefSwap, StoreError};
use motte_jj::stores::mirror_noting;

fn head(c: char) -> String {
    c.to_string().repeat(40)
}

#[test]
fn an_error_maps_to_the_same_code_whether_or_not_the_daemon_sends_one() {
    for codeless in [false, true] {
        let d = FakeDaemon::full();
        d.state.lock().unwrap().codeless = codeless;
        let c = CtlClient::new(d.path());
        let absent = gix::ObjectId::from_hex(b"1111111111111111111111111111111111111111").unwrap();
        assert!(
            matches!(c.get(&absent), Err(StoreError::NotFound(_))),
            "codeless={codeless}"
        );
        assert!(c.get_ref("heads/none").unwrap_err().is(&Code::NotFound));
        c.swap_ref("heads/main", 0, &head('a'), false).unwrap();
        let moved = c.swap_ref("heads/main", 7, &head('b'), false).unwrap();
        assert!(
            matches!(moved, RefSwap::Conflict(Some(_))),
            "codeless={codeless}"
        );
        let swap = c.opheads(Some((9, &["a1".to_owned()]))).unwrap_err();
        assert!(
            swap.is(&Code::GenerationConflict),
            "codeless={codeless}: {swap}"
        );
        d.state
            .lock()
            .unwrap()
            .unsupported
            .insert("workspace".into());
        assert!(
            !c.set_workspace("a1", &head('a'), 1).unwrap(),
            "codeless={codeless}"
        );
        d.state
            .lock()
            .unwrap()
            .failing
            .insert("swapref".into(), "vcs_claim_lost".into());
        let lost = c.swap_ref("heads/x", 0, &head('a'), false).unwrap_err();
        assert!(lost.is(&Code::ClaimLost), "codeless={codeless}: {lost}");
    }
}

#[test]
fn a_line_that_is_too_long_is_answered_once_and_never_sent_again() {
    let d = FakeDaemon::full();
    d.state.lock().unwrap().max_line = 1000;
    let c = CtlClient::new(d.path());
    let err = c.put(Kind::Blob, &[b'x'; 2000]).unwrap_err();
    assert!(err.is(&Code::LineTooLong), "{err}");
    assert_eq!(d.state.lock().unwrap().lines, 1, "the request was resent");
}

#[test]
fn a_lost_answer_of_an_idempotent_request_is_resent_once() {
    let d = FakeDaemon::full();
    d.state.lock().unwrap().lose_answer_of = Some("put".into());
    let c = CtlClient::new(d.path());
    c.put(Kind::Blob, b"x").unwrap();
    assert_eq!(d.state.lock().unwrap().lines, 2);
}

#[test]
fn only_the_start_of_command_op_heads_read_accepts_a_cached_answer() {
    let d = FakeDaemon::full();
    let c = CtlClient::new(d.path());
    let cached = || d.state.lock().unwrap().cached_reads;
    c.opheads(None).unwrap();
    assert_eq!(cached(), 0);
    c.opheads_cached().unwrap();
    assert_eq!(cached(), 1);
    d.state.lock().unwrap().lose_answer_of = Some("opheads".into());
    c.opheads(Some((0, &["a1".to_owned()]))).unwrap();
    assert_eq!(
        cached(),
        1,
        "the read that judges a lost answer reads the store"
    );
}

#[test]
fn a_lost_op_heads_swap_is_read_back_when_it_landed_and_sent_again_when_it_did_not() {
    for landed in [true, false] {
        let d = FakeDaemon::full();
        {
            let mut st = d.state.lock().unwrap();
            if landed {
                st.lose_answer_of = Some("opheads".into());
            } else {
                st.drop_request_of = Some("opheads".into());
            }
        }
        let c = CtlClient::new(d.path());
        let got = c.opheads(Some((0, &["a1".to_owned()]))).unwrap();
        assert_eq!(got, (1, vec!["a1".to_owned()]), "landed={landed}");
        let st = d.state.lock().unwrap();
        assert_eq!(
            st.opheads,
            Some((1, vec!["a1".to_owned()])),
            "a swap ran twice or not at all"
        );
    }
}

#[test]
fn a_lost_ref_swap_is_judged_by_a_read_and_never_replayed() {
    let d = FakeDaemon::full();
    let c = CtlClient::new(d.path());
    c.swap_ref("heads/main", 0, &head('a'), false).unwrap();
    d.state.lock().unwrap().lose_answer_of = Some("swapref".into());
    let moved = c.swap_ref("heads/main", 1, &head('b'), false).unwrap();
    assert!(
        matches!(moved, RefSwap::Swapped(Some(ref r)) if r.commit == head('b') && r.generation == 2)
    );
    d.state.lock().unwrap().lose_answer_of = Some("swapref".into());
    assert_eq!(
        c.swap_ref("heads/main", 2, "", true).unwrap(),
        RefSwap::Swapped(None)
    );
    d.state.lock().unwrap().drop_request_of = Some("swapref".into());
    let created = c.swap_ref("heads/new", 0, &head('c'), false).unwrap();
    assert!(matches!(created, RefSwap::Swapped(Some(_))));
    assert_eq!(d.ops("swapref"), 4, "a landed swap was sent twice");
}

#[test]
fn an_object_over_16_mib_is_refused_before_it_is_sent() {
    let d = FakeDaemon::full();
    let c = CtlClient::new(d.path());
    let err = c
        .put(Kind::Blob, &vec![b'x'; MAX_OBJECT_BYTES as usize + 1])
        .unwrap_err();
    assert!(err.to_string().contains("16 MiB"), "{err}");
    assert_eq!(d.state.lock().unwrap().lines, 0, "the object was sent");
}

/// Catches a prefetch of the op log that holds every body it reads: views can be large, and a
/// restore of a long op log would hold them all before it writes any. The bodies past the budget
/// are left to the walk.
#[test]
fn an_op_prefetch_keeps_no_more_than_its_byte_budget() {
    let d = FakeDaemon::full();
    let ops: Vec<(String, String)> = (0..3).map(|i| (format!("a{i}"), format!("b{i}"))).collect();
    {
        let mut st = d.state.lock().unwrap();
        for (op, view) in &ops {
            st.op_objects
                .insert(("operations".into(), op.clone()), vec![0; 100]);
            st.op_objects
                .insert(("views".into(), view.clone()), vec![0; 1000]);
        }
    }
    let ctl = CtlClient::new(d.path());
    let got = motte_jj::stores::prefetch_ops(&ctl, &ops, 4, 2500, None);
    let bytes: usize = got.values().map(Vec::len).sum();
    assert!(bytes <= 2500, "kept {bytes} bytes");
    assert_eq!(
        got.keys().filter(|(kind, _)| *kind == "operations").count(),
        3,
        "{:?}",
        got.keys()
    );
    let all = motte_jj::stores::prefetch_ops(&ctl, &ops, 4, usize::MAX, None);
    assert_eq!(all.len(), 6);
}

/// Catches a speculative prefetch that waits for ever, or for each object in turn, for answers
/// that never come: the command that runs it needs none of them.
#[test]
fn a_speculative_prefetch_ends_soon_after_its_deadline_when_the_daemon_does_not_answer() {
    common::ensure_context();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sock");
    let listener = std::os::unix::net::UnixListener::bind(&path).unwrap();
    let c = CtlClient::speculative(&path, std::time::Duration::from_millis(50));
    let ops: Vec<_> = (0..200)
        .map(|i| (format!("{i:02x}"), format!("{i:02x}")))
        .collect();
    let start = std::time::Instant::now();
    let deadline = start + std::time::Duration::from_millis(100);
    let got = motte_jj::stores::prefetch_ops(&c, &ops, 1, usize::MAX, Some(deadline));
    assert!(
        got.is_empty() && start.elapsed().as_secs() < 2,
        "{:?}",
        start.elapsed()
    );
    drop(listener);
}

#[test]
fn a_lost_swap_answer_whose_read_back_fails_stays_an_uncertain_swap() {
    let d = FakeDaemon::full();
    {
        let mut st = d.state.lock().unwrap();
        st.lose_answer_of = Some("opheads".into());
        st.failing.insert("opheads".into(), "vcs_claim_lost".into());
    }
    let err = CtlClient::new(d.path())
        .opheads(Some((0, &["a1".to_owned()])))
        .unwrap_err();
    assert!(matches!(err, StoreError::AnswerLost { .. }), "{err}");
}

fn scripted(
    answer: fn(Option<i64>, u32) -> Option<&'static str>,
) -> (tempfile::TempDir, std::path::PathBuf) {
    use std::io::{BufRead, BufReader, Write};
    use std::os::unix::net::UnixListener;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ctl.sock");
    let listener = UnixListener::bind(&path).unwrap();
    let calls = std::sync::Arc::new(std::sync::atomic::AtomicU32::new(0));
    std::thread::spawn(move || {
        for conn in listener.incoming() {
            let (conn, calls) = (conn.unwrap(), calls.clone());
            std::thread::spawn(move || {
                let mut out = conn.try_clone().unwrap();
                for line in BufReader::new(conn).lines() {
                    let rq: serde_json::Value = serde_json::from_str(&line.unwrap()).unwrap();
                    let n = calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    match answer(rq["expect"].as_i64(), n) {
                        Some(text) => writeln!(out, "{text}").unwrap(),
                        None => return,
                    }
                }
            });
        }
    });
    (dir, path)
}

fn swap_flag(path: std::path::PathBuf) -> (StoreError, bool) {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::{Duration, Instant};
    let sent = AtomicBool::new(false);
    let err = mirror_noting(
        &CtlClient::new(path),
        (0, vec![]),
        &[],
        &["a".to_owned()],
        Instant::now() + Duration::from_secs(10),
        &sent,
    )
    .unwrap_err();
    (err, sent.load(Ordering::SeqCst))
}

const CLAIM_LOST: &str = r#"{"err":"refused","code":"vcs_claim_lost"}"#;

#[test]
fn a_refusal_after_a_lost_swap_answer_leaves_the_swap_uncertain_however_the_loss_resolves() {
    common::ensure_context();
    let (_d, path) = scripted(|expect, _| match expect {
        Some(0) => None,
        None => Some(r#"{"gen":1,"heads":["b","c"]}"#),
        Some(_) => Some(CLAIM_LOST),
    });
    let (err, sent) = swap_flag(path);
    assert!(
        err.is(&Code::ClaimLost) && sent,
        "covered by another writer: {err}, sent={sent}"
    );
    let (_d, path) = scripted(|expect, n| match (expect, n) {
        (Some(0), 0) => None,
        (None, _) => Some(r#"{"gen":0,"heads":[]}"#),
        _ => Some(CLAIM_LOST),
    });
    let (err, sent) = swap_flag(path);
    assert!(
        matches!(err, StoreError::AnswerLost { .. }) && sent,
        "the first swap may still land: {err}, sent={sent}"
    );
}

#[test]
fn a_conflict_the_daemon_answered_proves_no_swap_when_nothing_else_is_in_doubt() {
    common::ensure_context();
    let (_d, path) = scripted(|expect, _| match expect {
        Some(0) => Some(r#"{"err":"moved","code":"vcs_generation_conflict"}"#),
        _ => Some(r#"{"err":"down","code":"vcs_claim_lost"}"#),
    });
    let (err, sent) = swap_flag(path);
    assert!(err.is(&Code::ClaimLost) && !sent, "{err}, sent={sent}");
}

/// Catches a daemon without `getbatch` that hands back a tree as a blob, or a blob over the limit
/// of the call.
#[test]
fn reads_one_by_one_keep_the_kind_and_the_size_limit_of_a_batch() {
    let d = FakeDaemon::full();
    d.state
        .lock()
        .unwrap()
        .unsupported
        .insert("getbatch".into());
    let c = CtlClient::new(d.path());
    let blob = c.put(Kind::Blob, b"0123456789").unwrap();
    let tree = c.put(Kind::Tree, b"").unwrap();
    assert_eq!(
        c.get_blobs(&[blob], 10).unwrap(),
        [Some(b"0123456789".to_vec())]
    );
    assert_eq!(c.get_blobs(&[blob], 9).unwrap(), [None]);
    assert!(c.get_blobs(&[tree], 10).is_err());
}

/// Catches a batch read that divides by its size limit: a limit of zero makes every blob large.
#[test]
fn a_batch_read_with_a_zero_limit_answers_every_blob_as_large() {
    let d = FakeDaemon::full();
    let c = CtlClient::new(d.path());
    let blob = c.put(Kind::Blob, b"x").unwrap();
    assert_eq!(c.get_many_blobs(&[blob], 0).unwrap(), [None]);
}

/// Catches a flush that takes its objects out of the deferred set before the daemon holds them, so
/// that a read of one of them, while the flush goes on in the background, finds nothing. The daemon
/// holds the answer of the flush until the test lets it go.
#[test]
fn an_object_that_a_flush_is_sending_stays_readable() {
    let d = FakeDaemon::full();
    d.state.lock().unwrap().hold_putbatch = true;
    let c = std::sync::Arc::new(CtlClient::new(d.path()));
    let id = c.put_deferred(Kind::Blob, b"in flight").unwrap();
    let flushing = {
        let c = c.clone();
        std::thread::spawn(move || c.flush_deferred().unwrap())
    };
    while d.ops("putbatch") == 0 {
        std::thread::yield_now();
    }
    d.state.lock().unwrap().objects.clear();
    assert_eq!(c.get(&id).unwrap().1, b"in flight");
    d.state.lock().unwrap().hold_putbatch = false;
    flushing.join().unwrap();
}

/// Catches a large object that makes the command wait for its upload, a read of one that finds
/// nothing while it goes up, and a flush that ends before it is stored.
#[test]
fn large_objects_go_up_at_the_same_time_and_a_flush_waits_for_them() {
    let d = FakeDaemon::full();
    let release = |d: &FakeDaemon| d.state.lock().unwrap().stall = None;
    d.state.lock().unwrap().stall = Some("put".into());
    d.state.lock().unwrap().stall_every = true;
    let c = std::sync::Arc::new(CtlClient::new(d.path()));
    let large = |byte: u8| vec![byte; 5 << 20];
    let writer = {
        let c = c.clone();
        std::thread::spawn(move || [1, 2].map(|b| c.put_deferred(Kind::Blob, &large(b)).unwrap()))
    };
    let together = d.wait_for_op("put", 2, std::time::Duration::from_secs(20));
    if !together {
        release(&d);
    }
    assert!(together, "the second object waited for the first");
    let ids = writer.join().unwrap();
    assert_eq!(c.get(&ids[0]).unwrap().1, large(1));
    let flushing = {
        let c = c.clone();
        std::thread::spawn(move || c.flush_deferred().unwrap())
    };
    assert!(!flushing.is_finished());
    release(&d);
    flushing.join().unwrap();
    let st = d.state.lock().unwrap();
    assert!(
        ids.iter()
            .all(|id| st.objects.contains_key(&id.to_string()))
    );
}

/// Catches a commit that the store holds before a blob of it, which a command that is killed
/// between the two would leave behind.
#[test]
fn a_commit_goes_up_after_the_large_objects_before_it() {
    let (small, large) = (b"names the blob".to_vec(), vec![3; 5 << 20]);
    for commit in [small, large] {
        let d = FakeDaemon::full();
        d.state.lock().unwrap().stall = Some("put".into());
        let c = std::sync::Arc::new(CtlClient::new(d.path()));
        c.put_deferred(Kind::Blob, &vec![1; 5 << 20]).unwrap();
        let writer = {
            let c = c.clone();
            std::thread::spawn(move || {
                c.put_deferred(Kind::Commit, &commit).unwrap();
                c.put_deferred(Kind::Blob, &vec![2; 4 << 20]).unwrap();
            })
        };
        let early =
            d.wait_for_op("putbatch", 1, std::time::Duration::from_millis(200)) || d.ops("put") > 1;
        d.state.lock().unwrap().stall = None;
        writer.join().unwrap();
        assert!(!early, "the commit did not wait for the blob");
        c.flush_deferred().unwrap();
    }
}

/// Catches a command that goes on to write an operation after the upload of a large object failed:
/// the object is gone, so each later flush of the command must fail too.
#[test]
fn a_failed_upload_of_a_large_object_fails_every_later_flush() {
    let d = FakeDaemon::full();
    let refuse = ("put".to_owned(), "internal".to_owned());
    d.state.lock().unwrap().failing.extend([refuse]);
    let c = CtlClient::new(d.path());
    let _ = c.put_deferred(Kind::Blob, &vec![1; 5 << 20]);
    assert!(c.flush_deferred().is_err());
    d.state.lock().unwrap().failing.clear();
    assert!(c.flush_deferred().is_err());
}

/// Catches a wait for the flushes that forgets a flush when a caller gives up waiting: the end of
/// the command must still wait for it, and a flush that failed must fail that wait.
#[test]
fn a_flush_in_the_background_stays_visible_to_every_waiter() {
    use std::time::Duration;
    let d = FakeDaemon::full();
    let ctx = motte_jj::context::current();
    d.state.lock().unwrap().hold_putbatch = true;
    let c = CtlClient::new(d.path());
    c.put_deferred(Kind::Blob, b"in flight").unwrap();
    motte_jj::ctl::flush_in_background(&ctx, d.path().to_owned());
    while d.ops("putbatch") == 0 {
        std::thread::yield_now();
    }
    for _ in 0..2 {
        assert!(motte_jj::ctl::join_background(&ctx, Duration::from_millis(50)).is_err());
    }
    d.state.lock().unwrap().hold_putbatch = false;
    motte_jj::ctl::join_background(&ctx, Duration::from_secs(10)).unwrap();
    c.put_deferred(Kind::Blob, b"refused").unwrap();
    d.state
        .lock()
        .unwrap()
        .failing
        .insert("putbatch".into(), "internal".into());
    motte_jj::ctl::flush_in_background(&ctx, d.path().to_owned());
    assert!(motte_jj::ctl::join_background(&ctx, Duration::from_secs(10)).is_err());
}

/// Catches a small commit that is sent again after a lost answer: the first try may have swapped,
/// and a second failure would report a bare `Io` that a caller reads as "nothing was sent".
#[test]
fn a_lost_small_commit_answer_is_not_resent_and_may_have_taken_effect() {
    let d = FakeDaemon::full();
    d.state.lock().unwrap().lose_answer_of = Some("commitsmall".into());
    let c = CtlClient::new(d.path());
    let ops = [("operations", head('a'), b"op".to_vec())];
    let err = c.commit_small("c1", 0, &[head('a')], &ops).unwrap_err();
    assert!(matches!(err, StoreError::AnswerLost { .. }), "{err}");
    assert_eq!(d.state.lock().unwrap().lines, 1, "the request was resent");
}
