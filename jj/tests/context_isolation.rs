mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use common::FakeDaemon;
use gix::object::Kind;
use motte_jj::context;
use motte_jj::ctl::{CtlClient, ObjectStore, flush_all_deferred, socket_path};

#[test]
fn a_command_leaves_no_state_to_the_next_command_of_the_process() {
    let d = FakeDaemon::full();
    let ran = Arc::new(AtomicUsize::new(0));
    let (first, first_guard) = context::begin();
    first.quiet.store(true, Ordering::Relaxed);
    first.force_full.store(true, Ordering::Relaxed);
    first.last_snapshot[0].store(7, Ordering::Relaxed);
    let client = CtlClient::new(d.path());
    client.opheads(None).unwrap();
    assert!(client.last_opheads().is_some());
    let count = ran.clone();
    client
        .after_flush(move || {
            count.fetch_add(1, Ordering::SeqCst);
        })
        .unwrap();
    drop(first_guard);
    let (second, _guard) = context::begin();
    assert!(!second.quiet.load(Ordering::Relaxed));
    assert!(!second.force_full.load(Ordering::Relaxed));
    assert_eq!(second.last_snapshot[0].load(Ordering::Relaxed), 0);
    assert!(CtlClient::new(d.path()).last_opheads().is_none());
    flush_all_deferred(&second).unwrap();
    assert_eq!(
        ran.load(Ordering::SeqCst),
        0,
        "the first command's step ran in the second"
    );
    flush_all_deferred(&first).unwrap();
    assert_eq!(
        ran.load(Ordering::SeqCst),
        1,
        "the first command's step is its own"
    );
}

#[test]
fn a_worker_thread_without_the_handle_fails_loudly() {
    let (ctx, _guard) = context::begin();
    let outcome = std::thread::spawn(|| {
        assert!(context::try_current().is_none());
        std::panic::catch_unwind(|| context::current()).is_err()
            && std::panic::catch_unwind(|| CtlClient::new("/nonexistent/x")).is_err()
    })
    .join()
    .unwrap();
    assert!(
        outcome,
        "a thread with no context must panic, not fall back"
    );
    let seen = std::thread::spawn(context::bound_with(
        context::try_current(),
        context::try_current,
    ))
    .join()
    .unwrap();
    assert!(Arc::ptr_eq(&seen.unwrap(), &ctx));
}

#[test]
fn a_bound_worker_does_not_inherit_the_context_of_its_thread() {
    let (_ctx, _guard) = context::begin();
    let (other, _other_guard) = context::begin();
    let run = context::bound_with(None, || context::try_current().is_none());
    assert!(run());
    assert!(Arc::ptr_eq(&context::current(), &other));
}

#[test]
fn a_context_ends_with_its_guard() {
    {
        let (_ctx, _guard) = context::begin();
        assert!(context::try_current().is_some());
    }
    assert!(context::try_current().is_none());
}

#[test]
fn a_missing_context_is_an_error_from_require() {
    let err = std::thread::spawn(|| context::require().map(|_| ()).unwrap_err().to_string())
        .join()
        .unwrap();
    assert_eq!(err, "no command context on this thread");
}

#[test]
fn a_client_of_a_finished_command_refuses_writes_on_every_thread() {
    let d = FakeDaemon::full();
    let (ctx, guard) = context::begin();
    let kept = Arc::new(CtlClient::new(d.path()));
    ctx.finish().unwrap();
    let refused = |c: &CtlClient| {
        c.put_deferred(Kind::Blob, b"lost")
            .unwrap_err()
            .to_string()
            .contains("ended")
            && c.after_flush(|| {}).is_err()
    };
    assert!(refused(&kept), "the owner thread");
    let on_free_thread = kept.clone();
    assert!(
        std::thread::spawn(move || refused(&on_free_thread))
            .join()
            .unwrap()
    );
    drop(guard);
    let (_next, _next_guard) = context::begin();
    assert!(refused(&kept), "the next command");
    assert_eq!(d.ops("putbatch"), 0);
}

#[test]
fn a_flush_that_outlives_its_wait_marks_the_command_and_keeps_its_step() {
    use std::time::Duration;
    let d = FakeDaemon::full();
    d.state.lock().unwrap().hold_putbatch = true;
    let (ctx, _guard) = context::begin();
    let c = CtlClient::new(d.path());
    let ran = Arc::new(AtomicBool::new(false));
    let flag = ran.clone();
    c.put_deferred(Kind::Blob, b"in flight").unwrap();
    c.after_flush(move || flag.store(true, Ordering::SeqCst))
        .unwrap();
    motte_jj::ctl::flush_in_background(&ctx, d.path().to_owned());
    while d.ops("putbatch") == 0 {
        std::thread::yield_now();
    }
    assert!(motte_jj::ctl::join_background(&ctx, Duration::from_millis(50)).is_err());
    assert!(ctx.abandoned.load(Ordering::SeqCst));
    d.state.lock().unwrap().hold_putbatch = false;
    motte_jj::ctl::join_background(&ctx, Duration::from_secs(10)).unwrap();
    assert!(
        ran.load(Ordering::SeqCst),
        "a successful flush lost its step"
    );
}

/// Catches a command that never ends, and keeps a resident server, because an upload has no answer.
#[test]
fn a_command_ends_and_fails_while_the_upload_of_a_large_object_hangs() {
    let d = FakeDaemon::full();
    d.state.lock().unwrap().stall = Some("put".into());
    let (ctx, _guard) = context::begin();
    let c = CtlClient::new(d.path());
    c.put_deferred(Kind::Blob, &vec![1; 5 << 20]).unwrap();
    assert!(ctx.finish().is_err());
    assert!(ctx.abandoned.load(Ordering::SeqCst));
    d.state.lock().unwrap().stall = None;
}

/// Catches an upload without an answer that hides why another one failed: the command would report
/// a timeout and not the lost claim.
#[test]
fn an_upload_that_hangs_does_not_hide_the_failure_of_another() {
    let (lost, hung) = (FakeDaemon::full(), FakeDaemon::full());
    let refuse = ("put".to_owned(), "vcs_claim_lost".to_owned());
    lost.state.lock().unwrap().failing.extend([refuse]);
    hung.state.lock().unwrap().stall = Some("put".into());
    let (ctx, _guard) = context::begin();
    for d in [&lost, &hung] {
        let c = CtlClient::new(d.path());
        c.put_deferred(Kind::Blob, &vec![1; 5 << 20]).unwrap();
    }
    let failed = ctx.finish().unwrap_err().to_string();
    assert!(failed.contains("set to fail"), "{failed}");
    assert!(ctx.abandoned.load(Ordering::SeqCst));
    hung.state.lock().unwrap().stall = None;
}

/// Catches an upload without an answer that hides why a flush in the background failed.
#[test]
fn an_upload_that_hangs_does_not_hide_the_failure_of_a_flush() {
    let d = FakeDaemon::full();
    let refuse = ("putbatch".to_owned(), "vcs_claim_lost".to_owned());
    d.state.lock().unwrap().failing.extend([refuse]);
    d.state.lock().unwrap().stall = Some("put".into());
    let (ctx, _guard) = context::begin();
    let c = CtlClient::new(d.path());
    c.put_deferred(Kind::Blob, b"in flight").unwrap();
    motte_jj::ctl::flush_in_background(&ctx, d.path().to_owned());
    while d.ops("putbatch") == 0 {
        std::thread::yield_now();
    }
    c.put_deferred(Kind::Blob, &vec![1; 5 << 20]).unwrap();
    let failed = ctx.finish().unwrap_err().to_string();
    assert!(failed.contains("set to fail"), "{failed}");
    assert!(ctx.abandoned.load(Ordering::SeqCst));
    d.state.lock().unwrap().stall = None;
}

/// Catches a failed upload that hides a flush which still runs: a resident server would go on with
/// the thread of the ended command.
#[test]
fn a_failed_upload_does_not_hide_a_flush_that_outlives_the_command() {
    let d = FakeDaemon::full();
    d.state.lock().unwrap().stall = Some("putbatch".into());
    let refuse = ("put".to_owned(), "internal".to_owned());
    d.state.lock().unwrap().failing.extend([refuse]);
    let (ctx, _guard) = context::begin();
    let c = CtlClient::new(d.path());
    c.put_deferred(Kind::Blob, b"in flight").unwrap();
    motte_jj::ctl::flush_in_background(&ctx, d.path().to_owned());
    while d.ops("putbatch") == 0 {
        std::thread::yield_now();
    }
    c.put_deferred(Kind::Blob, &vec![1; 5 << 20]).unwrap();
    assert!(ctx.finish().is_err());
    assert!(ctx.abandoned.load(Ordering::SeqCst));
    d.state.lock().unwrap().stall = None;
}

/// Catches a flush that looks at the uploads before it has its turn: a step that was registered
/// after a large object, such as the save of the stamps, would run while the object goes up.
#[test]
fn a_flush_that_waited_for_its_turn_runs_no_step_before_the_upload_that_the_step_follows() {
    use std::time::Duration;
    let d = FakeDaemon::full();
    d.state.lock().unwrap().hold_putbatch = true;
    d.state.lock().unwrap().stall = Some("put".into());
    let (_ctx, _guard) = context::begin();
    let c = Arc::new(CtlClient::new(d.path()));
    c.put_deferred(Kind::Blob, b"first").unwrap();
    let flush = || {
        let c = c.clone();
        std::thread::spawn(move || c.flush_deferred().unwrap())
    };
    let first = flush();
    while d.ops("putbatch") == 0 {
        std::thread::yield_now();
    }
    let second = flush();
    std::thread::sleep(Duration::from_millis(50));
    c.put_deferred(Kind::Blob, &vec![1; 5 << 20]).unwrap();
    let (ran, seen) = std::sync::mpsc::channel();
    c.after_flush(move || ran.send(()).unwrap()).unwrap();
    d.state.lock().unwrap().hold_putbatch = false;
    first.join().unwrap();
    let early = seen.recv_timeout(Duration::from_millis(200)).is_ok();
    d.state.lock().unwrap().stall = None;
    second.join().unwrap();
    assert!(!early, "the step ran before the object was stored");
    seen.recv().unwrap();
}

#[test]
fn the_socket_of_a_context_resolves_on_a_thread_that_has_none() {
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("a.sock");
    let _listener = std::os::unix::net::UnixListener::bind(&sock).unwrap();
    std::fs::write(
        dir.path().join("ctl_sock"),
        sock.as_os_str().as_encoded_bytes(),
    )
    .unwrap();
    let (ctx, _guard) = context::begin();
    let store = dir.path().to_owned();
    let found = std::thread::spawn(move || motte_jj::ctl::socket_path(&ctx, &store))
        .join()
        .unwrap()
        .unwrap();
    assert_eq!(found, sock);
}

#[test]
fn a_kept_client_reads_on_a_thread_that_has_no_context() {
    let d = FakeDaemon::full();
    let (_ctx, _guard) = context::begin();
    let client = Arc::new(CtlClient::new(d.path()));
    let id = client.put(Kind::Blob, b"upstream callback").unwrap();
    let reader = client.clone();
    let got = std::thread::spawn(move || reader.get(&id).map(|(_, data)| data))
        .join()
        .unwrap()
        .unwrap();
    assert_eq!(got, b"upstream callback");
}

#[test]
fn the_socket_choice_of_one_command_is_not_the_next_commands() {
    let dir = tempfile::tempdir().unwrap();
    let (first, second) = (dir.path().join("a.sock"), dir.path().join("b.sock"));
    let _listeners = (
        std::os::unix::net::UnixListener::bind(&first).unwrap(),
        std::os::unix::net::UnixListener::bind(&second).unwrap(),
    );
    let file = dir.path().join("ctl_sock");
    std::fs::write(&file, first.as_os_str().as_encoded_bytes()).unwrap();
    {
        let (ctx, _guard) = context::begin();
        assert_eq!(socket_path(&ctx, dir.path()).unwrap(), first);
    }
    std::fs::write(&file, second.as_os_str().as_encoded_bytes()).unwrap();
    let (ctx, _guard) = context::begin();
    assert_eq!(socket_path(&ctx, dir.path()).unwrap(), second);
}

#[test]
fn a_client_of_a_closed_command_sends_no_request() {
    let d = FakeDaemon::full();
    let (ctx, guard) = context::begin();
    let kept = CtlClient::new(d.path());
    ctx.finish().unwrap();
    drop(guard);
    let (_next, _next_guard) = context::begin();
    assert!(kept.put(Kind::Blob, b"late").is_err());
    assert!(kept.swap_ref("main", 0, "c", false).is_err());
    assert_eq!(d.ops("put"), 0);
}

#[test]
fn a_retry_after_the_command_closed_sends_no_request() {
    let d = FakeDaemon::full();
    let (ctx, guard) = context::begin();
    let client = Arc::new(CtlClient::new(d.path()));
    let id = client.put(Kind::Blob, b"retried").unwrap();
    {
        let mut st = d.state.lock().unwrap();
        st.drop_request_of = Some("get".into());
        st.hold_drop = true;
    }
    let reader = client.clone();
    let reading = std::thread::spawn(move || reader.get(&id).map(|_| ()));
    while !d.state.lock().unwrap().drop_waiting {
        std::thread::yield_now();
    }
    ctx.finish().unwrap();
    drop(guard);
    d.state.lock().unwrap().hold_drop = false;
    let err = reading.join().unwrap().unwrap_err();
    assert!(err.to_string().contains("closed"), "{err}");
    assert_eq!(d.ops("get"), 0);
}

/// Catches a store that outlives its command: a backend built in one command must name that
/// command's state, never the state of the command that runs after it in the same process.
#[test]
fn a_store_built_in_a_command_belongs_to_that_command() {
    use motte_jj::backend::NativeBackend;
    let d = FakeDaemon::full();
    let dir = tempfile::tempdir().unwrap();
    let build = || {
        let store: Arc<dyn ObjectStore> = Arc::new(CtlClient::new(d.path()));
        NativeBackend::new(store, dir.path(), true).unwrap()
    };
    let (first, first_guard) = context::begin();
    let first_backend = build();
    assert!(Arc::ptr_eq(
        &first_backend.command_context().unwrap(),
        &first
    ));
    drop(first_guard);
    let (second, _guard) = context::begin();
    second.force_full.store(true, Ordering::Relaxed);
    let second_backend = build();
    assert!(Arc::ptr_eq(
        &second_backend.command_context().unwrap(),
        &second
    ));
    assert!(!Arc::ptr_eq(
        &first_backend.command_context().unwrap(),
        &second
    ));
    assert!(Arc::ptr_eq(&context::current(), &second));
}
