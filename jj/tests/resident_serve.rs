use std::ffi::OsString;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

mod common;

use std::os::fd::AsRawFd as _;

use common::FakeDaemon;
use gix::object::Kind;
use motte_jj::context;
use motte_jj::ctl::{CtlClient, ObjectStore as _, flush_in_background, join_background};
use motte_jj::resident::{
    Fallback, Handled, Outcome, Request, build_id, exchange_with, run_command, serve_in,
};

fn quiet(request: &Request, sock: &std::path::Path) -> Result<Handled, Fallback> {
    let null = std::fs::File::open("/dev/null").unwrap();
    let fd = null.as_raw_fd();
    exchange_with(sock, request, [fd, fd, fd])
}

static SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

struct Server {
    _serial: std::sync::MutexGuard<'static, ()>,
    dir: tempfile::TempDir,
    root: PathBuf,
    ran: Arc<AtomicUsize>,
    thread: Option<std::thread::JoinHandle<u8>>,
    sock: PathBuf,
}

impl Server {
    fn start(run: impl Fn(Vec<OsString>, PathBuf) -> Outcome + Send + 'static) -> Self {
        let serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("ws");
        std::fs::create_dir_all(root.join(".jj")).unwrap();
        std::fs::create_dir(dir.path().join("servers")).unwrap();
        std::fs::set_permissions(
            dir.path().join("servers"),
            std::os::unix::fs::PermissionsExt::from_mode(0o700),
        )
        .unwrap();
        let ran = Arc::new(AtomicUsize::new(0));
        let thread = {
            let (servers, root, ran) = (dir.path().join("servers"), root.clone(), ran.clone());
            std::thread::spawn(move || {
                serve_in(&servers, &root, Duration::from_secs(60), move |a, c| {
                    ran.fetch_add(1, Ordering::SeqCst);
                    run(a, c)
                })
            })
        };
        let mut server = Self {
            _serial: serial,
            dir,
            root,
            ran,
            thread: Some(thread),
            sock: PathBuf::new(),
        };
        let servers = server.dir.path().join("servers");
        while server.sock.as_os_str().is_empty() && !server.thread.as_ref().unwrap().is_finished() {
            server.sock = std::fs::read_dir(&servers)
                .unwrap()
                .flatten()
                .map(|e| e.path())
                .find(|p| p.extension().is_some_and(|x| x == "pid"))
                .map(|p| p.with_extension("sock"))
                .unwrap_or_default();
            std::thread::yield_now();
        }
        server
    }

    fn end(&mut self) -> u8 {
        let thread = self.thread.take().unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while !thread.is_finished() && std::time::Instant::now() < deadline {
            std::thread::yield_now();
        }
        assert!(thread.is_finished(), "the server did not end at once");
        thread.join().unwrap()
    }

    fn ask(&self, words: &[&str]) -> Result<Handled, Fallback> {
        let args = std::iter::once("jj")
            .chain(words.iter().copied())
            .map(str::to_owned)
            .collect();
        quiet(
            &Request::new(&self.root, args, build_id()).unwrap(),
            &self.sock,
        )
    }
}

fn ok(code: u8) -> Outcome {
    Outcome {
        code,
        abandoned: false,
    }
}

#[test]
fn a_server_ends_after_an_abandoned_command() {
    let mut s = Server::start(|_, _| Outcome {
        code: 1,
        abandoned: true,
    });
    assert!(matches!(s.ask(&["log"]), Ok(Handled::Done(1))));
    assert_eq!(s.end(), 0);
    assert!(matches!(s.ask(&["log"]), Err(Fallback::NoServer)));
}

#[test]
fn a_server_ends_after_a_panicking_command() {
    let mut s = Server::start(|_, _| panic!("command panicked"));
    assert!(matches!(s.ask(&["log"]), Ok(Handled::Done(255))));
    assert_eq!(s.end(), 0);
    assert!(matches!(s.ask(&["log"]), Err(Fallback::NoServer)));
}

#[test]
fn a_server_refuses_a_command_outside_its_list_without_running_it() {
    let s = Server::start(|_, _| ok(0));
    assert!(matches!(s.ask(&["describe"]), Err(Fallback::Declined)));
    assert!(matches!(
        s.ask(&["log", "-R", "/x"]),
        Err(Fallback::Declined)
    ));
    assert_eq!(s.ran.load(Ordering::SeqCst), 0);
    assert!(matches!(s.ask(&["log"]), Ok(Handled::Done(0))));
    assert_eq!(s.ran.load(Ordering::SeqCst), 1);
}

#[test]
fn a_server_refuses_a_directory_of_another_workspace() {
    let s = Server::start(|_, _| ok(0));
    let other = s.dir.path().join("other");
    std::fs::create_dir_all(other.join(".jj")).unwrap();
    let request = Request::new(&other, vec!["jj".into(), "log".into()], build_id()).unwrap();
    assert!(matches!(quiet(&request, &s.sock), Err(Fallback::Declined)));
    assert_eq!(s.ran.load(Ordering::SeqCst), 0);
}

#[test]
fn a_server_whose_workspace_was_replaced_runs_no_command() {
    let mut s = Server::start(|_, _| ok(0));
    std::fs::rename(s.root.join(".jj"), s.root.join(".jj-old")).unwrap();
    std::fs::create_dir(s.root.join(".jj")).unwrap();
    let _ = s.ask(&["log"]);
    assert_eq!(s.end(), 0);
    assert_eq!(s.ran.load(Ordering::SeqCst), 0);
}

#[test]
fn a_command_runs_with_the_umask_of_its_caller() {
    let s = Server::start(|_, _| {
        let mask = unsafe {
            let m = libc::umask(0);
            libc::umask(m);
            m
        };
        ok(mask as u8)
    });
    let old = unsafe { libc::umask(0o027) };
    let answer = s.ask(&["log"]);
    unsafe { libc::umask(old) };
    assert!(matches!(answer, Ok(Handled::Done(0o027))));
}

#[test]
fn a_second_server_of_one_workspace_ends_and_leaves_the_first_socket() {
    let s = Server::start(|_, _| ok(0));
    let servers = s.dir.path().join("servers");
    let second = serve_in(&servers, &s.root, Duration::from_secs(60), |_, _| ok(9));
    assert_eq!(second, 0);
    assert!(matches!(s.ask(&["log"]), Ok(Handled::Done(0))));
}

#[test]
fn a_server_refuses_another_build() {
    let s = Server::start(|_, _| ok(0));
    let mut request = Request::new(&s.root, vec!["jj".into(), "log".into()], build_id()).unwrap();
    request.build.push('x');
    assert!(matches!(quiet(&request, &s.sock), Err(Fallback::Declined)));
    assert_eq!(s.ran.load(Ordering::SeqCst), 0);
}

#[test]
fn a_connection_lost_after_accepted_is_lost_and_never_declined() {
    use std::io::{BufRead as _, BufReader, Write as _};
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("s.sock");
    let listener = std::os::unix::net::UnixListener::bind(&sock).unwrap();
    let server = std::thread::spawn(move || {
        let (conn, _) = listener.accept().unwrap();
        let mut line = String::new();
        BufReader::new(&conn).read_line(&mut line).unwrap();
        (&conn).write_all(b"accepted\n").unwrap();
    });
    let request = Request::new(dir.path(), vec!["jj".into(), "log".into()], build_id()).unwrap();
    let answer = quiet(&request, &sock);
    server.join().unwrap();
    assert!(matches!(answer, Ok(Handled::Lost)));
}

#[test]
fn an_abandoned_command_of_the_host_ends_the_server() {
    let daemon = Arc::new(FakeDaemon::full());
    let mut s = {
        let daemon = daemon.clone();
        Server::start(move |_, _| {
            run_command(|| {
                let ctx = context::current();
                daemon.state.lock().unwrap().hold_putbatch = true;
                CtlClient::new(daemon.path())
                    .put_deferred(Kind::Blob, b"in flight")
                    .unwrap();
                flush_in_background(&ctx, daemon.path().to_owned());
                while daemon.ops("putbatch") == 0 {
                    std::thread::yield_now();
                }
                let waited = join_background(&ctx, Duration::from_millis(50));
                daemon.state.lock().unwrap().hold_putbatch = false;
                u8::from(waited.is_err())
            })
        })
    };
    assert!(matches!(s.ask(&["log"]), Ok(Handled::Done(1))));
    assert_eq!(s.end(), 0);
    assert!(matches!(s.ask(&["log"]), Err(Fallback::NoServer)));
}

#[test]
fn a_server_past_its_idle_limit_runs_no_command() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("ws");
    std::fs::create_dir_all(root.join(".jj")).unwrap();
    let ran = Arc::new(AtomicUsize::new(0));
    let count = ran.clone();
    let ended = serve_in(dir.path(), &root, Duration::ZERO, move |_, _| {
        count.fetch_add(1, Ordering::SeqCst);
        ok(0)
    });
    assert_eq!(ended, 0);
    assert_eq!(ran.load(Ordering::SeqCst), 0);
}

#[test]
fn a_server_that_cannot_enter_the_directory_runs_no_command_and_ends() {
    let mut s = Server::start(|_, _| ok(0));
    let sub = s.root.join("sub");
    std::fs::create_dir(&sub).unwrap();
    std::fs::set_permissions(&sub, std::os::unix::fs::PermissionsExt::from_mode(0o000)).unwrap();
    let request = Request::new(&sub, vec!["jj".into(), "log".into()], build_id()).unwrap();
    let answer = quiet(&request, &s.sock);
    std::fs::set_permissions(&sub, std::os::unix::fs::PermissionsExt::from_mode(0o700)).unwrap();
    assert!(matches!(answer, Ok(Handled::Done(255))));
    assert_eq!(s.ran.load(Ordering::SeqCst), 0);
    assert_eq!(s.end(), 0);
}

struct LateAsk {
    client: CtlClient,
    gate: Arc<std::sync::Mutex<std::sync::mpsc::Receiver<()>>>,
    done: std::sync::mpsc::Sender<(bool, String)>,
}

impl Drop for LateAsk {
    fn drop(&mut self) {
        let gated = self
            .gate
            .lock()
            .unwrap()
            .recv_timeout(Duration::from_secs(30))
            .is_ok();
        let answer = self
            .client
            .put(Kind::Blob, b"late")
            .err()
            .map_or_else(String::new, |e| e.to_string());
        let _ = self.done.send((gated, answer));
    }
}

#[test]
fn a_drop_after_the_reply_asks_the_daemon_and_is_refused() {
    let daemon = FakeDaemon::full();
    let (open, gate) = std::sync::mpsc::channel();
    let (done, finished) = std::sync::mpsc::channel();
    let gate = Arc::new(std::sync::Mutex::new(gate));
    let path = daemon.path().to_owned();
    let s = Server::start(move |_, _| {
        motte_jj::resident::run_command(|| {
            jj_cli::cli_util::park(LateAsk {
                client: CtlClient::new(&path),
                gate: gate.clone(),
                done: done.clone(),
            });
            0
        })
    });
    for _ in 0..2 {
        assert!(matches!(s.ask(&["log"]), Ok(Handled::Done(0))));
        open.send(()).unwrap();
        let (gated, answer) = finished.recv_timeout(Duration::from_secs(30)).unwrap();
        assert!(gated, "the drop ran before the client had its reply");
        assert!(answer.contains("closed"), "{answer}");
    }
    assert_eq!(daemon.ops("put"), 0);
}

#[test]
fn a_panicking_drop_after_the_reply_ends_the_server() {
    struct Boom;
    impl Drop for Boom {
        fn drop(&mut self) {
            panic!("drop panicked");
        }
    }
    let mut s = Server::start(|_, _| {
        jj_cli::cli_util::park(Boom);
        ok(0)
    });
    assert!(matches!(s.ask(&["log"]), Ok(Handled::Done(0))));
    assert_eq!(s.end(), 0);
    assert!(matches!(s.ask(&["log"]), Err(Fallback::NoServer)));
}
