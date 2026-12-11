use std::ffi::OsString;
use std::fs::File;
use std::io::{BufRead as _, BufReader, Write as _};
use std::mem::size_of;
use std::os::fd::{AsRawFd as _, FromRawFd as _, OwnedFd, RawFd};
use std::os::unix::fs::MetadataExt as _;
use std::os::unix::net::{UnixListener, UnixStream};
use std::os::unix::process::CommandExt as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant, SystemTime};

pub use crate::client::{
    Fallback, Handled, Request, build_id, env_digest, exchange, exchange_with, socket_dir,
};
use crate::client::{
    Mode, Timed, allowed, left, outcome_code, prepare, read_line, set_cloexec, short_hash,
    workspace_root,
};

pub const SERVER_ARG: &str = "--motte-jj-server";
const IDLE_VAR: &str = "MOTTE_JJ_SERVER_IDLE_SECS";
const SERVER_WAIT: Duration = Duration::from_secs(1);
const SEEN_WINDOW: Duration = Duration::from_secs(60);
const READY_WAIT_MS: i32 = 5000;
const IDLE_DEFAULT: Duration = Duration::from_secs(15 * 60);
const TICK_MS: i32 = 1000;
const MAX_COMMANDS: u64 = 10_000;
const MAX_RSS: u64 = 300 << 20;
const MAX_LOG: u64 = 1 << 20;

fn recv_fds(sock: RawFd, want: usize) -> std::io::Result<Vec<OwnedFd>> {
    let mut payload = [0u8; 1];
    let mut iov = libc::iovec {
        iov_base: payload.as_mut_ptr().cast(),
        iov_len: 1,
    };
    let bytes = want * size_of::<RawFd>();
    let mut control = vec![0u8; unsafe { libc::CMSG_SPACE(bytes as u32) } as usize];
    let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
    msg.msg_iov = &mut iov;
    msg.msg_iovlen = 1;
    msg.msg_control = control.as_mut_ptr().cast();
    msg.msg_controllen = control.len() as _;
    let got = unsafe { libc::recvmsg(sock, &mut msg, 0) };
    let mut fds = Vec::new();
    unsafe {
        let mut cmsg = libc::CMSG_FIRSTHDR(&msg);
        while !cmsg.is_null() {
            if (*cmsg).cmsg_level == libc::SOL_SOCKET && (*cmsg).cmsg_type == libc::SCM_RIGHTS {
                let len = (*cmsg).cmsg_len as usize - libc::CMSG_LEN(0) as usize;
                let data = libc::CMSG_DATA(cmsg).cast::<RawFd>();
                for i in 0..len / size_of::<RawFd>() {
                    let fd = std::ptr::read_unaligned(data.add(i));
                    set_cloexec(fd);
                    fds.push(OwnedFd::from_raw_fd(fd));
                }
            }
            cmsg = libc::CMSG_NXTHDR(&msg, cmsg);
        }
    }
    let whole = got == 1 && payload[0] == b'F' && msg.msg_flags & libc::MSG_CTRUNC == 0;
    if whole && fds.len() == want {
        Ok(fds)
    } else {
        Err(std::io::Error::other("wrong descriptors"))
    }
}

#[cfg(target_os = "linux")]
fn peer_uid(conn: &UnixStream) -> Option<u32> {
    let mut cred: libc::ucred = unsafe { std::mem::zeroed() };
    let mut len = size_of::<libc::ucred>() as libc::socklen_t;
    let rc = unsafe {
        libc::getsockopt(
            conn.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_PEERCRED,
            (&raw mut cred).cast(),
            &mut len,
        )
    };
    (rc == 0).then_some(cred.uid)
}

#[cfg(not(target_os = "linux"))]
fn peer_uid(conn: &UnixStream) -> Option<u32> {
    let (mut uid, mut gid) = (0, 0);
    (unsafe { libc::getpeereid(conn.as_raw_fd(), &mut uid, &mut gid) } == 0).then_some(uid)
}

pub fn try_client() -> Option<u8> {
    let p = prepare(build_id())?;
    match exchange(&p.sock, &p.request) {
        Ok(handled) => Some(outcome_code(handled)),
        Err(Fallback::NoServer) => {
            start_server(p.mode, &p.dir, &p.name, &p.root, &p.sock, &p.request)
        }
        Err(Fallback::Declined) => None,
    }
}

fn start_server(
    mode: Mode,
    dir: &Path,
    name: &str,
    root: &Path,
    sock: &Path,
    request: &Request,
) -> Option<u8> {
    let seen = dir.join(format!("{name}.seen"));
    let recent = std::fs::metadata(&seen)
        .and_then(|m| m.modified())
        .ok()
        .and_then(|t| SystemTime::now().duration_since(t).ok())
        .is_some_and(|age| age < SEEN_WINDOW);
    let _ = std::fs::write(&seen, b"");
    if mode == Mode::On && !recent {
        return None;
    }
    let exe = std::env::current_exe().ok()?;
    let log_path = dir.join(format!("{name}.log"));
    if std::fs::metadata(&log_path).is_ok_and(|m| m.len() > MAX_LOG) {
        let _ = std::fs::remove_file(&log_path);
    }
    let log = File::options().create(true).append(true).open(log_path);
    let mut cmd = Command::new(exe);
    cmd.arg(SERVER_ARG)
        .arg(root)
        .stdin(Stdio::null())
        .stderr(log.map_or_else(|_| Stdio::null(), Stdio::from));
    cmd.stdout(if mode == Mode::Eager {
        Stdio::piped()
    } else {
        Stdio::null()
    });
    crate::process_env::caller_git_config(&mut cmd);
    unsafe {
        cmd.pre_exec(|| {
            libc::setsid();
            Ok(())
        });
    }
    let mut child = cmd.spawn().ok()?;
    if mode != Mode::Eager {
        return None;
    }
    let out = child.stdout.take()?;
    let mut ready = libc::pollfd {
        fd: out.as_raw_fd(),
        events: libc::POLLIN,
        revents: 0,
    };
    if unsafe { libc::poll(&mut ready, 1, READY_WAIT_MS) } <= 0 {
        let _ = child.kill();
        return None;
    }
    let mut line = String::new();
    let _ = BufReader::new(out).read_line(&mut line);
    if line != "ready\n" {
        return None;
    }
    exchange(sock, request).ok().map(outcome_code)
}

pub fn run_command(go: impl FnOnce() -> u8) -> Outcome {
    let (ctx, _guard) = crate::context::begin();
    ctx.start_stall_watch();
    crate::trace::init(&ctx);
    let code = go();
    let stored = ctx.finish();
    let code = if stored.is_err() && code == 0 {
        1
    } else {
        code
    };
    Outcome {
        code,
        abandoned: ctx.abandoned.load(Ordering::SeqCst),
    }
}

pub struct Outcome {
    pub code: u8,
    pub abandoned: bool,
}

struct Limits {
    exe: String,
    jj_dir: (u64, u64),
    env: String,
    idle: Duration,
}

fn jj_dir_id(root: &Path) -> (u64, u64) {
    std::fs::metadata(root.join(".jj")).map_or((0, 0), |m| (m.dev(), m.ino()))
}

fn page_size() -> u64 {
    u64::try_from(unsafe { libc::sysconf(libc::_SC_PAGESIZE) }).unwrap_or(4096)
}

fn rss_bytes() -> u64 {
    std::fs::read_to_string("/proc/self/statm")
        .ok()
        .and_then(|s| s.split_whitespace().nth(1)?.parse::<u64>().ok())
        .map_or(0, |pages| pages * page_size())
}

fn lock(dir: &Path, name: &str) -> Option<File> {
    let lock = File::options()
        .create(true)
        .truncate(false)
        .write(true)
        .open(dir.join(format!("{name}.lock")))
        .ok()?;
    (unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } == 0).then_some(lock)
}

fn bind(sock: &Path) -> Option<UnixListener> {
    let _ = std::fs::remove_file(sock);
    UnixListener::bind(sock).ok()
}

fn publish_served(dir: &Path, name: &str, served: u64) {
    let tmp = dir.join(format!("{name}.served.tmp"));
    if std::fs::write(&tmp, served.to_string()).is_ok() {
        let _ = std::fs::rename(tmp, dir.join(format!("{name}.served")));
    }
}

fn wait_readable(fd: RawFd, ms: i32) -> bool {
    let mut p = libc::pollfd {
        fd,
        events: libc::POLLIN,
        revents: 0,
    };
    unsafe { libc::poll(&mut p, 1, ms) > 0 }
}

pub fn serve(root: &Path, run: impl Fn(Vec<OsString>, PathBuf) -> Outcome) -> u8 {
    let Some(dir) = socket_dir() else {
        return 1;
    };
    let idle = std::env::var(IDLE_VAR)
        .ok()
        .and_then(|s| s.parse().ok())
        .map_or(IDLE_DEFAULT, Duration::from_secs);
    serve_in(&dir, root, idle, run)
}

pub fn serve_in(
    dir: &Path,
    root: &Path,
    idle: Duration,
    run: impl Fn(Vec<OsString>, PathBuf) -> Outcome,
) -> u8 {
    let name = short_hash(std::os::unix::ffi::OsStrExt::as_bytes(root.as_os_str()));
    let sock = dir.join(format!("{name}.sock"));
    let Some(_lock) = lock(dir, &name) else {
        return 0;
    };
    let limits = Limits {
        exe: build_id(),
        jj_dir: jj_dir_id(root),
        env: env_digest(),
        idle,
    };
    let Some(listener) = bind(&sock) else {
        return 0;
    };
    let _ = std::fs::write(
        dir.join(format!("{name}.pid")),
        std::process::id().to_string(),
    );
    println!("ready");
    let _ = std::io::stdout().flush();
    let mut served = 0u64;
    let mut last = Instant::now();
    let fd = listener.as_raw_fd();
    loop {
        let stale = || {
            build_id() != limits.exe
                || jj_dir_id(root) != limits.jj_dir
                || limits.jj_dir == (0, 0)
                || rss_bytes() > MAX_RSS
                || served >= MAX_COMMANDS
                || last.elapsed() > limits.idle
        };
        if stale() {
            break;
        }
        if !wait_readable(fd, TICK_MS) {
            continue;
        }
        let Ok((conn, _)) = listener.accept() else {
            continue;
        };
        if stale() {
            break;
        }
        let Some(outcome) = serve_one(
            conn,
            root,
            &limits,
            &stale,
            &|| publish_served(dir, &name, served + 1),
            &run,
        ) else {
            continue;
        };
        last = Instant::now();
        served += 1;
        if outcome.abandoned {
            break;
        }
    }
    let _ = std::fs::remove_file(&sock);
    let _ = std::fs::remove_file(dir.join(format!("{name}.pid")));
    0
}

fn serve_one(
    conn: UnixStream,
    root: &Path,
    limits: &Limits,
    stale: &dyn Fn() -> bool,
    publish: &dyn Fn(),
    run: &impl Fn(Vec<OsString>, PathBuf) -> Outcome,
) -> Option<Outcome> {
    if peer_uid(&conn) != Some(unsafe { libc::getuid() }) {
        return None;
    }
    let deadline = Instant::now() + SERVER_WAIT;
    conn.set_write_timeout(Some(SERVER_WAIT)).ok()?;
    let mut reader = BufReader::new(Timed {
        conn: &conn,
        deadline: Some(deadline),
    });
    let request: Request = serde_json::from_str(&read_line(&mut reader).ok()?).ok()?;
    let cwd = PathBuf::from(&request.cwd);
    let fits = !limits.exe.is_empty()
        && request.build == limits.exe
        && request.env == limits.env
        && allowed(&request.args, &cwd)
        && workspace_root(&cwd).as_deref() == Some(root)
        && !stale();
    if !fits {
        (&conn).write_all(b"refused\n").ok()?;
        return None;
    }
    (&conn).write_all(b"accepted\n").ok()?;
    conn.set_read_timeout(Some(left(deadline))).ok()?;
    let fds = recv_fds(conn.as_raw_fd(), 3).ok()?;
    conn.set_read_timeout(None).ok()?;
    if fds
        .iter()
        .any(|fd| unsafe { libc::isatty(fd.as_raw_fd()) } == 1)
    {
        (&conn).write_all(b"{\"exit\":255}\n").ok()?;
        return None;
    }
    let outcome = run_on(&conn, &fds, &cwd, request, run);
    drop(fds);
    publish();
    let _ = (&conn).write_all(format!("{{\"exit\":{}}}\n", outcome.code).as_bytes());
    let mut outcome = outcome;
    outcome.abandoned |= !drop_parked();
    Some(outcome)
}

/// Drops what the command parked, after the caller has its exit code. The command is closed by
/// now, so a drop that asks the daemon for anything is refused; a drop that panics ends the server.
fn drop_parked() -> bool {
    let parked = jj_cli::cli_util::take_parked();
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || drop(parked))) {
        Ok(()) => true,
        Err(payload) => {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || drop(payload)));
            false
        }
    }
}

struct Stdio3 {
    saved: [RawFd; 3],
}

impl Stdio3 {
    fn install(fds: &[OwnedFd]) -> Option<Self> {
        let mut saved = [-1; 3];
        for (target, slot) in saved.iter_mut().enumerate() {
            *slot = unsafe { libc::fcntl(target as RawFd, libc::F_DUPFD_CLOEXEC, 10) };
            if *slot < 0 {
                Self { saved }.close();
                return None;
            }
        }
        let this = Self { saved };
        for (target, fd) in fds.iter().enumerate() {
            if unsafe { libc::dup2(fd.as_raw_fd(), target as RawFd) } < 0 {
                this.restore();
                return None;
            }
        }
        Some(this)
    }

    fn close(&self) {
        for fd in self.saved.iter().filter(|fd| **fd >= 0) {
            unsafe { libc::close(*fd) };
        }
    }

    fn restore(self) {
        for (target, fd) in self.saved.iter().enumerate() {
            if *fd >= 0 && unsafe { libc::dup2(*fd, target as RawFd) } < 0 {
                std::process::exit(255);
            }
        }
        self.close();
    }
}

fn pipe() -> Option<(OwnedFd, OwnedFd)> {
    let mut fds = [0 as RawFd; 2];
    if unsafe { libc::pipe(fds.as_mut_ptr()) } != 0 {
        return None;
    }
    let ends = unsafe { (OwnedFd::from_raw_fd(fds[0]), OwnedFd::from_raw_fd(fds[1])) };
    (set_cloexec(fds[0]) && set_cloexec(fds[1])).then_some(ends)
}

fn watch(conn: UnixStream, done_read: OwnedFd, cancelled: Arc<AtomicBool>) {
    let mut polls = [
        libc::pollfd {
            fd: conn.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        },
        libc::pollfd {
            fd: done_read.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        },
    ];
    loop {
        unsafe { libc::poll(polls.as_mut_ptr(), 2, -1) };
        if polls[1].revents != 0 {
            return;
        }
        let mut probe = [0u8; 1];
        let n = unsafe {
            libc::recv(
                conn.as_raw_fd(),
                probe.as_mut_ptr().cast(),
                1,
                libc::MSG_PEEK | libc::MSG_DONTWAIT,
            )
        };
        let hung = polls[0].revents & (libc::POLLHUP | libc::POLLERR) != 0;
        let failed = n < 0
            && !matches!(
                std::io::Error::last_os_error().raw_os_error(),
                Some(libc::EAGAIN | libc::EINTR)
            );
        if n == 0 || hung || failed {
            cancelled.store(true, Ordering::SeqCst);
            unsafe { libc::kill(libc::getpid(), libc::SIGINT) };
            return;
        }
    }
}

fn run_on(
    conn: &UnixStream,
    fds: &[OwnedFd],
    cwd: &Path,
    request: Request,
    run: &impl Fn(Vec<OsString>, PathBuf) -> Outcome,
) -> Outcome {
    let failed = Outcome {
        code: 255,
        abandoned: true,
    };
    let (Some((done_read, done_write)), Ok(watched), Ok(home)) =
        (pipe(), conn.try_clone(), File::open("."))
    else {
        return failed;
    };
    let Some(stdio) = Stdio3::install(fds) else {
        return failed;
    };
    if std::env::set_current_dir(cwd).is_err() {
        stdio.restore();
        return failed;
    }
    let cancelled = Arc::new(AtomicBool::new(false));
    let watcher = {
        let cancelled = cancelled.clone();
        std::thread::spawn(move || watch(watched, done_read, cancelled))
    };
    let mask = unsafe { libc::umask(request.umask as libc::mode_t) };
    let args: Vec<OsString> = request.args.into_iter().map(OsString::from).collect();
    let cwd = cwd.to_owned();
    jj_cli::cli_util::defer_drops(true);
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| run(args, cwd)));
    jj_cli::cli_util::defer_drops(false);
    let _ = std::io::stdout().flush();
    unsafe { libc::umask(mask) };
    let restored = unsafe { libc::fchdir(home.as_raw_fd()) } == 0;
    stdio.restore();
    drop(done_write);
    let _ = watcher.join();
    let mut outcome = result.unwrap_or(failed);
    outcome.abandoned |= cancelled.load(Ordering::SeqCst) || !restored;
    outcome
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::digest_of;

    fn args(words: &[&str]) -> Vec<String> {
        std::iter::once("jj")
            .chain(words.iter().copied())
            .map(str::to_owned)
            .collect()
    }

    #[test]
    fn the_allow_list_holds_the_first_phase_commands_only() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join(".jj")).unwrap();
        let cwd = dir.path();
        let root = cwd.to_str().unwrap();
        let allowed = |words: &[&str]| allowed(&args(words), cwd);
        for ok in [
            &["log"][..],
            &["st"],
            &["diff", "-r", "@"],
            &["file", "show", "a"],
            &["bookmark", "list"],
            &["op", "log"],
            &["--color=never", "log"],
            &["--color", "never", "log"],
            &["--no-pager", "status"],
            &["--quiet", "--ignore-working-copy", "diff"],
            &["--at-op", "@", "log"],
            &["--at-operation=@", "log"],
            &["-R", ".", "diff"],
            &["--repository", root, "status"],
            &["--repository=.", "log"],
            &["log", "-R", root],
            &["-R.", "log"],
        ] {
            assert!(allowed(ok), "{ok:?}");
        }
        for no in [
            &[][..],
            &["new"],
            &["file", "list"],
            &["bookmark", "set", "a"],
            &["op", "restore", "x"],
            &["--config=ui.paginate=never", "log"],
            &["--config-file", "x", "log"],
            &["--debug", "log"],
            &["--color"],
            &["--color=never"],
            &["-R", "/", "log"],
            &["log", "-R", "x"],
            &["diff", "-sR/x"],
            &["-R=.", "log"],
            &["log", "--repository=x"],
            &["-R", "log"],
            &["--unknown", "log"],
        ] {
            assert!(!allowed(no), "{no:?}");
        }
    }

    #[test]
    fn the_root_of_a_workspace_is_the_nearest_directory_with_a_jj_directory() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join("a/.jj")).unwrap();
        std::fs::create_dir_all(dir.path().join("a/b/c")).unwrap();
        assert_eq!(
            workspace_root(&dir.path().join("a/b/c")),
            Some(dir.path().join("a"))
        );
        assert_eq!(workspace_root(dir.path()), None);
    }

    #[test]
    fn the_environment_digest_ignores_the_variables_that_a_shell_changes() {
        let vars = |extra: &[(&str, &str)]| {
            ["A", "B"]
                .iter()
                .map(|k| (OsString::from(k), OsString::from("1")))
                .chain(
                    extra
                        .iter()
                        .map(|(k, v)| (OsString::from(k), OsString::from(v))),
                )
                .collect::<Vec<_>>()
                .into_iter()
        };
        let base = digest_of(vars(&[]));
        assert_eq!(
            digest_of(vars(&[("PWD", "/x"), ("SHLVL", "3"), ("_", "y")])),
            base
        );
        assert_ne!(digest_of(vars(&[("C", "1")])), base);
        assert_ne!(digest_of(vars(&[("A", "2")])), base);
    }
}
