use std::ffi::OsString;
use std::fs::File;
use std::io::{BufRead as _, BufReader, Read as _, Write as _};
use std::mem::size_of;
use std::os::fd::{AsRawFd as _, FromRawFd as _, OwnedFd, RawFd};
use std::os::unix::fs::{DirBuilderExt as _, MetadataExt as _, PermissionsExt as _};
use std::os::unix::net::{UnixListener, UnixStream};
use std::os::unix::process::CommandExt as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant, SystemTime};

use blake2::{Blake2b512, Digest as _};
use serde::{Deserialize, Serialize};

pub const SERVER_ARG: &str = "--motte-jj-server";
const SWITCH: &str = "MOTTE_JJ_SERVER";
const DIR_VAR: &str = "MOTTE_JJ_SERVER_DIR";
const IDLE_VAR: &str = "MOTTE_JJ_SERVER_IDLE_SECS";
const HANDSHAKE: Duration = Duration::from_millis(20);
const SERVER_WAIT: Duration = Duration::from_secs(1);
const SEEN_WINDOW: Duration = Duration::from_secs(60);
const READY_WAIT_MS: i32 = 5000;
const IDLE_DEFAULT: Duration = Duration::from_secs(15 * 60);
const TICK_MS: i32 = 1000;
const MAX_COMMANDS: u64 = 10_000;
const MAX_RSS: u64 = 300 << 20;
const MAX_LINE: u64 = 1 << 20;
const MAX_LOG: u64 = 1 << 20;
const SKIPPED_ENV: [&str; 4] = ["PWD", "OLDPWD", "SHLVL", "_"];

#[derive(Clone, Copy, PartialEq, Debug)]
enum Mode {
    Off,
    On,
    Eager,
}

fn mode() -> Mode {
    match std::env::var(SWITCH).as_deref() {
        Ok("1") => Mode::On,
        Ok("eager") => Mode::Eager,
        _ => Mode::Off,
    }
}

#[derive(Serialize, Deserialize)]
pub struct Request {
    pub build: String,
    pub env: String,
    pub cwd: String,
    pub args: Vec<String>,
    pub umask: u32,
}

impl Request {
    pub fn new(cwd: &Path, args: Vec<String>) -> Option<Self> {
        let umask = unsafe {
            let mask = libc::umask(0o077);
            libc::umask(mask);
            mask
        };
        Some(Self {
            build: build_id(),
            env: env_digest(),
            cwd: cwd.to_str()?.to_owned(),
            args,
            umask: umask as u32,
        })
    }
}

#[derive(Serialize, Deserialize)]
struct Reply {
    exit: u8,
}

fn allowed(args: &[String], cwd: &Path) -> bool {
    let Some(rest) = args.get(1..) else {
        return false;
    };
    if !repositories_name_this_workspace(rest, cwd) {
        return false;
    }
    let mut at = 0;
    while let Some(arg) = rest.get(at).map(String::as_str) {
        at += match arg {
            "--ignore-working-copy" | "--quiet" | "--no-pager" => 1,
            "--color" | "--at-op" | "--at-operation" | "-R" | "--repository" => 2,
            _ if arg.starts_with("--color=")
                || arg.starts_with("--at-op=")
                || arg.starts_with("--at-operation=")
                || arg.starts_with("--repository=")
                || (arg.starts_with("-R") && arg.len() > 2) =>
            {
                1
            }
            _ => break,
        };
    }
    let words: Vec<&str> = rest.iter().skip(at).take(2).map(String::as_str).collect();
    matches!(
        words.as_slice(),
        ["log" | "diff" | "status" | "st" | "show", ..]
            | ["file", "show", ..]
            | ["bookmark", "list" | "l", ..]
            | ["op", "log", ..]
    )
}

/// An option that names a repository is served only when it names the workspace of the working
/// directory, so that the command runs on the workspace that the server holds.
fn repositories_name_this_workspace(rest: &[String], cwd: &Path) -> bool {
    let grouped = |a: &String| {
        a.starts_with('-') && !a.starts_with("--") && !a.starts_with("-R") && a[1..].contains('R')
    };
    if rest.iter().any(|a| grouped(a) || a.starts_with("-R=")) {
        return false;
    }
    let mut named = rest.iter().enumerate().filter_map(|(i, a)| {
        if a == "--repository" || a == "-R" {
            Some(rest.get(i + 1).map(String::as_str))
        } else if let Some(v) = a.strip_prefix("--repository=") {
            Some(Some(v))
        } else {
            a.strip_prefix("-R").map(Some)
        }
    });
    let Some(first) = named.next() else {
        return true;
    };
    let Some(root) = workspace_root(cwd).and_then(|r| std::fs::canonicalize(r).ok()) else {
        return false;
    };
    std::iter::once(first)
        .chain(named)
        .all(|v| v.is_some_and(|v| std::fs::canonicalize(cwd.join(v)).is_ok_and(|p| p == root)))
}

fn workspace_root(cwd: &Path) -> Option<PathBuf> {
    cwd.ancestors()
        .find(|dir| dir.join(".jj").is_dir())
        .map(Path::to_owned)
}

fn short_hash(bytes: &[u8]) -> String {
    hex::encode(&Blake2b512::digest(bytes)[..8])
}

pub fn env_digest() -> String {
    let caller =
        crate::process_env::caller_no_system().map(|v| v.unwrap_or_else(|| "\0unset".into()));
    digest_of(std::env::vars_os().chain(caller.map(|v| (OsString::from("\0caller_no_system"), v))))
}

fn digest_of(vars: impl Iterator<Item = (OsString, OsString)>) -> String {
    let mut pairs: Vec<(OsString, OsString)> = vars
        .filter(|(k, _)| !SKIPPED_ENV.iter().any(|s| k == s))
        .collect();
    pairs.sort();
    let mut hasher = Blake2b512::new();
    for (k, v) in pairs {
        for part in [k, v] {
            let bytes = std::os::unix::ffi::OsStrExt::as_bytes(part.as_os_str());
            hasher.update((bytes.len() as u64).to_le_bytes());
            hasher.update(bytes);
        }
    }
    hex::encode(&hasher.finalize()[..16])
}

pub fn build_id() -> String {
    let Ok(exe) = std::env::current_exe() else {
        return String::new();
    };
    let Ok(meta) = std::fs::metadata(&exe) else {
        return String::new();
    };
    format!(
        "{}:{}:{}:{}:{}",
        exe.display(),
        meta.len(),
        meta.mtime(),
        meta.mtime_nsec(),
        meta.ino()
    )
}

pub fn socket_dir() -> Option<PathBuf> {
    let dir = match std::env::var_os(DIR_VAR) {
        Some(dir) => PathBuf::from(dir),
        None => match std::env::var_os("XDG_RUNTIME_DIR") {
            Some(run) => PathBuf::from(run).join("motte-jj"),
            None => PathBuf::from(format!("/tmp/motte-jj-{}", unsafe { libc::getuid() })),
        },
    };
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(&dir)
        .ok()?;
    let meta = std::fs::metadata(&dir).ok()?;
    let mine = meta.uid() == unsafe { libc::getuid() };
    (mine && meta.permissions().mode() & 0o077 == 0).then_some(dir)
}

fn send_fds(sock: RawFd, fds: &[RawFd]) -> std::io::Result<()> {
    let payload = *b"F";
    let mut iov = libc::iovec {
        iov_base: payload.as_ptr() as *mut libc::c_void,
        iov_len: 1,
    };
    let bytes = std::mem::size_of_val(fds);
    let mut control = vec![0u8; unsafe { libc::CMSG_SPACE(bytes as u32) } as usize];
    let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
    msg.msg_iov = &mut iov;
    msg.msg_iovlen = 1;
    msg.msg_control = control.as_mut_ptr().cast();
    msg.msg_controllen = control.len() as _;
    unsafe {
        let cmsg = libc::CMSG_FIRSTHDR(&msg);
        (*cmsg).cmsg_level = libc::SOL_SOCKET;
        (*cmsg).cmsg_type = libc::SCM_RIGHTS;
        (*cmsg).cmsg_len = libc::CMSG_LEN(bytes as u32) as _;
        std::ptr::copy_nonoverlapping(fds.as_ptr().cast::<u8>(), libc::CMSG_DATA(cmsg), bytes);
    }
    let sent = unsafe { libc::sendmsg(sock, &msg, 0) };
    if sent == 1 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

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

struct Timed<'a> {
    conn: &'a UnixStream,
    deadline: Option<Instant>,
}

impl std::io::Read for Timed<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let timeout = match self.deadline {
            Some(deadline) if Instant::now() >= deadline => {
                return Err(std::io::ErrorKind::TimedOut.into());
            }
            Some(deadline) => Some(left(deadline)),
            None => None,
        };
        self.conn.set_read_timeout(timeout)?;
        self.conn.read(buf)
    }
}

fn read_line(reader: &mut impl std::io::BufRead) -> std::io::Result<String> {
    let mut line = String::new();
    let n = reader.take(MAX_LINE).read_line(&mut line)?;
    if n == 0 || !line.ends_with('\n') {
        return Err(std::io::Error::other("connection closed"));
    }
    Ok(line)
}

pub enum Fallback {
    NoServer,
    Declined,
}

pub enum Handled {
    Done(u8),
    Lost,
}

fn terminal_on_stdio() -> bool {
    (0..3).any(|fd| unsafe { libc::isatty(fd) } == 1) || File::open("/dev/tty").is_ok()
}

fn outcome_code(handled: Handled) -> u8 {
    match handled {
        Handled::Done(code) => code,
        Handled::Lost => {
            eprintln!("jj: the resident server ended before the command finished");
            255
        }
    }
}

pub fn try_client() -> Option<u8> {
    stamp("c_try");
    let mode = mode();
    if mode == Mode::Off || std::env::var_os("COMPLETE").is_some_and(|v| !v.is_empty()) {
        return None;
    }
    let args: Vec<String> = std::env::args_os()
        .map(OsString::into_string)
        .collect::<Result<_, _>>()
        .ok()?;
    let cwd = std::env::current_dir().ok()?;
    if !allowed(&args, &cwd) || terminal_on_stdio() {
        return None;
    }
    let root = workspace_root(&cwd)?;
    let dir = socket_dir()?;
    let name = short_hash(std::os::unix::ffi::OsStrExt::as_bytes(root.as_os_str()));
    let sock = dir.join(format!("{name}.sock"));
    let request = Request::new(&cwd, args)?;
    stamp("c_prep");
    let r = exchange(&sock, &request);
    stamp("c_reply");
    flush_stamps("C");
    match r {
        Ok(handled) => Some(outcome_code(handled)),
        Err(Fallback::NoServer) => start_server(mode, &dir, &name, &root, &sock, &request),
        Err(Fallback::Declined) => None,
    }
}

fn set_cloexec(fd: RawFd) -> bool {
    unsafe { libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC) == 0 }
}

fn connect_within(sock: &Path) -> Result<UnixStream, Fallback> {
    use std::os::unix::ffi::OsStrExt as _;
    let mut addr: libc::sockaddr_un = unsafe { std::mem::zeroed() };
    let path = sock.as_os_str().as_bytes();
    if path.len() >= addr.sun_path.len() {
        return Err(Fallback::Declined);
    }
    addr.sun_family = libc::AF_UNIX as _;
    for (to, from) in addr.sun_path.iter_mut().zip(path) {
        *to = *from as _;
    }
    let fd = unsafe { libc::socket(libc::AF_UNIX, libc::SOCK_STREAM, 0) };
    if fd < 0 {
        return Err(Fallback::Declined);
    }
    let owned = unsafe { OwnedFd::from_raw_fd(fd) };
    if !set_cloexec(fd) || unsafe { libc::fcntl(fd, libc::F_SETFL, libc::O_NONBLOCK) } != 0 {
        return Err(Fallback::Declined);
    }
    let rc = unsafe {
        libc::connect(
            fd,
            (&raw const addr).cast(),
            size_of::<libc::sockaddr_un>() as libc::socklen_t,
        )
    };
    if rc != 0 {
        let e = std::io::Error::last_os_error();
        return Err(match e.raw_os_error() {
            Some(libc::ENOENT | libc::ECONNREFUSED) => Fallback::NoServer,
            _ => Fallback::Declined,
        });
    }
    let conn = UnixStream::from(owned);
    conn.set_nonblocking(false)
        .map_err(|_| Fallback::Declined)?;
    Ok(conn)
}

fn left(deadline: Instant) -> Duration {
    deadline
        .saturating_duration_since(Instant::now())
        .max(Duration::from_millis(1))
}

pub fn exchange(sock: &Path, request: &Request) -> Result<Handled, Fallback> {
    exchange_with(sock, request, [0, 1, 2])
}

pub fn exchange_with(
    sock: &Path,
    request: &Request,
    stdio: [RawFd; 3],
) -> Result<Handled, Fallback> {
    let deadline = Instant::now() + HANDSHAKE;
    let conn = connect_within(sock)?;
    let declined = |_: std::io::Error| Fallback::Declined;
    let mut line = serde_json::to_vec(request).map_err(|e| declined(e.into()))?;
    line.push(b'\n');
    let mut rest = line.as_slice();
    while !rest.is_empty() {
        if Instant::now() >= deadline {
            return Err(Fallback::Declined);
        }
        conn.set_write_timeout(Some(left(deadline)))
            .map_err(declined)?;
        let n = (&conn).write(rest).map_err(declined)?;
        rest = &rest[n..];
    }
    let mut reader = BufReader::new(Timed {
        conn: &conn,
        deadline: Some(deadline),
    });
    if read_line(&mut reader).map_err(declined)? != "accepted\n" {
        return Err(Fallback::Declined);
    }
    reader.get_mut().deadline = None;
    let sent = send_fds(conn.as_raw_fd(), &stdio);
    if sent.is_err() {
        return Ok(Handled::Lost);
    }
    let reply = read_line(&mut reader)
        .ok()
        .and_then(|l| serde_json::from_str::<Reply>(&l).ok());
    Ok(reply.map_or(Handled::Lost, |r| Handled::Done(r.exit)))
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
    stamp("s_req");
    let cwd = PathBuf::from(&request.cwd);
    let fits = request.build == limits.exe
        && request.env == limits.env
        && allowed(&request.args, &cwd)
        && workspace_root(&cwd).as_deref() == Some(root)
        && !stale();
    if !fits {
        (&conn).write_all(b"refused\n").ok()?;
        return None;
    }
    (&conn).write_all(b"accepted\n").ok()?;
    stamp("s_acc");
    conn.set_read_timeout(Some(left(deadline))).ok()?;
    let fds = recv_fds(conn.as_raw_fd(), 3).ok()?;
    stamp("s_fds");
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
    stamp("s_published");
    let _ = (&conn).write_all(format!("{{\"exit\":{}}}\n", outcome.code).as_bytes());
    stamp("s_replied");
    let mut outcome = outcome;
    outcome.abandoned |= !drop_parked();
    stamp("s_dropped");
    flush_stamps("S");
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
    stamp("s_run");
    jj_cli::cli_util::defer_drops(true);
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| run(args, cwd)));
    jj_cli::cli_util::defer_drops(false);
    stamp("s_ran");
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

static STAMPS: std::sync::Mutex<Vec<(&'static str, u64)>> = std::sync::Mutex::new(Vec::new());

pub fn mono_ns() -> u64 {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut ts) };
    ts.tv_sec as u64 * 1_000_000_000 + ts.tv_nsec as u64
}

pub fn stamp(label: &'static str) {
    if std::env::var_os("MOTTE_JJ_TIMING").is_some()
        && let Ok(mut s) = STAMPS.lock()
    {
        s.push((label, mono_ns()));
    }
}

pub fn flush_stamps(kind: &str) {
    let Some(path) = std::env::var_os("MOTTE_JJ_TIMING") else {
        return;
    };
    let Ok(mut s) = STAMPS.lock() else { return };
    let mut line = String::from(kind);
    for (k, v) in s.drain(..) {
        line.push_str(&format!(" {k}={v}"));
    }
    line.push('\n');
    if let Ok(mut f) = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
    {
        let _ = f.write_all(line.as_bytes());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
