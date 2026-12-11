use std::ffi::OsString;
use std::fs::File;
use std::io::{BufRead as _, BufReader, Read as _, Write as _};
use std::mem::size_of;
use std::os::fd::{AsRawFd as _, FromRawFd as _, OwnedFd, RawFd};
use std::os::unix::fs::{DirBuilderExt as _, MetadataExt as _, PermissionsExt as _};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use blake2::{Blake2b512, Digest as _};
use serde::{Deserialize, Serialize};

pub const SWITCH: &str = "MOTTE_JJ_SERVER";
pub const DIR_VAR: &str = "MOTTE_JJ_SERVER_DIR";

pub const HANDSHAKE: Duration = Duration::from_millis(20);

pub const MAX_LINE: u64 = 1 << 20;

pub const SKIPPED_ENV: [&str; 4] = ["PWD", "OLDPWD", "SHLVL", "_"];

#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Mode {
    Off,
    On,
    Eager,
}

pub fn mode() -> Mode {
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
    pub fn new(cwd: &Path, args: Vec<String>, build: String) -> Option<Self> {
        let umask = unsafe {
            let mask = libc::umask(0o077);
            libc::umask(mask);
            mask
        };
        Some(Self {
            build,
            env: env_digest(),
            cwd: cwd.to_str()?.to_owned(),
            args,
            umask: umask as u32,
        })
    }
}

#[derive(Serialize, Deserialize)]
pub struct Reply {
    exit: u8,
}

pub fn allowed(args: &[String], cwd: &Path) -> bool {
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
pub fn repositories_name_this_workspace(rest: &[String], cwd: &Path) -> bool {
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

pub fn workspace_root(cwd: &Path) -> Option<PathBuf> {
    cwd.ancestors()
        .find(|dir| dir.join(".jj").is_dir())
        .map(Path::to_owned)
}

pub fn short_hash(bytes: &[u8]) -> String {
    hex::encode(&Blake2b512::digest(bytes)[..8])
}

pub fn env_digest() -> String {
    let caller =
        crate::process_env::caller_no_system().map(|v| v.unwrap_or_else(|| "\0unset".into()));
    digest_of(std::env::vars_os().chain(caller.map(|v| (OsString::from("\0caller_no_system"), v))))
}

pub fn digest_of(vars: impl Iterator<Item = (OsString, OsString)>) -> String {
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
    match std::env::current_exe() {
        Ok(exe) => build_id_of(&exe),
        Err(_) => String::new(),
    }
}

pub fn build_id_of(exe: &Path) -> String {
    let Ok(meta) = std::fs::metadata(exe) else {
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

pub fn send_fds(sock: RawFd, fds: &[RawFd]) -> std::io::Result<()> {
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

pub struct Timed<'a> {
    pub conn: &'a UnixStream,
    pub deadline: Option<Instant>,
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

pub fn read_line(reader: &mut impl std::io::BufRead) -> std::io::Result<String> {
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

pub fn terminal_on_stdio() -> bool {
    (0..3).any(|fd| unsafe { libc::isatty(fd) } == 1) || File::open("/dev/tty").is_ok()
}

pub fn outcome_code(handled: Handled) -> u8 {
    match handled {
        Handled::Done(code) => code,
        Handled::Lost => {
            eprintln!("jj: the resident server ended before the command finished");
            255
        }
    }
}

pub fn set_cloexec(fd: RawFd) -> bool {
    unsafe { libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC) == 0 }
}

pub fn connect_within(sock: &Path) -> Result<UnixStream, Fallback> {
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

pub fn left(deadline: Instant) -> Duration {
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

pub struct Prepared {
    pub mode: Mode,
    pub dir: PathBuf,
    pub name: String,
    pub root: PathBuf,
    pub sock: PathBuf,
    pub request: Request,
}

/// The request for this process when the command may go to a server: the server is on, the command
/// is on the allow-list, no terminal is attached and a workspace holds the working directory.
/// `build` names the binary that a server must run to take the command.
pub fn prepare(build: String) -> Option<Prepared> {
    let mode = mode();
    if build.is_empty()
        || mode == Mode::Off
        || std::env::var_os("COMPLETE").is_some_and(|v| !v.is_empty())
    {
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
    let request = Request::new(&cwd, args, build)?;
    Some(Prepared {
        mode,
        dir,
        name,
        root,
        sock,
        request,
    })
}
