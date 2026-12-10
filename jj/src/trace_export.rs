//! The export mode of the binary. A command hands its finished spans to a detached copy of itself
//! that runs this mode, so that the command never waits for the network.

use std::io::Read as _;
use std::time::Duration;

use reqwest::header::{CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue};

/// The first argument that selects the export mode.
pub const ARG: &str = "--motte-trace-export";

const DEFAULT_TIMEOUT_MS: u64 = 10_000;

fn env(key: &str) -> Option<String> {
    std::env::var(key).ok().filter(|v| !v.is_empty())
}

fn endpoint() -> Option<String> {
    env("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT").or_else(|| {
        let base = env("OTEL_EXPORTER_OTLP_ENDPOINT")?;
        Some(format!("{}/v1/traces", base.trim_end_matches('/')))
    })
}

fn percent_decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        let hex = (b[i] == b'%')
            .then(|| s.get(i + 1..i + 3))
            .flatten()
            .and_then(|h| u8::from_str_radix(h, 16).ok());
        match hex {
            Some(v) => {
                out.push(v);
                i += 3;
            }
            None => {
                out.push(b[i]);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn headers() -> HeaderMap {
    let mut map = HeaderMap::new();
    for var in [
        "OTEL_EXPORTER_OTLP_HEADERS",
        "OTEL_EXPORTER_OTLP_TRACES_HEADERS",
    ] {
        for pair in env(var).iter().flat_map(|v| v.split(',')) {
            let Some((k, v)) = pair.split_once('=') else {
                continue;
            };
            if let (Ok(k), Ok(v)) = (
                HeaderName::from_bytes(k.trim().as_bytes()),
                HeaderValue::from_str(&percent_decode(v.trim())),
            ) {
                map.insert(k, v);
            }
        }
    }
    map
}

/// The roots in the file `SSL_CERT_FILE`. The platform verifier of macOS reads the keychain and ignores the
/// variable, so the file is added explicitly; a missing or unreadable file adds none.
fn extra_roots() -> Vec<reqwest::Certificate> {
    env("SSL_CERT_FILE")
        .and_then(|f| std::fs::read(f).ok())
        .and_then(|pem| reqwest::Certificate::from_pem_bundle(&pem).ok())
        .unwrap_or_default()
}

fn send(body: Vec<u8>) -> Option<()> {
    let timeout = env("OTEL_EXPORTER_OTLP_TIMEOUT")
        .and_then(|v| v.parse().ok())
        .unwrap_or(DEFAULT_TIMEOUT_MS);
    reqwest::blocking::Client::builder()
        .tls_certs_merge(extra_roots())
        .timeout(Duration::from_millis(timeout))
        .build()
        .ok()?
        .post(endpoint()?)
        .header(CONTENT_TYPE, "application/x-protobuf")
        .headers(headers())
        .body(body)
        .send()
        .ok()?;
    Some(())
}

/// Sends the request that stdin holds. Every failure is silent.
pub fn run() {
    let mut body = Vec::new();
    if std::io::stdin().read_to_end(&mut body).is_ok() {
        let _ = send(body);
    }
}

/// The largest body that the daemon takes for its span relay.
const RELAY_MAX: usize = 1 << 20;

/// How long the command waits for the daemon to take the spans (connect, write and answer together,
/// on a thread that the command leaves behind when the time ends), and for the exporter to take them
/// from the pipe. The spans are telemetry: a daemon or an exporter that stops must not hold a
/// command that has done its work.
const HANDOFF: std::time::Duration = std::time::Duration::from_secs(1);

/// Hands the spans to the daemon that the command already talked to, or to a detached exporter
/// when no daemon took them: none was talked to, the body is over what the daemon takes, or the
/// daemon has no relay or refused the body. A daemon that fails in another way also gets the
/// exporter, and nothing is retried.
pub fn export(ctx: &std::sync::Arc<crate::context::CommandContext>, body: &[u8], count: u64) {
    if relayed(ctx, body, count) != Some(true) {
        spawn(body);
    }
}

fn relayed(
    ctx: &std::sync::Arc<crate::context::CommandContext>,
    body: &[u8],
    count: u64,
) -> Option<bool> {
    if count == 0 || body.len() > RELAY_MAX {
        return None;
    }
    let socket = ctx.sockets.lock().ok()?.values().next().cloned()?;
    let client = crate::ctl::CtlClient::speculative_in(ctx.clone(), socket, HANDOFF);
    let body = body.to_vec();
    bounded(ctx, HANDOFF, move || client.spans(&body, count).ok())
}

/// Runs `work` on its own thread and waits `limit` for its answer. A call that has not answered
/// stays on its thread, and the command is marked abandoned so that a resident server ends after
/// it instead of keeping the thread.
fn bounded(
    ctx: &std::sync::Arc<crate::context::CommandContext>,
    limit: std::time::Duration,
    work: impl FnOnce() -> Option<bool> + Send + 'static,
) -> Option<bool> {
    let (done, answer) = std::sync::mpsc::channel();
    std::thread::Builder::new()
        .name("span-relay".into())
        .spawn(move || {
            let _ = done.send(work());
        })
        .ok()?;
    let result = answer.recv_timeout(limit);
    if result.is_err() {
        ctx.abandoned
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }
    result.ok().flatten()
}

/// Waits for the exporter on a thread, so that it does not stay a zombie in a process that outlives
/// the command, as the resident server does. A command that ends first takes the thread with it.
#[cfg(unix)]
fn reap(wait: impl FnOnce() + Send + 'static) {
    let _ = std::thread::Builder::new()
        .name("span-exporter-wait".into())
        .spawn(wait);
}

/// Writes `body` to the descriptor `fd` of the exporter, and gives up when the exporter has not taken
/// it all after `HANDOFF`: it leaves the descriptor non-blocking and polls for room.
#[cfg(unix)]
fn write_bounded(fd: std::os::fd::RawFd, mut body: &[u8]) {
    let end = std::time::Instant::now() + HANDOFF;
    // SAFETY: `fd` is an open descriptor of the caller of this function.
    unsafe {
        let flags = libc::fcntl(fd, libc::F_GETFL);
        if flags < 0 || libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) < 0 {
            return;
        }
    }
    while !body.is_empty() {
        if std::time::Instant::now() >= end {
            return;
        }
        // SAFETY: the pointer and the length are those of `body`.
        let n = unsafe { libc::write(fd, body.as_ptr().cast(), body.len()) };
        if n > 0 {
            body = &body[n as usize..];
            continue;
        }
        let blocked =
            n < 0 && std::io::Error::last_os_error().kind() == std::io::ErrorKind::WouldBlock;
        let left = end.saturating_duration_since(std::time::Instant::now());
        if !blocked || left.is_zero() {
            return;
        }
        let mut wait = libc::pollfd {
            fd,
            events: libc::POLLOUT,
            revents: 0,
        };
        // SAFETY: `wait` is one valid `pollfd`.
        unsafe { libc::poll(&mut wait, 1, left.as_millis() as libc::c_int) };
    }
}

/// Starts `path` in a new session with `stdin` as its standard input and `null` as its output and
/// error, and with every descriptor from 3 on closed. It returns the process, or nothing when a step
/// failed.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
fn detached_spawn(
    path: &std::ffi::CStr,
    argv: &[*const libc::c_char],
    envp: &[*const libc::c_char],
    stdin: libc::c_int,
    null: libc::c_int,
) -> Option<libc::pid_t> {
    // SAFETY: the file actions and the attributes are initialized before use and destroyed after it,
    // and every pointer that `posix_spawn` reads lives until it returns.
    unsafe {
        let mut actions = std::mem::MaybeUninit::<libc::posix_spawn_file_actions_t>::uninit();
        let mut attr = std::mem::MaybeUninit::<libc::posix_spawnattr_t>::uninit();
        if libc::posix_spawn_file_actions_init(actions.as_mut_ptr()) != 0 {
            return None;
        }
        if libc::posix_spawnattr_init(attr.as_mut_ptr()) != 0 {
            libc::posix_spawn_file_actions_destroy(actions.as_mut_ptr());
            return None;
        }
        let set_up = libc::posix_spawn_file_actions_adddup2(actions.as_mut_ptr(), stdin, 0) == 0
            && libc::posix_spawn_file_actions_adddup2(actions.as_mut_ptr(), null, 1) == 0
            && libc::posix_spawn_file_actions_adddup2(actions.as_mut_ptr(), null, 2) == 0
            && libc::posix_spawn_file_actions_addclosefrom_np(actions.as_mut_ptr(), 3) == 0
            && libc::posix_spawnattr_setflags(
                attr.as_mut_ptr(),
                libc::POSIX_SPAWN_SETSID as libc::c_short,
            ) == 0;
        let mut pid = 0;
        let started = set_up
            && libc::posix_spawn(
                &mut pid,
                path.as_ptr(),
                actions.as_ptr(),
                attr.as_ptr(),
                argv.as_ptr().cast(),
                envp.as_ptr().cast(),
            ) == 0;
        libc::posix_spawn_file_actions_destroy(actions.as_mut_ptr());
        libc::posix_spawnattr_destroy(attr.as_mut_ptr());
        started.then_some(pid)
    }
}

/// Starts the exporter detached from the command: a new session, and none of the descriptors of the caller, so
/// that no pipe that the caller waits on stays open until the export ends. It starts the program with
/// `posix_spawn`, which does not copy the address space of the command.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
pub fn spawn(body: &[u8]) {
    use std::ffi::CString;
    use std::os::fd::{AsRawFd as _, FromRawFd as _, OwnedFd};
    use std::os::unix::ffi::OsStrExt as _;

    let Ok(exe) = std::env::current_exe() else {
        return;
    };
    let Ok(path) = CString::new(exe.as_os_str().as_bytes()) else {
        return;
    };
    let arg = CString::new(ARG).expect("no nul byte");
    let env = crate::process_env::child_env();
    let mut ends = [0; 2];
    // SAFETY: `ends` holds room for the two descriptors that `pipe2` writes.
    if unsafe { libc::pipe2(ends.as_mut_ptr(), libc::O_CLOEXEC) } != 0 {
        return;
    }
    // SAFETY: `pipe2` made both descriptors, and nothing else owns them.
    let (read, write) = unsafe { (OwnedFd::from_raw_fd(ends[0]), OwnedFd::from_raw_fd(ends[1])) };
    let Ok(null) = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open("/dev/null")
    else {
        return;
    };
    let argv = [path.as_ptr(), arg.as_ptr(), std::ptr::null()];
    let envp: Vec<*const libc::c_char> = env
        .iter()
        .map(|v| v.as_ptr())
        .chain(std::iter::once(std::ptr::null()))
        .collect();
    let pid = detached_spawn(&path, &argv, &envp, read.as_raw_fd(), null.as_raw_fd());
    drop(read);
    if let Some(pid) = pid {
        reap(move || {
            // SAFETY: `pid` is a child of this process that nothing else waits for.
            unsafe { libc::waitpid(pid, std::ptr::null_mut(), 0) };
        });
    }
    write_bounded(write.as_raw_fd(), body);
}

#[cfg(all(unix, not(all(target_os = "linux", target_env = "gnu"))))]
pub fn spawn(body: &[u8]) {
    use std::os::unix::process::CommandExt as _;
    use std::process::{Command, Stdio};

    let Ok(exe) = std::env::current_exe() else {
        return;
    };
    let mut cmd = Command::new(exe);
    crate::process_env::caller_git_config(&mut cmd);
    cmd.arg(ARG)
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    // SAFETY: the closure calls only async-signal-safe functions between fork and exec.
    unsafe {
        cmd.pre_exec(|| {
            libc::setsid();
            for fd in 3..1024 {
                libc::close(fd);
            }
            Ok(())
        });
    }
    if let Ok(mut child) = cmd.spawn() {
        if let Some(stdin) = child.stdin.take() {
            write_bounded(std::os::fd::AsRawFd::as_raw_fd(&stdin), body);
        }
        reap(move || {
            let _ = child.wait();
        });
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_call_that_does_not_answer_in_time_marks_the_command_abandoned() {
        let (ctx, _guard) = crate::context::begin();
        let (release, held) = std::sync::mpsc::channel::<()>();
        let result = super::bounded(&ctx, std::time::Duration::from_millis(10), move || {
            let _ = held.recv();
            Some(true)
        });
        assert_eq!(result, None);
        assert!(ctx.abandoned.load(std::sync::atomic::Ordering::SeqCst));
        drop(release);
    }

    #[test]
    fn a_call_that_answers_in_time_leaves_the_command_alone() {
        let (ctx, _guard) = crate::context::begin();
        let result = super::bounded(&ctx, std::time::Duration::from_secs(5), || Some(true));
        assert_eq!(result, Some(true));
        assert!(!ctx.abandoned.load(std::sync::atomic::Ordering::SeqCst));
    }
}
