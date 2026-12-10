use motte_jj::process_env::restore_git_config;
use std::collections::HashMap;
use std::io::{BufRead as _, BufReader, Read as _, Write as _};
use std::os::unix::process::CommandExt as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use gix::odb::pack::Find as _;

use crate::push::{Fail, Outcome, open_odb};

const TIMEOUT: Duration = Duration::from_secs(600);

const DENIED: [&str; 6] = [
    "error: 403",
    "error: 401",
    "Authentication failed",
    "could not read Username",
    "Permission to ",
    "denied to",
];

/// The workspace-local bare repo that carries objects to origin. The git binary is the only network
/// path of the crate; every step shares one deadline.
pub struct Git {
    dir: PathBuf,
    deadline: Instant,
    limit: Duration,
    timed_out: AtomicBool,
    heads: std::sync::Mutex<Option<(Vec<String>, usize)>>,
}

pub struct Finished {
    pub ok: bool,
    pub stdout: String,
    pub stderr: String,
}

pub struct Remote {
    pub default_branch: Option<String>,
    pub tips: HashMap<String, String>,
}

/// One ref to update: the bookmark, its new commit and the commit that origin must hold now.
pub struct Update {
    pub name: String,
    pub sha: String,
    pub lease: Option<String>,
}

impl Git {
    pub fn open(repo_path: &Path, url: &str) -> Result<Self, Fail> {
        let git = Self {
            dir: repo_path.join("motte_git"),
            deadline: Instant::now() + TIMEOUT,
            limit: TIMEOUT,
            timed_out: AtomicBool::new(false),
            heads: std::sync::Mutex::new(None),
        };
        if !git.dir.join("HEAD").exists() {
            let dir = git.dir.to_string_lossy().into_owned();
            let init = ["init", "--bare", "--quiet", &dir].map(str::to_owned);
            git.checked("init", git.exec(&init, false)?)?;
        }
        for (key, value) in [
            ("remote.origin.url", url),
            ("gc.auto", "0"),
            // git streams a blob over this size, in a pack, an unpack and a cat-file, and reads a smaller one whole.
            ("core.bigFileThreshold", "16m"),
        ] {
            git.remote(
                "config",
                &["config".into(), key.into(), value.into()],
                false,
            )?;
        }
        Ok(git)
    }

    /// Writes the blob `id` of the transport repo to `out` with `git cat-file`, so that no step holds
    /// it in memory.
    pub fn cat_blob(&self, id: &gix::ObjectId, out: std::fs::File) -> Result<(), Fail> {
        let mut child = restore_git_config(&mut Command::new("git"))
            .arg("--git-dir")
            .arg(&self.dir)
            .args(["cat-file", "blob", &id.to_string()])
            .env_remove("GIT_DIR")
            .stdin(Stdio::null())
            .stdout(Stdio::from(out))
            .stderr(Stdio::null())
            .process_group(0)
            .spawn()
            .map_err(|e| Fail::new(Outcome::Network, format!("cannot run git: {e}")))?;
        let mut poll = Poll::default();
        loop {
            match child.try_wait() {
                Ok(Some(status)) if status.success() => return Ok(()),
                Ok(Some(_)) => {
                    return Err(Fail::new(
                        Outcome::Network,
                        format!("git cannot read the blob {id}"),
                    ));
                }
                Ok(None) if Instant::now() < self.deadline => {
                    thread::sleep(poll.next());
                }
                _ => {
                    // SAFETY: the child leads its own process group.
                    unsafe { libc::kill(-(child.id() as i32), libc::SIGKILL) };
                    let _ = child.wait();
                    return Err(self.timeout());
                }
            }
        }
    }

    pub fn limit(&mut self, span: Duration) {
        let deadline = Instant::now() + span;
        if deadline < self.deadline {
            self.deadline = deadline;
            self.limit = span;
        }
    }

    pub fn check_time(&self) -> Result<(), Fail> {
        if Instant::now() < self.deadline {
            Ok(())
        } else {
            Err(self.timeout())
        }
    }

    fn timeout(&self) -> Fail {
        self.timed_out.store(true, Ordering::Relaxed);
        let secs = self.limit.as_secs();
        let span = if secs.is_multiple_of(60) {
            format!("{} minutes", secs / 60)
        } else {
            format!("{secs} seconds")
        };
        Fail::new(Outcome::Network, format!("git timed out after {span}"))
    }

    pub fn timed_out(&self) -> bool {
        self.timed_out.load(Ordering::Relaxed)
    }

    pub fn objects_dir(&self) -> PathBuf {
        self.dir.join("objects")
    }

    pub fn ls_remote(&self, names: &[String]) -> Result<Remote, Fail> {
        self.list("origin", names, true)
    }

    pub fn ls_remote_url(url: &str, names: &[String]) -> Result<Remote, Fail> {
        Self {
            dir: PathBuf::new(),
            deadline: Instant::now() + TIMEOUT,
            limit: TIMEOUT,
            timed_out: AtomicBool::new(false),
            heads: std::sync::Mutex::new(None),
        }
        .list(url, names, false)
    }

    fn list(&self, from: &str, names: &[String], in_repo: bool) -> Result<Remote, Fail> {
        let mut args = vec![
            "-c".to_owned(),
            "protocol.version=1".into(),
            "ls-remote".into(),
            "--symref".into(),
            from.to_owned(),
        ];
        args.push("HEAD".into());
        if names.is_empty() {
            args.push("refs/heads/*".into());
        }
        args.extend(names.iter().map(|n| format!("refs/heads/{n}")));
        let out = if in_repo {
            self.remote("ls-remote", &args, false)?
        } else {
            self.checked("ls-remote", self.exec(&args, false)?)?
        };
        let mut remote = Remote {
            default_branch: None,
            tips: HashMap::new(),
        };
        for line in out.stdout.lines() {
            let Some((left, name)) = line.split_once('\t') else {
                continue;
            };
            if let Some(target) = left.strip_prefix("ref: ") {
                if name == "HEAD" {
                    remote.default_branch = target.strip_prefix("refs/heads/").map(str::to_owned);
                }
            } else if let Some(branch) = name.strip_prefix("refs/heads/") {
                remote.tips.insert(branch.to_owned(), left.to_owned());
            }
        }
        Ok(remote)
    }

    /// Fetches the commits and trees (no blobs) of `shas`. An origin that refuses wants by ID gets
    /// the heads named in `branches` instead, at depth 20, 200 and 1,000 and then in full, until
    /// every sha is held: a base that is no tip lies below the boundary of a shallow fetch.
    pub fn fetch(&self, shas: &[String], branches: &[String]) -> Result<(), Fail> {
        let base = ["fetch", "--no-tags", "--filter=blob:none"].map(str::to_owned);
        let by_id = [&base[..], &["--depth=1".into(), "origin".into()], shas].concat();
        match self.remote("fetch", &by_id, false) {
            Err(f) if f.outcome == Outcome::Network && !branches.is_empty() => {
                let heads = branches
                    .iter()
                    .map(|b| format!("+refs/heads/{b}:refs/motte/base/{b}"));
                for depth in [Some(20), Some(200), Some(1000), None] {
                    let flag = match depth {
                        Some(n) => format!("--depth={n}"),
                        None if self.dir.join("shallow").exists() => "--unshallow".into(),
                        None => break,
                    };
                    let args = [&base[..], &[flag, "origin".into()]]
                        .concat()
                        .into_iter()
                        .chain(heads.clone())
                        .collect::<Vec<_>>();
                    self.remote("fetch", &args, false)?;
                    if self.has_all(shas) {
                        break;
                    }
                }
                Ok(())
            }
            other => other.map(|_| ()),
        }
    }

    /// Whether the object database of the transport holds every commit of `shas`.
    pub fn has_all(&self, shas: &[String]) -> bool {
        open_odb(self).is_ok_and(|odb| {
            shas.iter()
                .all(|s| gix::ObjectId::from_hex(s.as_bytes()).is_ok_and(|id| odb.contains(&id)))
        })
    }

    /// Deletes every ref under `prefix` and returns how many there were.
    fn clear_refs(&self, prefix: &str) -> Result<usize, Fail> {
        let list = ["for-each-ref", "--format=%(refname)", prefix].map(str::to_owned);
        let out = self.remote("for-each-ref", &list, false)?;
        for name in out.stdout.lines() {
            let args = ["update-ref", "-d", name].map(str::to_owned);
            self.remote("update-ref", &args, false)?;
        }
        Ok(out.stdout.lines().count())
    }

    /// Fetches the heads `names` with `depth` commits of history each into `refs/motte/origin/`.
    /// The refs of earlier fetches go first: a name that became a directory cannot lock its ref.
    pub fn fetch_heads(&self, names: &[String], depth: usize) -> Result<(), Fail> {
        self.clear_refs("refs/motte/origin/")?;
        self.clear_refs("refs/motte/base/")?;
        *self.heads.lock().unwrap() = Some((names.to_vec(), depth));
        self.fetch_named(names, depth, false)
    }

    fn fetch_named(&self, names: &[String], depth: usize, full: bool) -> Result<(), Fail> {
        let mut args = ["fetch", "--no-tags"].map(str::to_owned).to_vec();
        if full {
            args.extend(["--no-filter".into(), "--refetch".into()]);
        } else {
            args.push("--filter=blob:none".into());
        }
        args.push(format!("--depth={depth}"));
        args.push("origin".into());
        args.extend(
            names
                .iter()
                .map(|n| format!("+refs/heads/{n}:refs/motte/origin/{n}")),
        );
        self.remote("fetch", &args, false).map(|_| ())
    }

    pub fn fetch_blobs(&self, ids: &[gix::ObjectId]) -> Result<(), Fail> {
        let args = [
            "--git-dir",
            &self.dir.to_string_lossy(),
            "-c",
            "fetch.negotiationAlgorithm=noop",
            "fetch",
            "origin",
            "--no-tags",
            "--no-write-fetch-head",
            "--recurse-submodules=no",
            "--filter=blob:none",
            "--stdin",
        ]
        .map(str::to_owned);
        let input = ids.iter().map(|i| format!("{i}\n")).collect::<String>();
        let done = self.exec_with(&args, false, Some(input))?;
        let heads = self.heads.lock().unwrap().clone();
        match (self.checked("fetch", done), heads) {
            (Err(f), Some((names, depth))) if f.outcome == Outcome::Network => {
                self.fetch_named(&names, depth, true)
            }
            (other, _) => other.map(|_| ()),
        }
    }

    /// The commit that each head fetched by `fetch_heads` has now.
    pub fn fetched(&self) -> Result<HashMap<String, String>, Fail> {
        let args = [
            "for-each-ref",
            "--format=%(objectname) %(refname)",
            "refs/motte/origin/",
        ]
        .map(str::to_owned);
        let out = self.remote("for-each-ref", &args, false)?;
        Ok(out
            .stdout
            .lines()
            .filter_map(|l| l.split_once(" refs/motte/origin/"))
            .map(|(sha, name)| (name.to_owned(), sha.to_owned()))
            .collect())
    }

    /// Pushes all updates atomically. `push.negotiate` makes git find the commits that origin
    /// already has, so a base that is not a branch tip stays out of the pack. `pack.window=0`
    /// stops delta search, so the pack holds full blobs and git never reads a delta base that the
    /// blob-less transport repo lacks. Over smart HTTP `--no-thin` has no effect.
    pub fn push(&self, updates: &[Update]) -> Result<Finished, Fail> {
        let mut args = [
            "-c",
            "push.negotiate=true",
            "-c",
            "pack.window=0",
            "push",
            "--porcelain",
            "--atomic",
        ]
        .map(str::to_owned)
        .to_vec();
        for u in updates {
            args.push(format!(
                "--force-with-lease=refs/heads/{}:{}",
                u.name,
                u.lease.as_deref().unwrap_or("")
            ));
        }
        args.push("origin".into());
        args.extend(
            updates
                .iter()
                .map(|u| format!("{}:refs/heads/{}", u.sha, u.name)),
        );
        self.run(&args, true)
    }

    fn remote(&self, step: &str, args: &[String], relay: bool) -> Result<Finished, Fail> {
        self.checked(step, self.run(args, relay)?)
    }

    fn checked(&self, step: &str, f: Finished) -> Result<Finished, Fail> {
        if f.ok { Ok(f) } else { Err(failure(step, &f)) }
    }

    fn run(&self, args: &[String], relay: bool) -> Result<Finished, Fail> {
        let mut full = vec![
            "--git-dir".to_owned(),
            self.dir.to_string_lossy().into_owned(),
        ];
        full.extend_from_slice(args);
        self.exec(&full, relay)
    }

    fn exec(&self, args: &[String], relay: bool) -> Result<Finished, Fail> {
        self.exec_with(args, relay, None)
    }

    fn exec_with(
        &self,
        args: &[String],
        relay: bool,
        input: Option<String>,
    ) -> Result<Finished, Fail> {
        let mut child = restore_git_config(&mut Command::new("git"))
            .args(args)
            .env_remove("GIT_DIR")
            .env_remove("GIT_WORK_TREE")
            .env_remove("GIT_INDEX_FILE")
            .env("GIT_TERMINAL_PROMPT", "0")
            .env("GIT_NO_LAZY_FETCH", "1")
            .stdin(if input.is_some() {
                Stdio::piped()
            } else {
                Stdio::null()
            })
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .process_group(0)
            .spawn()
            .map_err(|e| Fail::new(Outcome::Network, format!("cannot run git: {e}")))?;
        if let (Some(text), Some(mut stdin)) = (input, child.stdin.take()) {
            thread::spawn(move || {
                let _ = stdin.write_all(text.as_bytes());
            });
        }
        let mut stdout = child.stdout.take().expect("piped");
        let stderr = child.stderr.take().expect("piped");
        let out = thread::spawn(move || {
            let mut buf = Vec::new();
            let _ = stdout.read_to_end(&mut buf);
            String::from_utf8_lossy(&buf).into_owned()
        });
        let err = thread::spawn(move || {
            let (mut reader, mut text) = (BufReader::new(stderr), Vec::new());
            let mut line = Vec::new();
            while reader.read_until(b'\n', &mut line).is_ok_and(|n| n > 0) {
                if relay {
                    let _ = std::io::stderr().write_all(&line);
                }
                text.extend_from_slice(&line);
                line.clear();
            }
            String::from_utf8_lossy(&text).into_owned()
        });
        let mut poll = Poll::default();
        let status = loop {
            match child.try_wait() {
                Ok(Some(status)) => break Some(status),
                Ok(None) if Instant::now() < self.deadline => {
                    thread::sleep(poll.next());
                }
                _ => {
                    // SAFETY: the child leads its own process group.
                    unsafe { libc::kill(-(child.id() as i32), libc::SIGKILL) };
                    let _ = child.wait();
                    break None;
                }
            }
        };
        let (stdout, stderr) = (
            out.join().unwrap_or_default(),
            err.join().unwrap_or_default(),
        );
        match status {
            Some(status) => Ok(Finished {
                ok: status.success(),
                stdout,
                stderr,
            }),
            None => Err(self.timeout()),
        }
    }
}

#[derive(Default)]
struct Poll(u32);

impl Poll {
    fn next(&mut self) -> Duration {
        let ms = (1u64 << self.0).min(20);
        self.0 = (self.0 + 1).min(5);
        Duration::from_millis(ms)
    }
}

/// Maps a failed git step to the message the user reads. The stderr text decides whether origin
/// refused the caller or the network failed.
pub fn failure(step: &str, f: &Finished) -> Fail {
    if DENIED.iter().any(|d| f.stderr.contains(d)) {
        let what = if step == "push" {
            "origin refused the push"
        } else {
            "origin refused access"
        };
        return Fail::new(Outcome::Rejected, what);
    }
    let last = f
        .stderr
        .lines()
        .rev()
        .find(|l| !l.trim().is_empty())
        .unwrap_or("no output");
    Fail::new(Outcome::Network, format!("git {step} failed: {last}"))
}
