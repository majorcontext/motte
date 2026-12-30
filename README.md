# motte

motte is a version control store and a set of virtual workspaces for coding agents. It is built on [jj](https://github.com/jj-vcs/jj).

- **Lazy-loaded workspaces.** On Linux, and on macOS 27 from a source build, a workspace shows the full tree of a commit with no clone and no sparse checkout. The daemon fetches the content of a file when a process reads it.
- **Workspaces that you can restore on another machine.** motte stores the history and the snapshots of each workspace, so the saved state does not depend on one disk.
- **Built for large repositories.** One repository can be large, and many clients can clone, fetch and push at the same time. The design target is tens of millions of objects in one repository.

## Quickstart

This runs motte on one Linux machine with SQLite and a directory. It needs `git`, FUSE, `curl`, `jq` and [Go 1.27.5 or newer](https://go.dev/dl/). The mount step needs root. `motte keygen` writes the private key to standard output, so the quickstart creates each key file under `umask 077`: a key file that other users can read lets them mint grants. Every grant lives 60 seconds; `motte-vfsd` reads a key file and signs a new grant for each call to the store.

```
sudo apt-get install -y git curl jq fuse3
go install go.majorcontext.com/motte/cmd/motte@latest
go install go.majorcontext.com/motte/cmd/motte-vfsd@latest
export PATH="$PATH:$(go env GOPATH)/bin"

mkdir motte-demo && cd motte-demo
(umask 077; motte keygen --public motte.pub > motte.key; jq -Rs '{kid: "local", key: .}' motte.key > vfsd.key)
MOTTE_META=sqlite MOTTE_SQLITE_PATH=motte.db MOTTE_BUCKET_KIND=fs MOTTE_BUCKET=objects \
MOTTE_TRUSTED_KEYS="[{\"kid\":\"local\",\"key\":\"$(cat motte.pub)\",\"scopes\":[\"read\",\"import\",\"operator\"]}]" \
  motte > motte.log 2>&1 &
```

Make a repository, and import the history of a public repository into it:

```
export MOTTE_URL=http://localhost:8080
export MOTTE_TOKEN=$(motte operator-grant --key motte.key --kid local)
REPO=$(motte repo create demo)
COMMIT=$(motte-vfsd import -api $MOTTE_URL -grant-key-file vfsd.key -repo native:$REPO \
  -remote https://github.com/majorcontext/motte -depth 1)
```

Open a workspace at that commit. The daemon serves the tree as a read-only lazy layer:

```
mkdir -p ws/ctl ws/mnt ws/upper && chmod 700 ws/ctl
sudo $(which motte-vfsd) mount -api $MOTTE_URL -grant-key-file $PWD/vfsd.key -repo native:$REPO -commit $COMMIT -mnt $PWD/ws/mnt -upper $PWD/ws/upper -ctl-sock $PWD/ws/ctl/sock &
```

Read the tree, and count the blob requests that the service has served:

```
curl -s $MOTTE_URL/metrics | grep 'seconds_count.*blobs'
ls ws/mnt
cat ws/mnt/README.md | head -3
curl -s $MOTTE_URL/metrics | grep 'seconds_count.*blobs'
```

The first command prints nothing: `ls` reads trees and no blob. After `cat`, the second command shows one request to `blobs/stream`, which fetched the blob of that file and the neighbouring blobs of its directory. Stop with `sudo umount ws/mnt`.

## Develop on macOS

On macOS the daemon mounts a workspace as a loopback NFS export. It needs no root and no app. Build the daemon and the `jj` binary with the `jj motte` subcommand from a clone of this repository:

```
go install ./cmd/motte ./cmd/motte-vfsd
(cd jj && cargo build --release --locked --bin jj)
```

With a key that the service trusts for the `node` and `operator` scopes, the daemon claims a workspace and writes to the store with node grants of that key. `KEY` is the key file in the JSON form of `vfsd.key` above, `REPO` the repository and `COMMIT` the commit:

```
mkdir -p ~/ws/demo ~/.motte-ws/demo/ctl && chmod 700 ~/.motte-ws/demo/ctl
S=~/.motte-ws/demo
motte-vfsd mount-nfs -api $MOTTE_URL -grant-key-file KEY -repo native:REPO -commit COMMIT -workspace demo \
  -state $S/state -cache $S/cache -ctl-sock $S/ctl/sock -mnt ~/ws/demo > $S/daemon.log 2>&1 &
cd ~/ws/demo && jj motte init --sock $S/ctl/sock --commit COMMIT --jj-root $S/jj --origin-native --origin-default-branch main
```

Stop the daemon with `SIGTERM`; it unmounts the workspace. A new daemon with the same `-state` resumes the mount, and the changes stay. A service behind Cloudflare Access needs the headers of an Access service token in the file that `MOTTE_VFS_HEADERS_FILE` names (`CF-Access-Client-Id: ...` and `CF-Access-Client-Secret: ...`). The token of a browser sign-in expires.

### Sign in with the Secure Enclave

`motte-key` signs grants with an ML-DSA-65 key that never leaves the Secure Enclave. It needs macOS 26 and the Swift toolchain. Build it, make the key, and enroll the public key that `init` prints:

```
(cd macos/motte-key && swift build -c release)
macos/motte-key/.build/release/motte-key init | motte key add --principal you@example.com --public-key - --class enclave --scope read --scope write --repo native:OWNER/NAME
```

The key blob and `config.json` live in `~/Library/Application Support/motte-key`; `MOTTE_KEY_DIR` names another directory. A host entry names the service for git, with the URL path that precedes `<prefix>/<path>.git` and the scope that git needs there (`read` or `write`, default `read`; a push needs `write`):

```
{"hosts":[{"host":"git.example.com","repo_prefix":"git/","principal":"you@example.com","scope":"write"}]}
```

git sends the path to a credential helper only when `useHttpPath` is on. The system gitconfig of Apple git sets `credential.helper=osxkeychain`, which would answer first and store a grant that expires after a minute. An empty `helper` line resets the list for the host, so only `motte-key` answers:

```
git config --global credential.https://git.example.com.useHttpPath true
git config --global --replace-all credential.https://git.example.com.helper ''
git config --global --add credential.https://git.example.com.helper '!motte-key git-credential'
```

`motte-key delegate --agent-key FILE|- --repo R --scope read --scope write --ttl 8h --label LABEL --principal you@example.com` prints a delegation for an agent key, up to 12 hours. `swift test` in `macos/motte-key` runs the core tests; `MOTTE_TEST_REQUIRE_ENCLAVE=1 go test ./e2e/macos -run TestMotteKey` runs the interop test with a real Enclave key in a temporary directory.

## Run on Cloudflare

motte also runs on Cloudflare. A Container Worker runs `cmd/motte`, R2 holds the objects, and D1 holds the metadata through the `d1proxy` Worker. A Cloudflare Access application is in front of the service. OpenTofu creates the R2 bucket, the D1 database and the Access application, and wrangler deploys the Workers. See [`deploy/cloudflare/README.md`](deploy/cloudflare/README.md).

## Run on Google Cloud

An OpenTofu module runs one server in one Google Cloud project: a VM, Cloud SQL for PostgreSQL, a Cloud Storage bucket, HTTPS for your domain, a daily backup to another provider, and two alerts. See [`deploy/gcp/README.md`](deploy/gcp/README.md).

## Status and limits

The store service, the client, the workspace daemon and the jj backend exist. [`docs/architecture.md`](docs/architecture.md) describes each part.

What works:

- Native repositories, and git over HTTP (protocol v2): clone, fetch and push with ordinary `git`.
- The jj backend (`jj motte`) and the workspace daemon `motte-vfsd`.
- Protected refs: only a land with a `merge` grant changes a protected ref such as `main`.
- Commit positions: each commit on the first-parent chain of a protected ref gets a number that only goes up, as in Chromium's `main@{#123456}`. The number sits beside the hash and never changes it.
- A land API that rebases a change onto the current tip and merges non-conflicting edits to the same file. A land fails with a conflict when both sides change the same lines, and when the caller sets an expected tree that no longer matches.
- Ref events and subscriptions.
- Workspace layers: the ignored directories that an install built, such as `node_modules`, are stored once and mounted in place in a later workspace with the same inputs.
- A read-only repos volume that shows each repository that a control plane allows, attached on the first lookup.
- Maintenance runs by default: the service compacts packs and merges index layers.
- Metadata in PostgreSQL, SQLite or Cloudflare D1. Objects in Cloud Storage, an S3-compatible store or a directory.
- Per-user tokens, and sign-in through an OIDC issuer.
- Releases: the container images of the service and the daemon, and the `jj` binary for Linux amd64 and arm64. A release does not attach the `motte` and `motte-vfsd` binaries. Build them with `go install`.

The limits:

- A release ships the Linux daemon only. On macOS the daemon serves a workspace with `motte-vfsd mount-nfs`, which mounts a loopback NFS export as the user and needs no app. On other systems `motte-vfsd` prints a message and exits.
- On Linux the daemon mounts with FUSE and needs root, or a host that lets it read `trusted.*` file attributes.
- The service does not offer shallow fetches. Clone without `--depth`.
- An object is at most 16 MiB, except a large blob: it can be up to 256 MiB, and only through the blob routes. A blob over 256 MiB cannot be stored.
- One deployment serves one tenant. motte has no web interface, no review model and no user accounts. The caller decides who may do what.
- SQLite and a directory serve one service process. Several replicas need PostgreSQL or D1 and a shared object store.
- The service answers `/ready` only after it has loaded the pack indexes of every repository.

## Use a shared deployment

On a deployment that an administrator runs, you need no identity provider, no tunnel and no other service. `URL` is the address of the deployment and `REPO` is the repository path.

An administrator who holds an operator grant (`MOTTE_TOKEN`; `motte operator-grant --key KEYFILE --kid KID` prints one) issues a token for you:

```
MOTTE_URL=URL MOTTE_TOKEN=... motte token create --principal you@example.test --scope write --repo native:REPO
```

The command prints the token once. Git sends it as the password:

```
git clone https://you:TOKEN@URL/git/native/REPO.git
```

`motte token list` shows the tokens and `motte token revoke ID` revokes one. `motte repo create NAME` creates a repository for a token with the scope `admin`.

A deployment that trusts an OIDC issuer (`MOTTE_OIDC_*`) lets you sign in without a token. `MOTTE_OIDC_ISSUER=ISSUER MOTTE_OIDC_CLIENT_ID=ID motte login` runs the OAuth device flow, which any issuer with device support offers, and saves the token in your configuration directory with mode 0600. `git -c http.extraHeader="Authorization: Bearer $(motte login --print)" clone ...` uses it. An identity-aware proxy that signs a JWT in its own header, such as Cloudflare Access, is one configuration of the same verifier: set `MOTTE_OIDC_HEADER`, `MOTTE_OIDC_ISSUER`, `MOTTE_OIDC_AUDIENCE` and `MOTTE_OIDC_KEYS_URL` to its values.

The service serves TLS when `MOTTE_TLS_CERT` and `MOTTE_TLS_KEY` are set, and runs behind any reverse proxy or tunnel otherwise. [`docs/architecture.md`](docs/architecture.md) lists every setting.

## Contributing

The GitHub repository is a read-only mirror. Changes land in the canonical motte repository through [ward](https://github.com/majorcontext/ward), which mirrors its branches and tags to GitHub. Pull requests on GitHub cannot merge. Open an issue to propose a change.

A contributor with access to the canonical repository clones it as above, runs `ward check` (the checks of `.ward/checks.json`), pushes a branch with `git push origin my-change`, and runs `ward land REPO my-change`. `git push` never writes `main`: only `ward land` lands a branch on `main`.

Read [`docs/architecture.md`](docs/architecture.md) for the design and [`AGENTS.md`](AGENTS.md) before you change the repository. To measure a performance change on a host, see [Benchmarking](docs/operations.md#benchmarking-on-a-host).

## License

MIT. The `jj/` crate is Apache-2.0, because it adapts code from jj-lib.
