# motte

motte is a version control store and a set of virtual workspaces for coding agents. It is built on [jj](https://github.com/jj-vcs/jj).

- **Lazy-loaded workspaces.** On Linux, and on macOS 27 from a source build, a workspace shows the full tree of a commit with no clone and no sparse checkout. The daemon fetches the content of a file when a process reads it.
- **Workspaces that you can restore on another machine.** motte stores the history and the snapshots of each workspace, so the saved state does not depend on one disk.
- **Built for large repositories.** One repository can be large, and many clients can clone, fetch and push at the same time. The design target is tens of millions of objects in one repository.

## Quickstart

This runs motte on one Linux machine with SQLite and a directory. It needs `git`, FUSE, `curl`, `jq` and [Go 1.27.4 or newer](https://go.dev/dl/). The mount step needs root. `motte keygen` writes the private key to standard output, so the quickstart creates each key file under `umask 077`: a key file that other users can read lets them mint grants. Every grant lives 60 seconds; `motte-vfsd` reads a key file and signs a new grant for each call to the store.

```
sudo apt-get install -y git curl jq fuse3
go install github.com/majorcontext/motte/cmd/motte@latest
go install github.com/majorcontext/motte/cmd/motte-vfsd@latest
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

## Run on Cloudflare

motte also runs on Cloudflare. A Container Worker runs `cmd/motte`, R2 holds the objects, and D1 holds the metadata through the `d1proxy` Worker. A Cloudflare Access application is in front of the service. OpenTofu creates the R2 bucket, the D1 database and the Access application, and wrangler deploys the Workers. See [`deploy/cloudflare/README.md`](deploy/cloudflare/README.md).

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

- A release ships the Linux daemon only. On macOS 27 the daemon serves a workspace through FSKit, but you build and sign the `Motte` app in `macos/` yourself. On other systems `motte-vfsd` prints a message and exits.
- On Linux the daemon mounts with FUSE and needs root, or a host that lets it read `trusted.*` file attributes.
- The service does not offer shallow fetches. Clone without `--depth`.
- An object is at most 16 MiB, except a large blob: it can be up to 256 MiB, and only through the blob routes. A blob over 256 MiB cannot be stored.
- One deployment serves one tenant. motte has no web interface, no review model and no user accounts. The caller decides who may do what.
- SQLite and a directory serve one service process. Several replicas need PostgreSQL or D1 and a shared object store.
- The service answers `/ready` only after it has loaded the pack indexes of every repository.

## Upgrading to 0.52

- `meta.LandStore` has a new method, `LandPendingPage(ctx, after, limit)`. A `meta.Store` that you implement outside this repository must add it. Without it, your code does not build.
- The method lists pairs of repo and ref that have a land that is not done. It lists them in order, by repo and then by ref. It lists at most `limit` pairs. The cursor `after` is exclusive. The zero pair starts at the first pair. A `limit` under 1 lists none.
- Keeping `LandPending` does not keep your source compatible. The stores for PostgreSQL, SQLite and D1 in this repository have the new method.
- New metric `motte_land_lease_wait_seconds`: the time that a land leader waited for a lease that another replica held. It shows contention. It is not the takeover time.
- New gauge `motte_kept_walks_last_cycle`: the number of kept walks and tree indexes that the last complete prune cycle read. It includes the objects that the prune kept.
- New counter `motte_kept_walks_pruned_total`: the delete calls that the bucket accepted during the prune. Two replicas that delete one object both count it. Use the gauge and the counter together to watch the backlog, not as an exact count.
- The prune of kept walks resumes where its time budget cut it. A cut no longer logs a warning for each walk.
- A tail compaction job has a time budget of 10 seconds.

## Upgrading to 0.51

- Maintenance runs by default. The service compacts packs, merges layers and deletes the retired pack and layer files after the grace (`MOTTE_COMPACTION_GRACE`, default 1 hour). To stop it, set `MOTTE_MAINTENANCE=pause` on every replica. A paused replica starts no new work. It does not bring back a file that a replica deleted before.
- The service refuses to start when `MOTTE_COMPACTION_GRACE` is less than 20 minutes.
- `MOTTE_COMPACTION` is deprecated. 0.51 and 0.52 read it (`true` is `on`, `false` is `pause`) and log a warning, and `MOTTE_MAINTENANCE` wins when both are set. 0.53 removes it. Use `MOTTE_MAINTENANCE=on` or `MOTTE_MAINTENANCE=pause`.
- Protected refs are numbered from 0.51. During a rolling deploy or a rollback, a 0.50 replica must not force-update or delete a protected ref, because it could give a position twice. Keep the window of mixed versions short. Do not roll back below 0.51 while the repositories have numbered refs.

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
