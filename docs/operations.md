# Operations

## Create a repository

`motte repo create [--owner OWNER] NAME` creates a native repository and prints its path. The default owner is `operator`. With `--path PATH` the repository gets that path, and a repeat with the same values changes nothing.

A control plane that claims workspaces on a repository sends an owner in each claim. The claim fails with `vcs_repo_forbidden` when the owner of the repository row is another one. So create a repository that a control plane uses with `--owner` set to the owner that the control plane sends, for example `motte repo create --owner owner_operator NAME`.

## Fixed refs: upgrade and rollback

The release that adds the fixed refs runs beside the release before it, because its migration only adds a column. A replica of the older release does not know the list, so it moves and deletes a fixed ref. Replace every replica first, and only then store the first list. After a rollback the list stays in the database and has no effect until the next upgrade.

## Device keys and the audit trail: upgrade and rollback

The release that adds the key registry and the audit trail runs beside the release before it, because its migrations only add tables and a column. A replica of the older release writes no audit row, refuses every registered key, ignores `on_behalf`, and issues a per-user token without the limit of 24 hours. So the guarantees hold only when no older replica runs.

To upgrade: replace every replica first. Then register device keys, and only then let a control plane send `merge` grants with `on_behalf`. Issue no per-user token during the upgrade.

To roll back: stop the callers that send `on_behalf` or use registered keys, and wait until no land is queued, because an older leader ends a queued land without its audit row. Issue no per-user token while the older release runs. The registry and the audit rows stay, and the next upgrade reads them.

## Repository homes: upgrade and rollback

A repository can have its home, the server that owns its refs, on another motte server (`docs/architecture.md`, section Home of a repository). A server with the home in `MOTTE_HOMES` reads the refs and the missing commits of such a repository from there (section Reads from the home), and passes the pushes of nodes on to it (section Pushes to the home). It refuses every other ref write, the lands and the git routes. The guards of the repository turn the reads on, and the create below sets them. A repository that an earlier release created with a home has no guards: every read of its refs answers `vcs_home_elsewhere` until an operator runs `motte repo guards`. Set up the key of this server at the home first (see Keys of other servers).

To upgrade: replace every replica first. Then set `MOTTE_HOMES`, and only then create the first repository with a home:

```
motte repo create --owner OWNER --path PATH --home SERVER --no-rollback --forward main --fixed 'refs/tags/*' NAME
```

This create is the point of no return, so the command needs `--no-rollback`. A release that has no repository homes ignores the home: a replica of it would act as the home, and would move refs of the repository that the real home never sees.

To roll back before the first repository with a home: remove `MOTTE_HOMES`, then replace the replicas. The empty column stays and the older release ignores it. After the first repository with a home, do not roll back below the first release that has repository homes. A release that has homes and no guards refuses the reads of the refs again. `GET /v1/repos` shows `home` on each repository that has one.

## Keys of other servers

The server that is the home of a repository trusts the other server by a registered key (`docs/architecture.md`, section Keys of other servers). On the home:

1. Replace every replica. An older replica refuses these keys.
2. Set `MOTTE_AUDIENCE` to the public URL of the home.
3. Register the public key of the other server, with each repository that it may use: `motte key add --principal SERVER --public-key FILE --class server --scope read --scope write --repo native:PATH`.
4. On the other server, give the entry of `MOTTE_HOMES` the same URL text and the kid that the command printed.

The create sets the guards of the repository: refs that the home may not move freely (see Guarded refs in architecture.md). Without `--forward` and `--fixed` these are `main` forward only, and `refs/tags/*` fixed. The command prints them. `motte repo guards --forward main --forward 'release/*' --fixed 'refs/tags/*' PATH` replaces both lists. An empty text (`--forward ''`) stands for none. A repeat of the create does not change the guards.

When a read answers `vcs_home_ref_rewritten` or `vcs_home_ref_changed`, the home moved a guarded ref where it may not go, and every list of the refs of that repository is refused until an operator decides. Ask the people of the home why the ref moved. If the move is right, run the `motte repo accept` command of the message. If not, put the ref back at the home: the next read answers again. The reason `unproven` means that the branch moved by more commits than one check walks, or that it was rewritten: compare the two commits before you accept.

To let the other server use one more repository, or one less, replace the whole list: `motte key repos --repo native:PATH --repo native:OTHER KID`. `motte key list` shows the list of now. A replica of the home uses the new list after its next successful reload of the registry: the one that served the command normally at once, every other one within 5 seconds. A replica that cannot read the registry keeps the old list for up to 60 seconds, then refuses every key. Until its reload, a replica answers 401 for a repository that joined the list and still accepts one that left it. For a repository that joins, wait for the reload before the other server uses it.

To change the public URL of the home, change both sides: the grants name one URL, and the home accepts one. First make the home answer at the new URL as well as at the old one. Then set `MOTTE_AUDIENCE` on the home to the new URL, and right after it the `url` of `MOTTE_HOMES` on the other server. Between these two changes the home answers 401 to the other server, so its reads of refs and its pushes fail, and they work again after the second change. Remove the old URL last.

To roll back the home below the release that has these keys: the older release refuses them, and the other server cannot reach the home until the upgrade. The keys stay in the registry.

## Move a repository to a home

`motte repo move` gives a repository of this server a home on another motte server (`docs/architecture.md`, section Move to a home). The refs live there afterwards, and this server keeps the objects and serves the repository as before. **There is no way back yet: no command makes this server the home again.**

The way back will need a check of the whole history, which counts each commit and each link to a parent. It takes at most 1,000,000 of them together, and refuses a larger history. Count them before the move, in a clone that has every branch and tag:

```bash
git rev-list --parents --all | wc -w
```

Before the first move:

1. Replace every replica of both servers with one release that is newer than v0.77.0. An older replica ignores the hold, so it can move a ref in the last step, and it acts as the home after the switch. The command stops when a replica answers that it does not know the move, but it cannot see each replica: check them.
2. Set up the home as in Keys of other servers: `MOTTE_AUDIENCE` and the key of the class `server` there, and `MOTTE_HOMES` here. Add the repository to the list of the key with `motte key repos`.
3. Have one key for each server that it trusts for the scopes `operator` and `read`. They must be two different keys: a server could use a grant that it gets at any other server that trusts the same key. The command refuses one key for both.
4. If the repository has refs under `refs/upstream/`, decide that they stay behind (`--without-upstream`).

Then run:

```bash
MOTTE_URL=https://here.example motte repo move --to SERVER \
  --key here.pem --kid HERE_KID \
  --home-url https://home.example --home-key home.pem --home-kid HOME_KID \
  --no-rollback --forward main --fixed 'refs/tags/*' PATH
```

The command signs a new grant for each call and sends it only to the server that it is for. `MOTTE_HEADERS_FILE` applies to this server and `MOTTE_HOME_HEADERS_FILE` to the home. The steps:

1. It creates the repository at the home, with the same path, name and owner, when it is not there.
2. It copies the refs in passes. People can go on to push here.
3. When a pass was complete within 15 seconds, it holds the writes here for at most 60 seconds. A push gets 503 `vcs_busy` and can be sent again; `jj motte push` waits by itself. In the hold it sends the last pass, compares the refs of both servers, sets the protected and the fixed refs of the home to the ones of here, and switches.
4. It reads the refs through this server once more, which now asks the home, and compares them with the ones of the switch. It names each ref that differs, is missing or is new. A push after the switch does that. In a rare case it is a branch that was deleted during the move and came back at the home: delete it again. It also reads the protected and the fixed refs of the home and names a list that is not the one of the switch. Each difference makes the command exit with 1, and the switch is done all the same.

A run that ended in a hold can leave the rules of here at the home, where they stop the next copy. The next run removes them, in a hold of its own, and sets them again in the last one. The command changes the rules of the home only in a hold, and only when they are empty or the ones of here. With other rules at the home it stops, names them and changes nothing: find out who set them and remove them at the home. This also happens when somebody changed the rules here after a run that was cut.

**Do not change the protected or the fixed refs at the home before the command has ended.** The command reads the rules of the home and then replaces them. A change by another operator between the two is lost, and the command does not report it: the home has the rules of this server afterwards. If someone may have changed them during the move, read both lists at the home after it (`GET /v1/repos/{repo}/protected-refs` and `/fixed-refs`) and set the missing rule again.

When a push or a land comes in between, it ends the hold and tries again. One run has at most 3 holds. Then it stops, and the repository works here as before.

A run can stop at any point. Run the same command again: it goes on from there, and says so when the switch was done already. After a run that was killed in a hold, or that got no answer to a change of the rules, the writes work again within 60 seconds. The command never changes a ref at the home that the move did not put there: it stops with `vcs_home_move_refused` and the name of the ref. Find out who wrote it before you do anything else.

One step of a move runs at a time. When the home gave no answer to a write, or a run was killed in a pass, the write can still arrive for a short time. Until then `motte repo move` and `motte repo abandon-move` stop with the reason `step_runs` and a time, at most 2 minutes ahead. Nothing is lost: run the command again after that time.

`motte repo abandon-move PATH` gives a move up before its switch. It changes nothing at the home and prints the refs that stay there. Do not use it to pause: without a hold a move stops nobody, and another move to the same home needs a repository there that is as its create left it.

## Benchmarking on a host

`motte-loadtest bench` needs a Linux host with Docker, `gcloud` and a bucket. It makes none of them. One way to make them:

```
gcloud iam service-accounts create bench --project P
gcloud storage buckets create gs://B --project P --location us-central1 --uniform-bucket-level-access --public-access-prevention
gcloud storage buckets add-iam-policy-binding gs://B --member=serviceAccount:bench@P.iam.gserviceaccount.com --role=roles/storage.objectAdmin
gcloud compute instances create bench-1 --project P --zone us-central1-a --machine-type n2-standard-16 --image-family debian-12 --image-project debian-cloud --boot-disk-size 200GB --boot-disk-type pd-ssd --service-account bench@P.iam.gserviceaccount.com --scopes storage-rw
```

Install Docker on the host, copy two builds of `motte` (static, Linux) and one of `motte-loadtest`, and run `motte-loadtest bench pairs -a motte-old -b motte-new -bucket B -key motte.key -c 64 -n 4 -docker "sudo docker"`. Delete the host, the bucket and the service account when the measurement ends. `docs/architecture.md` "Load test" describes the commands.
