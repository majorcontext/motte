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

`motte repo move` gives a repository of this server a home on another motte server (`docs/architecture.md`, section Move to a home). The refs live there afterwards, and this server keeps the objects and serves the repository as before. The way back is a command of its own (see Take a repository back).

The way back checks the whole history, which counts each commit and each link to a parent. It takes at most 1,000,000 of them together, and refuses a larger history. The move there refuses a ref with a larger history of its own, with the reason `history_too_large`. It does not see refs that pass the limit only together, and the history can grow at the home. So count them before the move, in a clone that has every branch and tag:

```bash
git rev-list --parents --all | wc -w
```

Before the first move:

1. Replace every replica of both servers with one release that is newer than v0.77.0. An older replica ignores the hold, so it can move a ref in the last step, and it acts as the home after the switch. The command stops when a replica answers that it does not know the move, but it cannot see each replica: check them.
2. Set up the home as in Keys of other servers: `MOTTE_AUDIENCE` and the key of the class `server` there, and `MOTTE_HOMES` here. Add the repository to the list of the key with `motte key repos`.
3. Have one key for each server that it trusts for the scopes `operator` and `read`. They must be two different keys: a server could use a grant that it gets at any other server that trusts the same key. The command refuses one key for both.
4. If the repository has refs under `refs/upstream/`, decide that they stay behind (`--without-upstream`).

The time of a first move grows with the square of the number of refs: it writes one ref at a time, and each write reads the whole list of refs of the home. Measured with both servers in one process: 14 to 23 milliseconds for each ref, so 1 to 2 minutes for 4,097 refs. Between two real servers each ref also takes the time of its round trips. A first move of more than 4,096 refs has no test from end to end; a second move and a way back of so many have one.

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
4. It reads the refs through this server once more, which now asks the home, and compares them with the ones of the switch. It names each ref that differs, is missing or is new. A push after the switch does that. In a rare case it is a branch that was deleted during the move and came back at the home: delete it again. It also reads the protected and the fixed refs of the home, prints them, and names a list that is not the one of the switch. Each difference makes the command exit with 1, and the switch is done all the same.

After the command has ended:

1. **Take a new backup of both servers**, on each one the database first and then the objects. An older backup brings the state from before back, and then both servers can take pushes (see Back up a home, and restore it).
2. Read `GET /v1/repos/PATH` at both servers: exactly one of them, here this server, shows `home`.

A run that ended in a hold can leave the rules of here at the home, where they stop the next copy. The next run removes them, in a hold of its own, and sets them again in the last one. The command changes the rules of the home only in a hold, and only when they are empty or the ones of here. With other rules at the home it stops, names them and changes nothing: find out who set them and remove them at the home. This also happens when somebody changed the rules here after a run that was cut.

**Do not change the protected or the fixed refs at the home before the command has ended.** The command reads the rules of the home and then replaces them. A change by another operator between the two is lost, and the command does not report it: the home has the rules of this server afterwards. If someone may have changed them during the move, read both lists at the home after it (`GET /v1/repos/{repo}/protected-refs` and `/fixed-refs`) and set the missing rule again.

When a push or a land comes in between, it ends the hold and tries again. One run has at most 3 holds. Then it stops, and the repository works here as before.

A run can stop at any point. Run the same command again: it goes on from there, and says so when the switch was done already. After a run that was killed in a hold, or that got no answer to a change of the rules, the writes work again within 60 seconds. The command never changes a ref at the home that the move did not put there: it stops with `vcs_home_move_refused` and the name of the ref. Find out who wrote it before you do anything else.

One step of a move runs at a time. When the home gave no answer to a write, or a run was killed in a pass, the write can still arrive for a short time. Until then `motte repo move` and `motte repo abandon-move` stop with the reason `step_runs` and a time, at most 2 minutes ahead. Nothing is lost: run the command again after that time.

`motte repo abandon-move PATH` gives a move up before its switch. It changes nothing at the home and prints the refs that stay there. Do not use it to pause: without a hold a move stops nobody, and another move to the same home needs a repository there that is as its create left it.

## Take a repository back

`motte repo move --back` makes this server the home of a repository again (`docs/architecture.md`, section Return from a home). The other server closes its copy first, and only then this server opens. So two servers never take writes for one repository. **Between the close and the open nobody can write the repository.** That time is a few calls long, unless the command stops there: then it lasts until somebody runs the command again.

Before you start:

1. Replace every replica of both servers with one release that has this command. An older replica of the home ignores the hold, and a replica of this server that does not know the way back can still send its reads and pushes to the closed home.
2. Have the two operator keys of the way there, one for each server, with the scopes `operator` and `read`.
3. Do not change the key that this server uses at the home (`MOTTE_HOMES`) until the command has ended. The home closes towards this key alone.
4. Look at the protected and the fixed refs of the home. They win: the open replaces the lists of this server with them. The command prints both when they differ, before it stops any write.

Then run, on the side of the server that takes the repository back:

```bash
MOTTE_URL=https://here.example motte repo move --back \
  --key here.pem --kid HERE_KID \
  --home-url https://home.example --home-key home.pem --home-kid HOME_KID \
  --no-rollback PATH
```

The steps:

1. It starts the move back at the home, towards the key of this server.
2. It sends passes. Each one copies what this server lacks and proves that this server holds all that the refs at the home reach. People can go on to push. The first proof reads the whole history.
3. When a pass was complete within 15 seconds, it holds the writes at the home for at most 60 seconds, sends the last pass, prints that the home now closes, and closes it. When a push or a land comes in between, it ends the hold and tries again, at most 3 times.
4. It opens this server with the last refs and the rules of the closed home, prints `opened`, and compares the refs and the rules with the ones of the close. A push after the open makes a ref differ, and the command then exits with 1; the open is done all the same.

After the command has ended:

1. **Take a new backup of both servers**, on each one the database first and then the objects. An older backup brings the state from before back, and then both servers can take pushes (see Back up a home, and restore it).
2. Read `GET /v1/repos/PATH` at both servers: exactly one of them, here the old home, shows `home`.

Before and after the close the command prints itself in full, with the names of the key files and never what is in them. **When it stops without `opened`, run exactly that again.** A run that finds the home closed goes on with step 4, and a run that finds the work done says so. Before the close a stop changes nothing: the repository works at its home as before, and the writes work again within 60 seconds. To give the way back up before the close, run `motte repo abandon-move PATH` at the home.

While the home is closed and this server is not open, reads work: the closed home still answers the ref reads of this server. A push fails with 503 `vcs_home_unavailable` and the reason `closed`.

**Do not delete the closed copy at the old home before the command printed `opened`.** It has the only list of the last refs and rules. Better keep it also after that: it refuses every write, and a deleted path can never be used again at that server. A second move to that server needs this copy (see Move a repository to the same home again).

Refs under `refs/upstream/` take no part: the ones of this server stay as they are. The `id` of a land that the home did is unknown here, so do not repeat such a request: it is a new land.

### The key was lost after the close

The closed home answers only the key that it is closed towards. When this server lost that key between the close and the open, close the home towards a new key.

**First check that this server has not opened yet:** `GET /v1/repos/PATH` at this server must still show `home`. If it does not, stop here: the way back is done. The home cannot see whether this server opened. If it did, and the new key is in the hands of a third server, two servers take writes for one repository, and nothing joins them again. The home refuses a key with another principal, but it cannot know who holds the key.

Then:

1. Register a new key of the class `server` at the home, with the same principal, the scopes `read` and `write` and the repository in its list.
2. Run at the home, where `--not-opened` says that you did the check:

   ```bash
   MOTTE_URL=https://home.example MOTTE_TOKEN=... motte repo rekey --from OLD_KID --to NEW_KID --not-opened PATH
   ```

3. Put the new key into `MOTTE_HOMES` of this server, and run the `motte repo move --back` command again.

## Move a repository to the same home again

After a way back the other server keeps a closed copy of the repository. `motte repo move` with the flags of the first move finds this copy and opens it again (`docs/architecture.md`, section Move to a closed copy). Replace every replica of both servers with one release that has this command first. **When somebody deleted the closed copy, the repository can never go to that server again**, because the path of a deleted repository is never used a second time. So keep the copy.

The steps:

1. It permits the server of here to open the copy, for one hour, and renews this permit when it needs to. The permit lets the key of this server send objects and open the copy, and nothing else.
2. It sends passes. The copy proves that it holds all that the refs of here reach, and this server sends what it lacks. People can go on to push. The first pass can read the whole history at the copy.
3. When a pass was complete within 15 seconds, it holds the writes here for at most 60 seconds, sends the last pass, prints that nobody can push, asks the copy whether it would open, and switches.
4. It opens the copy with the refs and the rules of here, prints `opened`, and compares both as the first move does. A switch before the open means that two servers never take writes for one repository.

After the command has ended:

1. **Take a new backup of both servers**, on each one the database first and then the objects. An older backup brings the state from before back, and then both servers can take pushes (see Back up a home, and restore it).
2. Read `GET /v1/repos/PATH` at both servers: exactly one of them, here this server, shows `home`.

**Between the switch and the open nobody can push.** Reads work, and this server has everything. A push fails with 503 `vcs_home_unavailable` and the reason `opening`. That time is a few calls long, unless the command stops there. The command prints itself in full before the switch. When it stops without `opened`, run exactly that again: it gives a new permit first and goes on with step 4. Before the switch a stop changes nothing.

When the home does not answer between the switch and the open, bring it back and run the command again. **When it never comes back, no command of this release makes the repository writable again.** A developer must do that. Do not change the database by hand: a home that comes back later could take writes too.

## Back up a home, and restore it

The server of the home has the only list of the refs. Back it up, and restore it once as a test before you give it a real repository.

**Take the database first, and the objects after it.** The database names the files of the objects. The home deletes a file that it does not use any more only after `MOTTE_COMPACTION_GRACE` (default `1h`). So the whole time from the start of the copy of the database to the end of the copy of the objects must be shorter than that, with the wait between the two. If it can take longer, set a longer time on the home and restart it before you start the backup. Then each file that the copy of the database names is in the copy of the objects. In the other order, or after a longer time, the database can name files that the backup lacks. The home then seems to have a commit, and a read of it fails.

Take a new backup of both servers right after each move and each way back, as the last steps of these procedures say.

### A backup from before a move or a way back

Such a backup brings a server back that is the home once more, beside the other one. Both then take pushes for one repository, and nothing joins them again. This can happen to the old home after a way back, and to this server after a move there.

So start a restored server where only you can reach it, and read `GET /v1/repos/PATH` with an operator grant at both servers for each repository that ever moved. The answer has `home` when another server is the home:

- One of the two shows `home`: the state is right.
- Neither shows it: both are open.

When both are open:

1. **Keep the restored server away from people and machines, before anyone pushes to it.** Leave its address blocked, or stop it. No command of this release closes it.
2. The other server goes on as before. Do not run `motte repo move` in any form for this repository, and do not delete it at one of the servers.
3. Restore a backup from after the last move or way back, if there is one. Otherwise ask a developer.
4. When somebody pushed to the restored server already, read its refs before you stop it, so that a person can bring those commits over.

### After a restore

After a restore the home is as it was at the backup, and this server is not. To put it right:

1. Keep people and machines away from both servers until step 10. Read `home` at both servers as above.
2. Make a list of the refs as they must be, with the name and the commit of each one, and with the refs that were deleted after the backup. Do this before anyone reads through this server. Start with the two records in the database of this server: `home_tips` has the last tip that this server saw of each ref (see the query below), and `home_refs` has the last accepted commit of each guarded ref:

   ```sql
   SELECT name, commit_sha FROM home_refs WHERE repo = 'native:PATH' ORDER BY name;
   ```

   **Neither record is complete.** A push can succeed although the write of its record failed, so a record can have an older commit, or none. `home_refs` also keeps the last commit of a ref that was deleted or that has no guard any more. In `home_tips` a row with `gone_at` is a ref that was deleted, or one that is missing since the restore. Both can also agree and be old: a change of a guarded ref that this server refused, or that nobody read here, is in neither. So ask the people and look at the machines that pushed after the backup, here or at the home: their clones have the refs too. Where two sources differ: for a ref with a `forward` guard, take the commit that descends from the other one. For every other ref, ask the people who pushed it which commit is right, because a branch can go back on purpose.
3. Look at the other things that went back at the home: the protected and the fixed refs, and the keys. **A key that was revoked after the backup is valid again: revoke it again.**
4. **Restart every replica of this server.** A replica remembers what it sent to the home. A home of this release refuses a push that starts from a commit which it lost, and the replica then sends everything again. A home of an older release does not check that.
5. Write down the protected and the fixed refs of the home, with the changes since the backup, and the guards of this server. Then lift them, so that the refs can move: `PUT /v1/repos/{repo}/protected-refs` and `/fixed-refs` with an empty list at the home, and `motte repo guards --forward '' --fixed '' PATH` here. **Do this only while nobody else can reach the two servers.** A read of a guarded ref answers `vcs_home_ref_rewritten` or `vcs_home_ref_changed` until then. Do not run `motte repo accept` for it: that would take the old commit for the right one.
6. Push each ref of the list that is missing at the home, or that is at another commit there, through this server again: with `jj motte push`, or with `PUT /v1/vcs/refs/{name}` and the body `{"expect": GENERATION, "commit": COMMIT}` under a `node` grant of a workspace that has a claim here. `GENERATION` is the one that the home shows now, and 0 for a missing ref. A `git push` is refused, because the home is elsewhere. This server has each commit that it sent, and each one that a read of the ref brought. Another commit must come from a clone. Push again after a 503. Delete each ref that was deleted after the backup and is there again.
7. **Compare all refs of the home with the list, by name and by commit, also the names that are missing.** Go on only when they are the same, or when you know that a commit is lost.
8. Set the protected and the fixed refs of the home again, and then the guards of this server with `motte repo guards`.
9. Read all refs through this server. An error names a guarded ref that is at another commit than the one that this server last accepted. Look at the list of step 2 again. When the commit at the home is the right one, because the ref was changed on purpose or its newer commit is lost, accept it with the command of the message. Otherwise go back to step 5 for this ref. **One read names one ref only: read all refs again after each accept, and go to step 10 only when the read succeeds.** This read does not replace step 7: it says nothing about a ref that is missing or that has no guard.
10. Let people in, and tell them to read the refs again. Restart the clients that keep a generation of a ref. The home gives the numbers after the backup a second time, so an old number can match a new commit and replace it.

A commit that was written at the home after the backup, and never read or pushed through this server, is lost unless a clone has it.

## A home is lost for good

This server keeps the objects of each commit that it read or pushed, and the last tip that it saw of each ref. It still answers reads of the commits that it holds. It answers no read of a ref, and it takes no push.

**No command of this release makes this server the home without the old one. A developer must do that.** Do not change the database by hand: when the old home comes back, both servers take writes for one repository, and nothing joins them again.

First try to bring the home back from its backup (see above). A home that comes back needs its database, its objects, and the same public URL. The key of this server is in its database.

When that is not possible, do this before the developer starts:

1. Make sure that the lost home cannot come back by itself. This server cannot stop people and machines that have a key of their own there. Remove its name from DNS or block its address, and stop or delete its server at the provider.
2. Remove the home from `MOTTE_HOMES` of this server and restart every replica.
3. Do not delete the repository here. The delete also removes the objects and the last tips.
4. Save the last tips from the database of this server:

   ```sql
   SELECT name, commit_sha, generation, seen_at, gone_at FROM home_tips WHERE repo = 'native:PATH' ORDER BY name;
   ```

What this list can and cannot tell:

- A ref that moved at the home, and that nobody read or pushed through this server after that, has an older tip here. `seen_at` is the time when this server recorded the tip, not the time of the last answer. On SQLite and D1 it counts microseconds since 1970.
- The list is not complete. This server records a tip after its answer, without making the request wait or fail, so a tip can be missing or older although the push succeeded. Compare it with `home_refs` (see After a restore) and with the clones of the people.
- A row with `gone_at` is a ref that the home no longer had.
- A tip that came only from a list of refs can name a commit that this server does not hold.
- The list does not say which refs the home protected or fixed. The guards of this server (`motte repo guards`) are its own.

## Benchmarking on a host

`motte-loadtest bench` needs a Linux host with Docker, `gcloud` and a bucket. It makes none of them. One way to make them:

```
gcloud iam service-accounts create bench --project P
gcloud storage buckets create gs://B --project P --location us-central1 --uniform-bucket-level-access --public-access-prevention
gcloud storage buckets add-iam-policy-binding gs://B --member=serviceAccount:bench@P.iam.gserviceaccount.com --role=roles/storage.objectAdmin
gcloud compute instances create bench-1 --project P --zone us-central1-a --machine-type n2-standard-16 --image-family debian-12 --image-project debian-cloud --boot-disk-size 200GB --boot-disk-type pd-ssd --service-account bench@P.iam.gserviceaccount.com --scopes storage-rw
```

Install Docker on the host, copy two builds of `motte` (static, Linux) and one of `motte-loadtest`, and run `motte-loadtest bench pairs -a motte-old -b motte-new -bucket B -key motte.key -c 64 -n 4 -docker "sudo docker"`. Delete the host, the bucket and the service account when the measurement ends. `docs/architecture.md` "Load test" describes the commands.
