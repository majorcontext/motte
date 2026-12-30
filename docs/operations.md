# Operations

## Create a repository

`motte repo create [--owner OWNER] NAME` creates a native repository and prints its path. The default owner is `operator`. With `--path PATH` the repository gets that path, and a repeat with the same values changes nothing.

A control plane that claims workspaces on a repository sends an owner in each claim. The claim fails with `vcs_repo_forbidden` when the owner of the repository row is another one. So create a repository that a control plane uses with `--owner` set to the owner that the control plane sends, for example `motte repo create --owner owner_operator NAME`.

## What a read credential reads

A read credential of a repository reads the whole repository. That holds for a `read` grant, a registered key with `read`, a token of a person and a git client that fetches, and so for every visitor of a site that serves the repository with such a key.

- It lists the stored refs with their commits, also the refs of workspaces and of topics that are not landed (`GET /v1/vcs/refs`, and the ref list of a git fetch).
- It reads every object that the repository stores when it has the id: a commit, a tree, a blob, a file by its path, a fetch with `want`, and a search of the commit. A ref is not needed for that. The objects of a ref that was deleted, of history that a forced push replaced, and of an upload that no ref names stay readable in this way; no list gives their ids, but a reader that saw the ref before keeps them.
- There is no private ref and no private path in a repository.

So a secret that was pushed to a repository with readers is known: delete of the ref or a new history does not take it back. Replace the secret (rotate the key, the token or the password) and then remove it from the files.

## A new replica does not start: a migration waits for a lock

A new replica with PostgreSQL runs the migrations before it serves. When another transaction keeps a table that a migration changes, the replica logs `a migration waits for a lock that another transaction holds` with the name of the migration, and tries again until it gets the lock. The replicas that run already go on serving, with short waits on that table. When the startup probe ends the pod, the next one goes on with the migrations that are not done.

Find the transaction, and wait for its end or end it. Run the query as a superuser or as a role with `pg_read_all_stats`, because another role does not see the transactions of other users:

```sql
SELECT pid, now() - xact_start AS age, state, left(query, 80) AS query FROM pg_stat_activity WHERE xact_start < now() - interval '5 seconds' ORDER BY xact_start;
```

A dump holds every table that it reads until it ends. An autovacuum with `to prevent wraparound` in its query must finish.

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

To change the public URL of the home, change both sides: the grants name one URL, and the home accepts one. First make the home answer at the new URL as well as at the old one. If a signer sends `aud` with another key, such as an operator or a node grant, turn that off and wait until its last grant with `aud` ended, because the home refuses the old URL from the next step on; turn it on again with the new URL at the end. Then set `MOTTE_AUDIENCE` on the home to the new URL, and right after it the `url` of `MOTTE_HOMES` on the other server. Between these two changes the home answers 401 to the other server, so its reads of refs and its pushes fail, and they work again after the second change. Remove the old URL last.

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
5. Prepare the release job and the mirror, when there are any (see Release tags and mirrors).

A first move writes one ref at a time, and its time grows with the square of the number of refs: about 1 to 2 minutes for 4,097 refs with both servers in one process, and more between two real servers.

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

When the command has ended, take a new backup of both servers (see Back up a home, and restore it).

A run that ended in a hold can leave the rules of here at the home, where they stop the next copy. The next run removes them, in a hold of its own, and sets them again in the last one. The command changes the rules of the home only in a hold, and only when they are empty or the ones of here. With other rules at the home it stops, names them and changes nothing: find out who set them and remove them at the home. This also happens when somebody changed the rules here after a run that was cut.

The command stops before it changes anything when a protected pattern of this server starts with `refs/heads/`: such a pattern matches no branch, and the home refuses it. Remove it here, or set it without `refs/heads/`, and run the command again.

**Do not change the protected or the fixed refs at the home before the command has ended.** The command reads the rules of the home and then replaces them. A change by another operator between the two is lost, and the command does not report it: the home has the rules of this server afterwards. If someone may have changed them during the move, read both lists at the home after it (`GET /v1/repos/{repo}/protected-refs` and `/fixed-refs`) and set the missing rule again.

When a push or a land comes in between, it ends the hold and tries again. One run has at most 3 holds. Then it stops, and the repository works here as before.

A run can stop at any point. Run the same command again: it goes on from there, and says so when the switch was done already. After a run that was killed in a hold, or that got no answer to a change of the rules, the writes work again within 60 seconds. The command never changes a ref at the home that the move did not put there: it stops with `vcs_home_move_refused` and the name of the ref. Find out who wrote it before you do anything else.

One step of a move runs at a time. After a lost answer or an interrupted pass, `motte repo move` and `motte repo abandon-move` can stop with `step_runs`. Run the command again after the time it gives, at most 2 minutes ahead.

This wait lets the grant expire. It does not cancel a write the home already accepted. A late create can restore a deleted branch. A late update or deletion can still affect a ref whose generation has not changed. Even the final comparison cannot detect a write that takes effect later. After an interrupted move, check the refs at the home against the intended tips. Delete a branch that came back or push the intended commit again as needed.

`motte repo abandon-move PATH` gives a move up before its switch. It changes nothing at the home and prints the refs that stay there. Do not use it to pause: without a hold a move stops nobody, and another move to the same home needs a repository there that is as its create left it.

### Release tags and mirrors

**After the move this server refuses every git command for the repository**, also a fetch and a push of a branch. Git prints:

```
remote: the home of the repository is the server "SERVER": use its refs, lands and git routes on that server
fatal: unable to access '...': The requested URL returned error: 409
```

`jj motte push` goes on to work here, but it pushes no tags. So a release tag goes straight to the home with git, and a read of the refs here then shows it:

```bash
git push https://home.example/git/native/PATH.git refs/tags/NAME
```

- The credential: a `merge` grant of the home with `repo` `native:PATH` and `refs` `["refs/tags/v*"]`, or the one tag. It is the password, with any user name. It can read the repository, and it can write no ref that `refs` does not match. A grant lives for at most one minute, so each push needs a new one. A `write` grant is wider: it can move every ref that is not protected.
- Who signs it: the holder of a private key whose public key is in `MOTTE_TRUSTED_KEYS` of the home with the scope `merge`. No other server trusts that key. **It signs for every ref of every repository of the home, because the list limits a key only by scope. So do not give it to the release job.** A service of the operator holds it, checks which job asks and for which tag, and answers with the grant. The job holds only what the service needs to know it. No `motte` command signs a `merge` grant: the service uses `grant.Signer` of the Go package `grant`.
- Keep `refs/tags/*` in the fixed refs of the home, and out of the protected ones. A fixed tag can be created and never moved or deleted. When a protected pattern matches the tag, the home refuses an annotated tag to every grant.
- People: only a job can push a release tag for now. A person never holds a `merge` grant, and gets no key at the home beside the one here: the grants of people do not name the server that they are for, so one server could use them at the other.

A mirror copies the refs of a motte server to another git host. **After the move the one on this server stops without an error**: `GET /v1/events` and the subscriptions here have no event for a push to the home, of a tag or of a branch. The home has them all. So the mirror must read the home, with its own key there:

1. Before the move, prepare the mirror of the home, and do not start it. During the move the home has only a part of the refs, and a mirror that starts then can delete or move back refs at the other host.
2. Right before you run `motte repo move`, take the repository out of the mirror of this server, and check that the mirror does not name it any more. A mirror that served only this repository must also be gone from `GET /v1/subscriptions` of this server; `DELETE /v1/subscriptions/{id}` removes one that is left.
3. Check that the move has ended: `motte repo state PATH` exits with 0 and says that this server passes pushes on to the home. With each other answer do not start a mirror. The exit code of `motte repo move` alone does not say it: it is 1 also after a switch that is done, when a ref differs.
4. Start the mirror of the home, and let it compare all refs once. Then push a test branch, and look for it at the other host, before the next release.

The same is true for each other service that waits for the events of the repository or lands changes. When you take the repository back, do these steps in the other direction.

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

When the command has ended, take a new backup of both servers (see Back up a home, and restore it).

Before and after the close the command prints itself in full, with the names of the key files and never what is in them. **When it stops without `opened`, run exactly that again.** A run that finds the home closed goes on with step 4, and a run that finds the work done says so. Before the close a stop changes nothing: the repository works at its home as before, and the writes work again within 60 seconds. To give the way back up before the close, run `motte repo abandon-move PATH` at the home.

While the home is closed and this server is not open, reads work: the closed home still answers the ref reads of this server. A push fails with 503 `vcs_home_unavailable` and the reason `closed`.

### A guarded ref would go back

The command stops with the reason `ref_goes_back` when a guarded ref would lose commits: one of the servers can have come back from a backup. It prints each ref with the commits, and the command that accepts it. Before the close or the switch nothing has changed and people can work. When only the open finds it, the command says first that nobody can push.

For each ref, find out why it goes back. When commits were lost, do not accept: a developer must look first. When people moved or deleted the ref on purpose, run its `motte repo accept` command at the server that the output names, and then the same command again. Refs without a guard do not stop the command. It prints the ones that go back or away before it stops any write; a branch that somebody rewrote or deleted is normal there.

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

## See the state of a repository

`motte repo state` asks both servers what they have, and says who can write the repository and what to do. It only reads.

```bash
MOTTE_URL=https://here.example motte repo state \
  --key here.pem --kid HERE_KID --home-url https://home.example --home-key home.pem --home-kid HOME_KID PATH
```

It exits with 0 when people can work and nothing is left to do, and with 1 for each other state. It prints the public URL of each server: check that they are the two servers that you mean. It says `I cannot tell` and names no command when a server does not answer, runs an older release, is not at the URL that `MOTTE_HOMES` of this server has for the home, or changes during the read: solve that first, then run it again.

The first row that fits counts. HOME stands for the name of the home.

| This server | The other server | Who takes pushes | What to do |
| --- | --- | --- | --- |
| no repository | each state | The command says it. | A move from here is not possible. When this server had the repository once: Keep both servers closed to people, and ask a developer. |
| each state, with a hold at one of the two | each state | The command says it. | A move holds writes for at most 60 seconds. Run this command again after that. |
| home, with a first move that did not switch | home, without a move | Both servers take pushes. | This can be a first move that was cut: run `motte repo move --to HOME` again. This holds only when neither server came back from a backup. When one did, or you do not know: Keep both servers closed to people, and ask a developer. |
| home, in each other case | home | Both servers take pushes. | No command joins them. Keep both servers closed to people, and ask a developer. |
| home | home elsewhere, and the copy there is not open yet | This server takes pushes, and the other one does not. | The other server did not finish a move to its home. Run this command from there, with MOTTE_URL of that server. This holds only when neither server came back from a backup. When one did, or you do not know: Keep both servers closed to people, and ask a developer. |
| home, with a move that did not end | no repository, or a closed copy | This server takes pushes, and the other one does not. | The move to HOME changed nothing here. People can work, unless a server came back from a backup. |
| home | no repository, or a closed copy | This server takes pushes, and the other one does not. | People can work, unless a server came back from a backup. |
| home elsewhere | no repository | No server takes pushes now. | Restore the server HOME from another backup. Without one: Keep both servers closed to people, and ask a developer. |
| home elsewhere, and the copy there is not open yet | home | The other server takes pushes, and this one has none of its own. | The copy at HOME did not open, as far as this server knows, so it passes no push on: run `motte repo move --to HOME` again. This holds only when neither server came back from a backup. When one did, or you do not know: Keep both servers closed to people, and ask a developer. |
| home elsewhere, and the copy there is not open yet | a closed copy | No server takes pushes now. | The copy at HOME did not open, as far as this server knows, so it passes no push on: run `motte repo move --to HOME` again. This holds only when neither server came back from a backup. When one did, or you do not know: Keep both servers closed to people, and ask a developer. |
| home elsewhere | home | The other server takes pushes, and this one has none of its own. | This server passes pushes on to HOME. People can work, unless a server came back from a backup. |
| home elsewhere | a closed copy | No server takes pushes now. | The home HOME is closed: run `motte repo move --back`, which opens this server. It stops when a guarded ref would go back. This holds only when neither server came back from a backup. When one did, or you do not know: Keep both servers closed to people, and ask a developer. |

**Ask a developer** also means: keep both servers closed to people until the developer has looked. No server can see that it came back from a backup, so the command cannot see it either. When `motte repo move --back` stops because a guarded ref would go back, see A guarded ref would go back.

After a way back or a second move, the server that opened keeps the refs that this replaced, until its next open. The command says when there are some, and `GET /v1/repos/PATH/replaced-refs` lists them with their commits.

## Move a repository to the same home again

After a way back the other server keeps a closed copy of the repository. `motte repo move` with the flags of the first move finds this copy and opens it again (`docs/architecture.md`, section Move to a closed copy). Replace every replica of both servers with one release that has this command first. **When somebody deleted the closed copy, the repository can never go to that server again**, because the path of a deleted repository is never used a second time. So keep the copy.

The steps:

1. It permits the server of here to open the copy, for one hour, and renews this permit when it needs to. The permit lets the key of this server send objects and open the copy, and nothing else.
2. It sends passes. The copy proves that it holds all that the refs of here reach, and this server sends what it lacks. People can go on to push. The first pass can read the whole history at the copy.
3. When a pass was complete within 15 seconds, it holds the writes here for at most 60 seconds, sends the last pass, prints that nobody can push, asks the copy whether it would open, and switches.
4. It opens the copy with the refs and the rules of here, prints `opened`, and compares both as the first move does. A switch before the open means that two servers never take writes for one repository.

When the command has ended, take a new backup of both servers (see Back up a home, and restore it).

**Between the switch and the open nobody can push.** Reads work, and this server has everything. A push fails with 503 `vcs_home_unavailable` and the reason `opening`. That time is a few calls long, unless the command stops there. The command prints itself in full before the switch. When it stops without `opened`, run exactly that again: it gives a new permit first and goes on with step 4. Before the switch a stop changes nothing.

When the home does not answer between the switch and the open, bring it back and run the command again. **When it never comes back, no command of this release makes the repository writable again.** A developer must do that. Do not change the database by hand: a home that comes back later could take writes too.

## Back up a home, and restore it

The home has the only list of the refs. Restore it once as a test before you give it a real repository.

**Copy the database first, and the objects after it.** The home deletes a file that it does not use any more after `MOTTE_COMPACTION_GRACE` (default `1h`). The time from the start of the first copy to the end of the second one must be shorter than that, else a commit in the database can lack its objects.

**Take a new backup of both servers after each move and each way back.** An older one brings the state from before back, and then both servers can take pushes.

### After a restore

Do these steps for each repository that has or had a home on another server. Here "ask a developer" also means: keep both servers closed to people until the developer has looked.

1. **Close both servers to people and machines** until step 9. Start the restored server where only you can reach it. Do not read refs through this server and do not accept a ref yet.
2. Run `motte repo state PATH`. It answers for two servers of which none was restored, so do not run a command that it names. Find the row that it means:

   | This server | The other server | After a restore |
   | --- | --- | --- |
   | home | no repository, or a closed copy | the other server was restored: go on with step 7. This server was restored: its refs are old, ask a developer |
   | home elsewhere | home | the home was restored: go on with step 3. This server was restored: go on with step 7 |
   | each other state | | restore a backup from after the last move or way back, and begin again. Without one, ask a developer |

3. Make a list of the refs as they must be: each name with its commit, and the refs that were deleted after the backup. Begin with the records in the database of this server, `home_tips` and `home_refs`, for the repository `native:PATH`. **Neither is complete, and both can be old.** So compare them with the clones of the people and machines that pushed after the backup. Where two sources differ, ask who pushed.
4. Restart every replica of this server: a replica remembers what it sent to the home. Write down the protected and the fixed refs of the home and the guards of this server **as they must be, with the changes since the backup**: the home has the lists of the backup again. When you do not know whether somebody changed them, ask a developer. Then lift them, only while nobody else can reach the servers: `PUT /v1/repos/{repo}/protected-refs` and `/fixed-refs` with an empty list at the home, and `motte repo guards --forward '' --fixed '' PATH` here.
5. Put each ref right that is missing at the home or is at another commit there, through this server. For a branch, in a clone that has the commit:

   ```bash
   jj motte fetch -b NAME
   jj bookmark set NAME -r COMMIT --allow-backwards
   jj motte push -b NAME
   ```

   Without the fetch the push is refused, because the clone remembers the commit that the home lost. For each other ref, such as a tag without a message, for a commit that only this server has, and for a ref that the push still refuses, such as a default branch that people rewrote, send `PUT /v1/vcs/refs/{name}` with `{"expect": GENERATION, "commit": COMMIT}` and a `node` grant of a workspace that has a claim here. GENERATION is the one that the home shows now, and 0 for a missing ref. Delete each ref that was deleted after the backup with `DELETE /v1/vcs/refs/{name}?expect=GENERATION` and the same grant: `jj motte push --delete` refuses the default branch and the start branch.

   An annotated tag cannot go through this server. Push it straight to the home from a clone that has it: `git push https://HOME/git/native/PATH.git refs/tags/NAME`. The password is a `write` grant of the home, with any user name. Add `--force` when the home has another tag of that name.

   For a ref under `refs/upstream/`, and for each other write that is refused and that these steps do not explain, **keep both servers closed to people and ask a developer**.

   Then compare all refs of the home with the list, by name and by commit; an annotated tag has the ID of the tag, not the one of its commit. A commit that no clone and no server has is lost: ask a developer.
6. Set the protected and the fixed refs of the home as in the lists of step 4, and then the guards of this server.
7. Put right what else went back at the restored server, whichever one it is. **A key or a user token that was revoked after the backup is valid again: revoke it again** (`GET /v1/keys`, `GET /v1/tokens`). A key can have the repositories of before. The protected refs, the fixed refs and, at this server, the guards (`motte repo guards`) are the ones of the backup: set the ones that must hold now. When you do not know what changed after the backup, ask a developer.
8. **The last check, on every path: read all refs through this server** (`GET /v1/vcs/refs`) while both servers are still closed. An error names one guarded ref that is not at the commit that this server accepted last, and both commits. Compare them:

   - You know that people meant this change: run the `motte repo accept` command of the message.
   - The commit at the home is wrong: go back to step 3.
   - **You cannot tell: do not accept. Keep both servers closed and ask a developer.** An accepted wrong tag looks like a right one to everybody.

   Read again until no error comes. Each other error goes to a developer.

   **A guarded ref that is gone gives no error**: it is only missing in the answer, and `motte repo state` does not compare refs. So ask the database of this server for the guarded refs that it accepted, and look for each name in the answer:

   ```sql
   SELECT name, commit_sha FROM home_refs WHERE repo = 'native:PATH' ORDER BY name;
   ```

   When people deleted a missing one on purpose, run `motte repo accept --from COMMIT_SHA --gone -- PATH NAME`. When it was lost, go back to step 3. When you cannot tell, keep both servers closed and ask a developer.

   Then take a new backup of both servers.
9. **Restart the clients that keep a generation of a ref, before you let people in.** The restored server gives the numbers after the backup a second time, so an old number can match a new commit and replace it. Then let people in, and tell them to run `jj motte fetch` before they push.

### A home that does not come back

This server still answers reads of the commits that it holds. It answers no read of a ref and takes no push. **No command of this release makes it the home without the old one: ask a developer.** Until then:

- Make sure that the lost home cannot come back by itself: block its address, and stop it at its provider.
- Do not delete the repository here, and do not change the database by hand. The objects and the last tips that this server saw (`home_tips`) are what the developer needs.

## Go back to 16 reads for each window of a blob stream

A window of a blob batch, of a blob stream or of a search reads 32 ranges of the packs at a time (`docs/architecture.md`, section Limits and memory). Other prefetches read 16. The signs that 32 is too many:

- The object store answers reads with throttling errors (429 or 503), or its read latency grows with the number of cold streams.
- The reads of one file take longer while streams run. `permit_wait_us` in the span of a read tells the two causes apart: when it grows, the reads wait for a permit of the service; when it stays near zero and `read_us` grows, the object store is slower.

There is no setting. The fast way back is to deploy the release before the change: the change touches no stored data and no wire format, so no other step is needed, and replicas of both releases run together. The lasting way is a release with `blobWorkers` in `internal/store/store.go` at 16; the reserve of permits can stay.

## Count the reads that a tree pack would save

`motte layout-plan` counts the pack reads that a cold blob stream makes for the small files (at most 64 KiB) of one commit: with the packs as they are, and with one more pack that holds these files in path order (a tree pack), which it makes in its memory. It also counts how fast such a pack grows old over the last 30 days of first parents, and how often a rule that builds it again above 5% of missing files, at most every 6 hours, would run. It changes nothing.

It needs two rights, on two machines if you want. The query needs `SELECT` on the columns `repo` and `body` of `pack_manifests`. The command needs to read an object by its key, for the objects below `repos/`: `storage.objects.get` on Cloud Storage, `s3:GetObject` on an S3 store, read access to the directory of a file bucket. It lists, writes and deletes nothing, calls no server, and does not connect to the database.

```
REPO='PREFIX:PATH'
psql -X -v ON_ERROR_STOP=1 -v repo="$REPO" -At "$READ_ONLY_URL" > manifest.json <<'SQL'
SELECT convert_from(body, 'UTF8') FROM pack_manifests WHERE repo = :'repo';
SQL
MOTTE_BUCKET_KIND=gcs MOTTE_BUCKET=BUCKET motte layout-plan -repo "$REPO" -commit SHA -manifest manifest.json
```

The query is for the PostgreSQL meta store. The D1 meta store holds the manifest in chunks in another table, and this section has no query for it.

Start the command at once after the query: maintenance deletes the files that a newer manifest replaced after `MOTTE_COMPACTION_GRACE`. Give a commit that is some minutes old, because the objects of a small commit are in the database until a drain moves them. When the command does not find an object, run the query and the command again, and then try an older commit.

The command reads the indexes, the commits and the trees, and then the small files, up to three times: today's stream, the files of an older commit, and the files that an older tree pack lacks. It keeps the contents in memory only and prints nothing of them. Its limits:

- 16 bucket reads at a time, `-max-reads` (default 100000) and `-max-bytes` (default 8 GiB). They count the reads of the command. When one of the two is reached, the error names the flag and its value; it cannot name the value that the plan needs. The client of the object store can repeat a read that fails, until `-timeout` (default 10 minutes) ends the command.
- A manifest of 64 MiB, an object of 512 MiB, tree packs of 1 GiB, 2^19 entries and 256 MiB in the trees of the commit, 2^22 entries in all trees that it reads, and 100,000 commits. Above one of them it stops without a report. A repository with native layers is refused.

For a made repository of 100,000 files in 1,200 packs it made 14,500 reads of 250 MB and took 0.8 GiB of heap. Give it 4 GiB of memory.

The report has only counts, and an error names neither a repository nor an object:

- `repository.*`: the layers, the packs and the objects in all packs, where a copy counts again.
- `commit.*`: the files of the commit and their bytes. `small_files_distinct` counts a content once, and `small_bytes_packed` is the size of these files in a tree pack, which holds no deltas.
- `today.*` and `tree_pack_fresh.*`: the pack reads and their bytes with the packs of today and with a tree pack of this commit. `pack_reads` is the sum of the four causes, which are those of the span of a read.
- `tree_pack_before_rebuild.*`: the same with the youngest tree pack that lacks more than 5% of the files.
- `age_*.missing`: the files that a tree pack of that age lacks. The command looks at one commit for each 6 hours, so the ages are not round.
- `history.*`: the first parents of the last 30 days. `rebuilds` is the builds after the first one. The walk ends at the first commit of the repository or after 1,000 commits in a row that are older than 30 days: `older_commits` is their number, so 1000 means that it did not see the commits before them. A commit with a date before that of its parent counts with the date of the parent, and one with a date after that of the given commit counts with the date of the given commit. `dates_moved` counts both: when it is not small against `commits`, do not use the ages and `rebuilds`.
- `bucket.*`: the reads that the command itself made.

The counts are not a time: a server makes 32 reads of a window at a time, and a range can already be in its cache. One stream reads all files here, while the client of a server can end a stream earlier. What the read-ahead drops, and so `miss_reads`, `demand_reads`, `pack_reads` and `pack_bytes`, depends on how fast the reads come back. These counts differ from run to run, and `miss_reads` is too high for a tree pack, whose reads take no time here. Run the command three times before you compare small differences.

## Benchmarking on a host

`motte-loadtest bench` needs a Linux host with Docker, `gcloud` and a bucket. It makes none of them. One way to make them:

```
gcloud iam service-accounts create bench --project P
gcloud storage buckets create gs://B --project P --location us-central1 --uniform-bucket-level-access --public-access-prevention
gcloud storage buckets add-iam-policy-binding gs://B --member=serviceAccount:bench@P.iam.gserviceaccount.com --role=roles/storage.objectAdmin
gcloud compute instances create bench-1 --project P --zone us-central1-a --machine-type n2-standard-16 --image-family debian-12 --image-project debian-cloud --boot-disk-size 200GB --boot-disk-type pd-ssd --service-account bench@P.iam.gserviceaccount.com --scopes storage-rw
```

Install Docker on the host, copy two builds of `motte` (static, Linux) and one of `motte-loadtest`, and run `motte-loadtest bench pairs -a motte-old -b motte-new -bucket B -key motte.key -c 64 -n 4 -docker "sudo docker"`. Delete the host, the bucket and the service account when the measurement ends. `docs/architecture.md` "Load test" describes the commands.
