# Operations

## Create a repository

`motte repo create [--owner OWNER] NAME` creates a native repository and prints its path. The default owner is `operator`. With `--path PATH` the repository gets that path, and a repeat with the same values changes nothing.

A control plane that claims workspaces on a repository sends an owner in each claim. The claim fails with `vcs_repo_forbidden` when the owner of the repository row is another one. So create a repository that a control plane uses with `--owner` set to the owner that the control plane sends, for example `motte repo create --owner owner_operator NAME`.

## Device keys and the audit trail: upgrade and rollback

The release that adds the key registry and the audit trail runs beside the release before it, because its migrations only add tables and a column. A replica of the older release writes no audit row, refuses every registered key, ignores `on_behalf`, and issues a per-user token without the limit of 24 hours. So the guarantees hold only when no older replica runs.

To upgrade: replace every replica first. Then register device keys, and only then let a control plane send `merge` grants with `on_behalf`. Issue no per-user token during the upgrade.

To roll back: stop the callers that send `on_behalf` or use registered keys, and wait until no land is queued, because an older leader ends a queued land without its audit row. Issue no per-user token while the older release runs. The registry and the audit rows stay, and the next upgrade reads them.

## Repository homes: upgrade and rollback

A repository can have its home, the server that owns its refs, on another motte server (`docs/architecture.md`, section Home of a repository). In this release a server only records the home and refuses the refs, the lands and the git routes of such a repository. It does not read from the home yet: the reads exist (section Reads from the home), and no option turns them on.

To upgrade: replace every replica first. Then set `MOTTE_HOMES`, and only then create the first repository with a home:

```
motte repo create --owner OWNER --path PATH --home SERVER --no-rollback NAME
```

This create is the point of no return, so the command needs `--no-rollback`. The release before this one ignores the home: a replica of it would act as the home, and would move refs of the repository that the real home never sees.

To roll back before the first repository with a home: remove `MOTTE_HOMES`, then replace the replicas. The empty column stays and the older release ignores it. After the first repository with a home, do not roll back below this release. `GET /v1/repos` shows `home` on each repository that has one.

## Keys of other servers

The server that is the home of a repository trusts the other server by a registered key (`docs/architecture.md`, section Keys of other servers). On the home:

1. Replace every replica. An older replica refuses these keys.
2. Set `MOTTE_AUDIENCE` to the public URL of the home.
3. Register the public key of the other server, with each repository that it may use: `motte key add --principal SERVER --public-key FILE --class server --scope read --scope write --repo native:PATH`.
4. On the other server, give the entry of `MOTTE_HOMES` the same URL text and the kid that the command printed.

To let the other server use one more repository, or one less, replace the whole list: `motte key repos --repo native:PATH --repo native:OTHER KID`. `motte key list` shows the list of now. A replica of the home uses the new list after its next successful reload of the registry: the one that served the command normally at once, every other one within 5 seconds. A replica that cannot read the registry keeps the old list for up to 60 seconds, then refuses every key. Until its reload, a replica answers 401 for a repository that joined the list and still accepts one that left it. For a repository that joins, wait for the reload before the other server uses it.

To change the public URL of the home, change both sides: the grants name one URL, and the home accepts one. First make the home answer at the new URL as well as at the old one. Then set `MOTTE_AUDIENCE` on the home to the new URL, and right after it the `url` of `MOTTE_HOMES` on the other server. Between these two changes the home answers 401 to the other server, so its reads of refs and its pushes fail, and they work again after the second change. Remove the old URL last.

To roll back the home below the release that has these keys: the older release refuses them, and the other server cannot reach the home until the upgrade. The keys stay in the registry.

## Benchmarking on a host

`motte-loadtest bench` needs a Linux host with Docker, `gcloud` and a bucket. It makes none of them. One way to make them:

```
gcloud iam service-accounts create bench --project P
gcloud storage buckets create gs://B --project P --location us-central1 --uniform-bucket-level-access --public-access-prevention
gcloud storage buckets add-iam-policy-binding gs://B --member=serviceAccount:bench@P.iam.gserviceaccount.com --role=roles/storage.objectAdmin
gcloud compute instances create bench-1 --project P --zone us-central1-a --machine-type n2-standard-16 --image-family debian-12 --image-project debian-cloud --boot-disk-size 200GB --boot-disk-type pd-ssd --service-account bench@P.iam.gserviceaccount.com --scopes storage-rw
```

Install Docker on the host, copy two builds of `motte` (static, Linux) and one of `motte-loadtest`, and run `motte-loadtest bench pairs -a motte-old -b motte-new -bucket B -key motte.key -c 64 -n 4 -docker "sudo docker"`. Delete the host, the bucket and the service account when the measurement ends. `docs/architecture.md` "Load test" describes the commands.
