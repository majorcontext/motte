# Deploy motte on Google Cloud

The module in `tofu/` runs one motte server in one Google Cloud project:

| Part | Service |
|---|---|
| `cmd/motte` in a container | one Compute Engine VM with Container-Optimized OS, in an instance group that replaces it when it fails |
| Metadata | Cloud SQL for PostgreSQL 17, private address only |
| Objects | one Cloud Storage bucket |
| HTTPS | global load balancer with a managed certificate for your domain, and Cloud Armor |
| Backup | daily backups and logs of Cloud SQL, and the soft delete of the bucket |
| Outside backup, optional | daily Cloud Run job that copies the database and the objects to an S3-compatible bucket outside Google |
| Alerts | Cloud Monitoring: the server is not ready, and no outside backup in 26 hours |

Every resource is in the one project. The module uses no shared network and nothing from the organization: no group, no role, no policy.

**Why not Cloud Run.** Cloud Run takes at most 32 MiB in an HTTP/1 request, and motte takes pushes of 65 MiB, packs of 96 MiB and blobs of 256 MiB over HTTP/1. It also stops a container that is not ready after 4 minutes, and a start of motte that runs migrations can take 10.

## Before the first apply

These steps need a person:

1. Make a project and link a billing account. You need the role Owner on the project for the apply.
2. Make a private bucket for the state, in this project, with versioning on. See [State](#state).
3. Decide whether you want a copy outside Google. Without `backup` the module makes none, and [some losses are then final](#what-google-alone-does-not-cover). For the copy, make the outside bucket, its lock and its key. See [The outside bucket](#the-outside-bucket).
4. Make a signing key for each client of the server with `motte keygen --public FILE` (`docs/architecture.md`, section Service), and give the module the public keys only.
5. Make a notification channel in Cloud Monitoring, and copy its name.

After the first apply:

6. Add the two records of the output `dns_records` to your DNS. The certificate becomes active some time after that, and the alert "server not ready" is on until then.
7. With the outside backup, put the key of the outside bucket into its secret. See [The outside bucket](#the-outside-bucket).
8. Restore once as a test. See [Backup and restore](#backup-and-restore).
9. Set `database_admin = null` and apply. See [Accounts](#accounts).

## The root module

Write a private root module that calls the module. The `ref` is a release tag or a full commit:

```hcl
terraform {
  required_version = ">= 1.11.0"

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "7.43.0"
    }
    random = {
      source  = "hashicorp/random"
      version = "3.9.0"
    }
  }

  backend "gcs" {
    bucket = "PROJECT_ID-tofu-state"
    prefix = "motte"
  }
}

provider "google" {
  project = "PROJECT_ID"
  region  = "us-east1"
}

module "motte" {
  source      = "git::https://github.com/majorcontext/motte.git//deploy/gcp/tofu?ref=v1.0.0"
  project_id  = "PROJECT_ID"
  hostname    = "motte.example.com"
  bucket_name = "PROJECT_ID-motte"
  motte_image = "ghcr.io/majorcontext/motte@sha256:DIGEST"

  # The account that runs the apply.
  database_admin = "user:you@example.com"

  trusted_keys = [
    { kid = "KEY_ID", key = "PUBLIC_KEY", scopes = ["operator", "read"] },
  ]

  # The addresses that the other motte server sends from.
  peer_source_ranges = ["192.0.2.10/32"]

  # Leave this out for no copy outside Google.
  backup = {
    endpoint = "https://ACCOUNT_ID.r2.cloudflarestorage.com"
    bucket   = "example-motte-backup"
  }

  notification_channels = ["projects/PROJECT_ID/notificationChannels/CHANNEL_ID"]
}

output "motte" {
  value = module.motte
}
```

The module works with OpenTofu and with Terraform, 1.11 or later, because the database password is an ephemeral value. CI tests it with OpenTofu 1.12, and its plans also with Terraform 1.15.5. This file writes `tofu`; with Terraform, write `terraform` in its place.

Both tools read the lock file of the root only, so the lock file of `tofu/` does not pin your providers. Keep the exact versions above, which this repository tests. Run `tofu get`, then `tofu providers lock -platform=linux_amd64 -platform=linux_arm64 -platform=darwin_arm64`, and commit the `.terraform.lock.hcl` that it writes. After that, use `tofu init -lockfile=readonly`.

**Make the lock file with the tool that you use.** OpenTofu and Terraform take the providers from different registries and with different checksums, so the lock file of one does not pin the providers of the other. Use one tool for one state.

### Inputs

| Name | Default | Meaning |
|---|---|---|
| `project_id` | required | project of every resource |
| `hostname` | required | public hostname; callers store `https://hostname` and no other address |
| `bucket_name` | required | object bucket; the exports bucket of the outside backup adds `-exports` |
| `motte_image` | required | container image, `NAME@sha256:DIGEST` |
| `database_admin` | required | account that runs the apply, `user:EMAIL` or `serviceAccount:EMAIL`; it becomes an administrator of the database; `null` removes it after the first apply |
| `trusted_keys` | required | public keys of `MOTTE_TRUSTED_KEYS` |
| `backup` | `null` | `null` makes no copy outside Google; else `endpoint` and `bucket` of the outside bucket; `region` (`auto`), `prefix` (`motte`) and `schedule` (`17 3 * * *`, UTC) |
| `database_backup_days` | `7` | how many daily backups Cloud SQL keeps, 7 to 90 |
| `object_soft_delete_days` | `7` | how many days the bucket keeps a deleted object, from `database_backup_days` to 90 |
| `region`, `zone` | `us-east1`, `us-east1-b` | place of the server and the database |
| `name` | `motte` | prefix of the resource names |
| `environment` | `{}` | more `MOTTE_` and `OTEL_` settings; no secret, and no setting that names a file |
| `server_count` | `1` | `0` stops the server and keeps the data |
| `maintenance` | `on` | `MOTTE_MAINTENANCE` |
| `machine_type` | `e2-medium` | 4 GB is the least memory that fits |
| `disk_size_gb` | `20` | boot disk; nothing on it must stay |
| `cos_image_family` | `cos-133-lts` | operating system of the VM |
| `rollout` | `1` | change it to replace the VM |
| `overlap_updates` | `false` | `true` starts the new VM before the old one stops |
| `database_tier` | `db-g1-small` | size of the database |
| `database_password_version` | `1` | raise it to make a new password |
| `deletion_protection` | `true` | protects the database and the buckets |
| `allowed_source_ranges` | `["*"]` | addresses that reach the server; `/ready` answers every address |
| `requests_per_minute` | `1200` | limit of one address |
| `peer_source_ranges` | `[]` | addresses with the higher limit |
| `peer_requests_per_minute` | `12000` | limit of one address of `peer_source_ranges` |
| `other_paths_backend` | `null` | backend service that gets the paths that motte does not serve; see The edge |
| `backup_image` | rclone 1.76.1 | image of the backup job, by digest |
| `notification_channels` | `[]` | channels of the alerts |

### Outputs

`url`, `dns_records`, `bucket`, `exports_bucket`, `database_instance`, `server_service_account`, `backup_job` and `backup_key_secret`. None is a secret. `exports_bucket`, `backup_job` and `backup_key_secret` are `null` without the outside backup.

## State

The state holds no private key and no password. OpenTofu makes the database password as an ephemeral value, writes it to Secret Manager and to the database, and keeps it in neither the plan nor the state. The key of the outside bucket never passes through OpenTofu.

The state does hold the names and addresses of every resource, the public keys, the `environment` map and the CA certificate of the database. Someone who can write it can make the next apply delete or replace resources. So keep it in a private, encrypted backend that only the people who apply can read: a Cloud Storage bucket with uniform access, public access prevention and versioning is one. Google encrypts it at rest.

## Accounts

| Account | Can do |
|---|---|
| `NAME-server` | read, write and delete objects in the object bucket; read the database password; write logs |
| `NAME-backup`, only with the outside backup | read the two buckets; read and export the databases of the project; read the key of the outside bucket |
| `NAME-scheduler`, only with the outside backup | start the backup job |

In the database, the user of the server owns its tables and can make new ones in its own database. It is no administrator: it cannot make users or databases. Cloud SQL makes each new user an administrator unless it gets another role, so the module first makes that role, as `database_admin` and through the Data API of Cloud SQL. Then it checks the rights of the user, also the ones that it gets through another role, and **the apply stops before it makes or replaces a VM when the user is an administrator or cannot make its tables**. Both steps run in every apply while `database_admin` is set, so `tofu plan` then always shows changes. The Data API lets an account with the right permissions of the project *and* a user in the database run SQL from outside the network; only `database_admin` has both.

**Only the setup of the database needs `database_admin`.** Each apply with it first deletes the record of the last check from the state, and writes a new one only after the check passed. Without `database_admin`, a plan needs that record for the same instance, database and user. After the first apply, set `database_admin = null` and apply: this removes the administrator from the database and turns the Data API off. Do not remove them by hand, because the next apply puts them back. Later applies work without them, also a new motte version and a new database password. They do not check the rights again: with no administrator left, nothing in the database can give the server more. Set `database_admin` again, for one apply, in these cases:

- The instance, the database or the server user is new or gone, or the last apply with `database_admin` stopped before the check passed. A plan without `database_admin` then fails. Do not use `-target`, because it leaves this test out.
- A release of this module changes a file `tofu/files/database-*.sql`.
- Somebody restored a Cloud SQL backup into the instance, made its database or user again by hand, or changed something in it as an administrator, for example as `postgres`. No plan can see this.

**When the first apply stops at `google_sql_provision_script.check`**, no VM exists yet and no data is at risk. Destroy nothing by hand: correct the cause and apply again. OpenTofu goes on from there, with the same password. Until then you pay for the database and the parts that exist. Read the error:

- A login error or a missing permission: `database_admin` is not the account that runs the apply, or its new rights are not active yet. Correct the input, or wait some minutes.
- `the user motte is an administrator of the instance`, or `permission denied to alter role`: Cloud SQL gave the user of the server more rights than the module asks for. Do not go around the check. `database_admin = null` does not help, because the plan refuses it until the check has passed. Report the error to this repository.
- `the user motte cannot make tables`: somebody removed its role. Run `gcloud sql users assign-roles motte --instance motte --type BUILT_IN --database-roles motte_app --project PROJECT_ID`, and apply again.

**When somebody deleted the whole instance**, each plan stops with the error 404 of Cloud SQL, because the provider still looks for its database and users. Take the ones that `tofu state list` shows (`google_sql_database.motte`, `google_sql_user.motte`, `google_sql_user.admin[0]`) out of the state with `tofu state rm`, set `database_admin` and `server_count = 0`, and apply. Then restore a [backup](#backup-and-restore) before you start the server again.

**A replacement deletes data.** `tofu apply -replace` of the database deletes it and makes an empty one, so stop the server and take a backup first. OpenTofu cannot replace the instance under the same name: it makes the new one first, and Cloud SQL refuses the second name. The apply then stops with the error 409, and the old instance stays as it is.

The export permission of the backup job comes from a custom role of the project, because the smallest predefined role that has it can also change the database. The VM has no public address and no open SSH port, and OS Login is on, so the organization policy `compute.requireOsLogin` can be on.

## The edge

- Only `/v1/`, `/git/`, `/health` and `/ready` pass. Every other path gets 404. `/metrics` needs no grant, so it stays inside the network.
- Rules run in this order: other paths, `peer_source_ranges`, `allowed_source_ranges`, `/ready` for every other address when `allowed_source_ranges` has limits, deny. A peer so meets only its own limit. The limits count per address and per Google region, and they are not exact.
- `other_paths_backend` puts a web site on the hostname of motte. It is the ID of a global backend service of the load balancing scheme `EXTERNAL_MANAGED` that you make in the same project. `/v1`, `/git`, `/health`, `/ready` and `/metrics`, with everything below the first two, stay with motte and its rules, and every other path goes to that backend. None of these rules protects it, so **it must have its own Cloud Armor policy**. Its pages have the same origin as motte in a browser, so use only a site that you trust.
- There is no listener on port 80, because git would send its credential in clear text before a redirect.
- The load balancer logs every request. The denied ones:

  ```
  resource.type="http_load_balancer" AND jsonPayload.statusDetails="denied_by_security_policy"
  ```

## Update motte

Nothing updates motte by itself: the server runs the digest of `motte_image` until you change it. Each change of the VM, also one of the operating system alone, goes by default in the safe order: **the old VM stops before the new one starts**. The service is away for some minutes, and longer when a migration takes long. `tofu apply` ends before that; watch the group with `gcloud compute instance-groups managed list-instances motte --zone ZONE`, and `/ready`.

A new release can bring a migration, and a migration does not go back. So take a backup of the last state before each new release:

1. Set `server_count = 0` and apply. Wait until `list-instances` shows no VM, which takes more than 5 minutes. The VM still takes pushes in that time, and after it nobody can push.
2. Run `gcloud sql backups create --instance motte --project PROJECT_ID`, and with the outside backup also the backup job. Check that they succeeded. Cloud SQL keeps this backup until you delete it, but the bucket keeps the deleted objects that it needs for `object_soft_delete_days` only.
3. Set the new `motte_image` and `server_count = 1`, and apply.

### Two servers at the same time

`overlap_updates = true` starts the new VM, waits until `/ready` has answered three checks in a row, normally about 60 seconds from the first to the last, and then drains and deletes the old one. The load balancer checks `/ready` by itself every 10 seconds, so it normally finds the new VM in this time, before the old one goes. This is a margin and not a guarantee: the group does not know what the load balancer has seen, and Google Cloud can take a newly added VM for healthy after a single answer. Two servers run together for some minutes.

`docs/architecture.md` says that a server applies the migrations under an advisory lock, "so replicas can start together" (section Service), and each feature that needs one release on every replica says so where it is described. **It gives no general promise for an old server that runs while a new one migrates.** So an update may overlap only when one of these is true:

- Both VMs run the same `motte_image`, as in an update of the operating system.
- The new release adds no file to `internal/meta/postgres/migrations`, and its release notes and the "Mixed versions", "Rollback" and "upgrade and rollback" paragraphs of `docs/architecture.md` and `docs/operations.md` do not forbid two releases together.

You can keep `overlap_updates = true` all the time if somebody reads these two conditions before each new `motte_image`. For a release that meets neither, set it to `false` in the same apply as the image.

A repair does not use this setting: the group replaces a VM that is dead, or that is not ready for 5 minutes, by itself.

### Go back one version

Set `motte_image` to the old digest and apply. Migrations only go up: the old server ignores the ones that it does not know, and the database keeps them.

**Do not go back when a migration of the new release dropped or changed something that the old one uses, or when a paragraph named above forbids it.** Two known ones: not below 0.51 when refs have numbers, and not below 0.55.0 when a repository has a native layer (`motte native-layers` exits with 0 when none has). Then the only way back is a [restore](#backup-and-restore) of the backup of step 2, and every push after it is lost.

### Update the operating system

Each new VM starts from the newest image of `cos_image_family`, and a running VM does not update itself. Change `rollout`, for example to the date, and apply: this replaces the VM in the safe order. Do it each month and for each serious vulnerability. Choose a newer LTS family before Google stops the support of this one.

Google also replaces the server certificate authority of the database from time to time. Apply after such a change, because the VM gets the CA certificate from the module.

### A new database password

Raise `database_password_version` by 1 and apply. This replaces the VM, and the new one reads the new password.

## The outside bucket

The outside backup is on when `backup` is set. Its job needs an S3-compatible bucket at another provider. This example uses Cloudflare R2:

```bash
npx wrangler r2 bucket create example-motte-backup
npx wrangler r2 bucket lock add example-motte-backup objects motte/objects/ --retention-indefinite
npx wrangler r2 bucket lock add example-motte-backup database motte/database/ --retention-days 90
npx wrangler r2 bucket lock add example-motte-backup complete motte/complete/ --retention-days 90
```

**R2 has no token that can write but not delete.** The narrowest one is "Object Read & Write" for the one bucket, and it can delete. The bucket lock is what protects the backup: it refuses each overwrite and each delete, also from this token, and only a token that can change the bucket settings can remove it. Give the job no such token. The job copies an object once and never again, so the lock of the objects has no end: with an end, the old objects would lose their protection first.

Put the key into the secret as an AWS credentials file. The file holds the key, so make it outside of every repository and delete it afterwards:

```ini
[default]
aws_access_key_id = ACCESS_KEY_ID
aws_secret_access_key = SECRET_ACCESS_KEY
```

```bash
gcloud secrets versions add motte-backup-key --project PROJECT_ID --data-file FILE
```

To replace the key, add a version. The job reads the newest one.

**What you delete in motte stays in the outside bucket for good**, also old history and deleted repositories. See [Remove data for good](#remove-data-for-good).

## Remove data for good

When the law or a leaked secret needs the removal of something. **Without the outside backup, leave out steps 2, 5 and 6.**

1. Make a leaked secret useless first: revoke it. A removal does not reach the clones.
2. Pause the daily backup, and wait until the second command shows no run that is still active:

   ```bash
   gcloud scheduler jobs pause motte-backup --project PROJECT_ID --location us-east1
   gcloud run jobs executions list --job motte-backup --project PROJECT_ID --region us-east1
   ```
3. motte never drops commits of a live repository, so delete the repository. PATH is its path, `repo_...`. When you still need it, first push it without the data as a new repository.

   ```bash
   MOTTE_URL=https://motte.example.com MOTTE_TOKEN=$(motte operator-grant --key FILE --kid KID) motte repo delete PATH
   ```

   **Repeat the command until it prints `deleted PATH` and not `deleting PATH`.** That takes at least `MOTTE_COMPACTION_GRACE`, 1 hour. Only then has the database removed the rows that hold the repository contents. Some metadata stays, as described below. An empty bucket is no sign for that.
4. A write that came at the same moment can leave an object. Set `server_count = 0` and apply, and wait until `list-instances` shows no VM. Then list the path of the repository and of each WORKSPACE that worked on it, and delete what is left with `gcloud storage rm`. The database keeps the names of the workspaces, so an export shows them. Without the outside backup there is no bucket `BUCKET-exports`: make a private bucket for this step, give the service account of the instance `roles/storage.objectCreator` on it, and delete the bucket afterwards.

   ```bash
   gcloud sql export sql motte gs://BUCKET-exports/removal.sql.gz --database motte --project PROJECT_ID
   gcloud storage cat gs://BUCKET-exports/removal.sql.gz | gunzip | sed -n '/^COPY public.workspaces /,/^\\\.$/p' | grep native:PATH | cut -f1
   gcloud storage ls "gs://BUCKET/repos/native/$(printf %s PATH | base64 | tr '+/' '-_' | tr -d '=\n')/**"
   gcloud storage ls "gs://BUCKET/ops/WORKSPACE/**"
   ```
5. Run the backup job, and check that it wrote `PREFIX/complete/TIME`. This is the first backup without the data.
6. An owner of the outside account, not the backup job, removes the three lock rules, and deletes the objects of the repository and every older backup. The database holds small files and commits, so each older export can hold the data. With an rclone remote `owner` that has a key of the owner:

   ```bash
   for rule in objects database complete; do npx wrangler r2 bucket lock remove example-motte-backup --name $rule; done
   rclone purge "owner:example-motte-backup/motte/objects/repos/native/$(printf %s PATH | base64 | tr '+/' '-_' | tr -d '=\n')"
   rclone purge owner:example-motte-backup/motte/objects/ops/WORKSPACE
   rclone delete owner:example-motte-backup/motte/database --exclude TIME.sql.gz
   rclone delete owner:example-motte-backup/motte/complete --exclude TIME
   ```

   Then add the three rules again, as above. Without them nothing is protected, so turn the key of the job off for that time.
7. Delete the older files in `gs://BUCKET-exports`. Make a new Cloud SQL backup with `gcloud sql backups create --instance motte --project PROJECT_ID`, and delete each older one (`gcloud sql backups list --instance motte --project PROJECT_ID`, then `gcloud sql backups delete ID --instance motte --project PROJECT_ID`).
8. Set `server_count = 1` and apply. With the outside backup, resume it with `gcloud scheduler jobs resume motte-backup --project PROJECT_ID --location us-east1`.

Google can still bring the data back for some days: the bucket keeps deleted objects for `object_soft_delete_days`, and Cloud SQL keeps its logs for a point-in-time restore for 7 days. Only the time removes these. The database permanently keeps the repository path, deletion time, workspace names, home actor mappings and audit rows. A ref write can leave the ref name, principal, label, device and agent key IDs, key class, time, route and result. A guarded ref acceptance can also leave commit IDs. Database exports and backups, including those made after deletion, can contain these records.

**What is proven:** steps 3 to 6 ran on a local motte with PostgreSQL 17, S3 servers in place of both buckets, the real backup script and a `MOTTE_COMPACTION_GRACE` of 20 minutes. The data was marker texts in names, commit messages, small files and large files. After step 3 no marker was in an export, after step 4 none in the bucket, and after step 6 none outside. A second repository stayed whole. Not proven, because they need the real services: the commands of `gcloud` and `wrangler`, the lock rules, and the 7 days.

## Backup and restore

### What Google keeps

- **Database:** a backup each day, and `database_backup_days` of them. Cloud SQL also keeps 7 days of logs, for a restore to any moment in them; the edition Enterprise keeps no more.
- **Objects:** the bucket keeps each deleted object for `object_soft_delete_days`. A longer time counts only for objects that are deleted after the change.

This helps against a mistake that somebody finds in time. A database older than 7 days comes back only to the time of a daily backup.

### What Google alone does not cover

**Without the outside backup, nothing brings the data back in these cases:**

- The project is deleted, or the Google account, the organization or the billing account behind it is lost or closed.
- Somebody with the role Owner or Editor on the project, or with a stolen login of such a person, deletes the backups too.
- The region is lost. The bucket and the server are in one region.
- Somebody finds a mistake after the retention time.

Also, no alert says that a daily backup of Cloud SQL failed. Look from time to time with `gcloud sql backups list --instance motte --project PROJECT_ID`.

### Restore from Google only

The database names the objects, so the two must fit. The server never changes an object under its name, except a kept commit walk, where each version is good. It deletes an object only after the database names it no more. So **the database of the moment T fits the objects of today together with each object that was deleted after T**. Objects that are too many do no harm.

**Choose T.** Each object that the server deleted after T must still be there. So T must lie within `object_soft_delete_days` before now. After somebody raised `object_soft_delete_days`, the old, shorter time counts for each object that was deleted before the change: take a T after the change, or one within the old time.

1. Stop the clock. Google keeps every deleted object while the hard deletions are paused. You need the role Storage Admin, and the command is an alpha one; the console has the same switch under **Protection**:

   ```bash
   gcloud alpha storage buckets update gs://BUCKET --pause-hard-delete
   gcloud storage buckets describe gs://BUCKET --raw --format 'yaml(softDeletePolicy)'
   ```

   Go on only when the second command shows the pause. Write down its time, `effectiveTime`. **Now check T once more**: it must still lie within the time above, because an object that is gone does not come back.
2. Set `server_count = 0` and apply. Wait until `gcloud compute instance-groups managed list-instances motte --zone ZONE` shows no VM. That takes more than 5 minutes: the load balancer drains the VM for 300 seconds (`connection_draining_timeout_sec`), and the VM still serves requests in that time. A server that runs deletes objects and takes pushes that the restore loses, so do not go on before the VM is gone.
3. Get a copy of the database of T that does not run out. The pause of step 1 does not stop the clock of Cloud SQL: its logs still go after 7 days, and each new daily backup can remove the oldest one. So make a second instance `motte-restore` with the database of T.

   For any moment of the last 7 days:

   ```bash
   gcloud sql instances clone motte motte-restore --point-in-time 'T' --project PROJECT_ID
   ```

   Or from a daily backup. T is its time, and NAME has the form `projects/PROJECT_ID/backups/...`; with a name, and not an ID, the restore makes a new instance:

   ```bash
   gcloud sql backups list --filter instance:motte --project PROJECT_ID
   gcloud sql backups restore NAME --restore-instance motte-restore --project PROJECT_ID
   ```

   Then back this instance up. Cloud SQL does not delete such a backup by itself, only together with its instance or when somebody deletes it:

   ```bash
   gcloud sql backups create --instance motte-restore --project PROJECT_ID
   gcloud sql backups list --instance motte-restore --project PROJECT_ID
   ```

   Go on only when it has the state `SUCCESSFUL`, and write down its ID. When you are not sure of T, look into `motte-restore` now. For another T, make one more instance with another name.
4. Bring back the objects that were deleted after T, **before you change the real database**. Take a time 1 hour before T, to be safe:

   ```bash
   gcloud storage restore "gs://BUCKET/**" --async --deleted-after-time 'T_MINUS_1_HOUR'
   gcloud storage operations list gs://BUCKET
   ```

   Wait until the operation is done, and check that it reports no failed object. It can take hours. When it fails, repeat it: the real database is still as it was.
5. Bring the database back into the real instance. First keep the state of now, so that you can go back:

   ```bash
   gcloud sql backups create --instance motte --project PROJECT_ID
   ```

   Then restore the backup of step 3:

   ```bash
   gcloud sql backups restore ID --backup-instance motte-restore --restore-instance motte --project PROJECT_ID
   ```

   **A restore into an instance deletes its logs.** After it no other moment before the restore can come back, only a backup that you still have.
6. Set `allowed_source_ranges` to your address only and `peer_source_ranges = []`, so that nobody else gets in. Set `database_admin`, raise `database_password_version` by 1, set `server_count = 1`, and apply. The database has the password of T again, and the restore can change the backup settings of the instance: the apply puts both right.
7. Clone each repository, and compare its refs with a clone that somebody has. Then follow `docs/operations.md`, section After a restore, before you let anybody in.
8. Set `database_admin = null` and the addresses of before, and apply. Turn the deletion protection of `motte-restore` off and delete it, because it costs as much as the real one:

   ```bash
   gcloud sql instances patch motte-restore --no-deletion-protection --project PROJECT_ID
   gcloud sql instances delete motte-restore --project PROJECT_ID
   ```
9. Let the hard deletions go on, else you pay for every deleted object. **Google refuses this in the first 24 hours after the pause**, so come back later when the restore was faster. The server can run in the meantime:

   ```bash
   gcloud alpha storage buckets update gs://BUCKET --no-pause-hard-delete
   gcloud storage buckets describe gs://BUCKET --raw --format 'yaml(softDeletePolicy)'
   ```

**What is proven:** steps 2 to 7, without the edge, ran on a local motte with PostgreSQL 17, its point-in-time recovery in place of the clone, a file bucket, a program that kept each deleted file with the time of its delete in place of the soft delete, and a `MOTTE_COMPACTION_GRACE` of 20 minutes. After T, one repository was deleted and the other one got pushes, so the server deleted 260 files. The database of T without these files gave no object, and `/ready` did not answer 200. With them, every object of both repositories came back with the right hash, and pushes and maintenance worked. In that run the copy of step 3 was made after the objects of step 4; the two do not touch each other. The restore also ran once on Google Cloud, with a small server: all refs were equal, `git fsck` found no error, and it took 34 minutes, most of it for Cloud SQL. A large database or many deleted objects take longer; how long is not measured.

### The outside backup

Each day the job exports the database, copies the export and then each new object to the outside bucket, and at the end writes `PREFIX/complete/TIME`. **Only an export `PREFIX/database/TIME.sql.gz` with such a mark is a full backup.** The database comes first and the whole job ends within `MOTTE_COMPACTION_GRACE` (`docs/operations.md`, section Back up a home, and restore it), so the objects of each commit in the export are there. The server deletes the objects of a deleted repository at once, so the job compares the list of deleted repositories at the end with the one in the export. When a repository was deleted in between, the run writes no mark, fails, and starts again with a new export. The job never deletes outside. When a run takes more than 50 minutes it fails and starts again, and what it copied stays.

Start the job by hand:

```bash
gcloud run jobs execute motte-backup --project PROJECT_ID --region us-east1 --wait
```

**Restore once as a test before you trust the outside backup.** Use another project, so that nothing touches the real server:

1. Call the module there with `server_count = 0`, `database_admin` with your account, `deletion_protection = false`, `allowed_source_ranges` with your address only, another `hostname`, another `backup.prefix`, and the same `motte_image`. Leave the backup secret empty.
2. Choose the newest TIME of `PREFIX/complete/`. Copy with a key that can only read, and with rclone remotes `outside` and `google`:

   ```bash
   rclone copy outside:example-motte-backup/motte/objects google:NEW_BUCKET
   rclone copyto outside:example-motte-backup/motte/database/TIME.sql.gz google:NEW_BUCKET-exports/TIME.sql.gz
   ```
3. Let the database read the export, and import it into the empty database:

   ```bash
   gcloud storage buckets add-iam-policy-binding gs://NEW_BUCKET-exports \
     --member "serviceAccount:$(gcloud sql instances describe motte --project TEST_PROJECT_ID --format 'value(serviceAccountEmailAddress)')" \
     --role roles/storage.objectViewer
   gcloud sql import sql motte gs://NEW_BUCKET-exports/TIME.sql.gz --database motte --user motte --project TEST_PROJECT_ID
   ```
4. Set `server_count = 1` and apply. When `/ready` answers 200, clone each repository from the new server and compare its refs with the real one.
5. Delete the test project.

After a real restore, follow `docs/operations.md`, section After a restore, before you let anybody in.

**To turn the outside backup off**, delete the files in `gs://BUCKET-exports`, leave `backup` out, and apply. The apply cannot delete a bucket that has files while `deletion_protection` is on. The copies outside Google stay.

## Alerts

- **Server not ready**: `https://hostname/ready` fails from more than one place for 5 minutes. It is also on while `server_count` is 0. `allowed_source_ranges` does not shut Google's checks out, because `/ready` answers every address.
- **No backup**, only with the outside backup: no run of the job succeeded in the last 26 hours. It is also on when the job never ran, because the query counts a missing metric as 0. A query over more than 25 hours is a preview feature of Cloud Monitoring; 25 hours would give false alarms when a run needs its retry.

The module sends to `notification_channels` and has no paging service.

## Move the project to another organization

The project is self-contained, so it can start in one organization and move to another with its data and its addresses.

1. Ask for the roles: Project Mover on the project and its old parent, and Project Creator on the new parent. Make a backup, `gcloud sql backups create --instance motte --project PROJECT_ID`, and with the outside backup also run its job.
2. Compare the organization policies. The policies that the project inherits stay behind, and the ones of the new parent apply. These can stop the module: limits on VPC peering, on load balancer types, on image projects, on resource locations, and on public members or service account use.
3. Look for grants that the project inherits from the old organization or its folders. They stop to work. Give each person who still needs access a role on the project itself.
4. Move the project, and link the new billing account. The old account pays until you do that.

Check after the move:

- `tofu plan` shows no change.
- `https://hostname/ready` answers 200, and a fetch and a push work. The hostname, the project ID, the buckets and the service accounts do not change.
- `gcloud sql backups create` succeeds, and with the outside backup also a run of its job.
- The alerts still reach somebody, and the state bucket is still private.
- The new billing account shows the cost, and the old one shows none.
- Nobody of the old organization has access who should not: read `gcloud projects get-iam-policy PROJECT_ID`.
- With OS Login, a person from outside the new organization needs `roles/compute.osLoginExternalUser` from it.

## Price

List prices in us-east1, for a month of 730 hours, a small load, 10 GiB of metadata, 50 GiB of objects and 20 GiB of traffic to the internet:

| Part | USD per month |
|---|---|
| VM `e2-medium` with 20 GiB of disk | 26.46 |
| Cloud SQL `db-g1-small`, 10 GiB SSD, 5 GiB of backups | 27.65 |
| Load balancer | 18.41 |
| Cloud Armor: the policy and 4 rules | 9.00 |
| Cloud NAT | 4.67 |
| Traffic to the internet | 2.40 |
| Objects | 1.00 |
| Secrets | 0.12 |
| **Total** | **about 90** |

The backup job, the schedule, the logs and the uptime check stay inside the free amounts at this load. The outside bucket is extra. When `allowed_source_ranges` has limits, `/ready` has one more rule of Cloud Armor, 1.00. From September 2027 Google also charges for alert policies, less than 1 USD per month here.

A longer retention costs only what changes. A GiB of database backups costs 0.08 a month and a GiB of deleted objects 0.02. For 30 days in place of 7, with 0.5 GiB of changes in the database and 1 GiB of deleted objects each day, that is 23 x 0.5 x 0.08 + 23 x 1 x 0.02 = about 1.40 more.

`db-g1-small` shares its CPU, and **the Cloud SQL SLA does not cover it**. The smallest size with the SLA is `db-custom-1-3840` (1 CPU, 3.75 GB), about 49 USD in place of 26, so 24 more. Set `database_tier` to change it: the database restarts and is away for a few minutes.

One VM and one database zone serve the project, so a failure of the zone stops the service until the zone is back.
