# Baselines

`motte-loadtest baseline` records the cost of the native paths of the service before a phase of the architecture plan changes them. It runs one service in its own process, over a SQLite database and a filesystem bucket in a temporary directory, with a fixed-seed corpus and an injected latency on each bucket read. A change that touches one of these paths runs the command again and compares its report with `docs/baselines/phase0.json`.

## Run

```
go run ./cmd/motte-loadtest baseline -out baseline.json
```

The command prints a table to standard error and the JSON report to `-out` (standard output without it). It takes about 20 minutes. `-scenarios name,name` runs some of them, `-latency off` turns the injected latency off, `-reps` (default 30) and `-fast-reps` (default 200) set the repetitions, with a least of 20, and `-seed`, `-dirs`, `-per-dir`, `-commits`, `-blob-mib` and `-small-pushes` and `-ballast-pushes` change the corpus. `-revision` names the revision that the report records; a build in a checkout that has no git data cannot tell it. A comparison needs the same `workload_version` and the same `config` in the two reports: a change of the workload of a scenario raises the version. Run it on an idle machine: the report holds the Go version, the operating system and the number of CPUs of the host that made it.

## Corpus

Seed 1: 2000 files in directories of equal size, 300 commits that each change 1 to 5 files, 4406 objects in one imported pack of 5943282 bytes, and one large blob of 33554432 bytes of seeded random bytes. The corpus is a native repository (`native:<path>`) that `POST /v1/repos` made.

## Latency model

Each bucket read (`Get` and `GetRange`) waits a first-byte time and a transfer time. The first-byte time follows the quantile function that goes through the three points below, linear in the logarithm of the time against the normal quantile, and it is capped. The transfer time is the bytes read divided by the rate. At most 64 reads wait at one time. The draws come from a PCG generator that the seed sets. Writes, lists and deletes add no time. These are the constants of the native-pack harness, so the numbers compare.

| Constant | Value |
|---|---|
| First byte, p50 | 20 ms |
| First byte, p95 | 45 ms |
| First byte, p99 | 80 ms |
| First byte, cap | 400 ms |
| Transfer rate | 100 MB/s |
| Reads in flight | 64 |

## Scenarios

A repetition is one operation. The durations are the nearest-rank percentiles of the repetitions. The counts of bucket operations, the allocations and the allocated bytes are means for one repetition, taken over the whole process (the service and the client share it). The peak RSS is the largest `VmRSS` of the process that a sample every 5 ms saw during the scenario, so it also holds the memory that earlier scenarios left. A scenario that starts a service for each repetition begins with empty caches.

| Scenario | Repetition |
|---|---|
| `cold_object_read` | A new service reads one blob. |
| `warm_object_read` | A service that has read 200 objects reads one of them again. |
| `large_blob_stream` | A node streams the large blob to the end. |
| `cold_mount` | A new service answers what a mount reads: the commit, the trees in one bulk read and the first blobs in one read. |
| `history_resume` | A new service answers the commit walk of 1000 commits and the tree index of the tip. |
| `incremental_snapshot` | A node puts the objects of 3 changed files and moves a branch. |
| `batched_lands` | 16 lands at the same time on one ref, each with its own commit. |
| `compaction_backlog` | Time from the start of maintenance on a repository of 48 imported packs, in a bucket that holds nothing else, until no more than 2 pack files remain in the bucket, polled every 5 ms. A run that does not get there within a minute fails the command, so a sample is never a partial run. The polling lists the bucket, so the allocations hold it. |
| `repo_delete` | `DELETE /v1/repos/{path}` until it answers 204, on a repository of 48 pushes and a blob of 2 MiB, in a bucket that holds nothing else. |
| `repo_delete_shared_bucket` | The same delete in a bucket that holds the corpus, the large blob and the files of 2000 small pushes of another repository, set up for this scenario alone. |

## Results

Recorded with the command above (revision `8e63e9ca1929 plus baseline command`, workload version 1, effective configuration in the `config` field of the report) on the host of the report (go1.27.4, linux/arm64, 7 CPUs, seed 1).

| Scenario | Reps | p50 ms | p95 ms | p99 ms | Gets | Get MiB | Puts | Put MiB | Allocs | Peak RSS MiB |
|---|---|---|---|---|---|---|---|---|---|---|
| `cold_object_read` | 30 | 66.3 | 91.6 | 99.0 | 3.0 | 0.12 | 0.0 | 0.00 | 716 | 143 |
| `warm_object_read` | 200 | 1.3 | 2.6 | 3.2 | 0.0 | 0.00 | 0.0 | 0.00 | 314 | 132 |
| `large_blob_stream` | 30 | 309.2 | 403.1 | 507.7 | 33.0 | 32.00 | 0.0 | 0.00 | 1658 | 139 |
| `cold_mount` | 30 | 786.8 | 1081.7 | 1162.4 | 54.6 | 22.89 | 0.0 | 0.00 | 93086 | 244 |
| `history_resume` | 30 | 45.4 | 104.2 | 138.2 | 2.0 | 0.11 | 0.0 | 0.00 | 6712 | 241 |
| `incremental_snapshot` | 200 | 101.5 | 170.0 | 233.5 | 4.3 | 0.00 | 4.2 | 0.01 | 2902 | 114 |
| `batched_lands` | 30 | 187.1 | 366.0 | 490.1 | 22.6 | 0.06 | 11.3 | 0.07 | 60998 | 182 |
| `compaction_backlog` | 30 | 1051.1 | 1109.2 | 1123.9 | 296.0 | 0.07 | 9.0 | 0.03 | 224005 | 182 |
| `repo_delete` | 30 | 148.2 | 316.0 | 480.0 | 4.4 | 0.00 | 2.9 | 0.00 | 31106 | 187 |
| `repo_delete_shared_bucket` | 30 | 2205.3 | 2242.6 | 2262.4 | 270.1 | 0.06 | 0.0 | 0.00 | 667082 | 286 |

## Findings that later phases use

- A repository delete costs a scan of the bucket, not of the repository. On the filesystem bucket one cleanup page reads the header of every file of the bucket, up to the 20 s budget of a repository (see Repository delete in the architecture). The same delete takes about 0.15 s in an empty bucket (`repo_delete`) and about 2.2 s in a bucket with the files of 2000 small pushes (`repo_delete_shared_bucket`),. This holds for the filesystem bucket only: an object store lists by prefix, so the scan is a property of this backend, and the figures are the cost that the plan must not make worse. A bounded delete (phase 2 or 3) has to remove the dependence on the size of the bucket.
- `cold_mount` reads the most from the bucket for each repetition (about 23 MiB in 54 reads) and allocates the most (about 216 MiB), so it is the first target of a change of the read path.
- `warm_object_read` makes no bucket read: the range cache and the object cache answer.
- `compaction_backlog` takes about 1 s for 48 packs of three objects, with little spread, and reads and writes few bytes: its cost is the number of steps and of manifest swaps, which a batching change shows at once.
