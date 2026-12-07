# Code search index

Status: design with measurements. Not part of the contract until `docs/architecture.md` takes the route.

## Problem

An agent that works in a mounted workspace searches the code of its repository with a grep over the files of the mount. Each such grep reads every blob of the tree through the node daemon. On a repository the size of the Linux kernel (97,399 files, 1.6 GiB) one grep reads 1.6 GiB, and the node cache and the service pay for it again in each new workspace. The service already holds every blob, and the default branch moves only by lands. An index of the tip on the service answers the same question with a few ranged reads.

## Budgets

These budgets were fixed before any measurement. A candidate that misses a budget is out, or the budget changes in this document with a reason.

The reference corpus is the tip of the Linux kernel: 97,399 files, 1.6 GiB of source. The reference machine is one service replica with 4 cores. The bucket has the log-normal latency of `docs/baselines.md` (median 20 ms per read).

| ID | Budget | Value |
|---|---|---|
| B1 | Query latency, warm cache, literal and regular expression queries of the query set, at most 100 files of results | p50 at most 50 ms, p99 at most 250 ms |
| B2 | Query latency, cold cache (index files only in the bucket, nothing in memory or on local disk) | p99 at most 3 s for the first query, and the second query meets B1 |
| B3 | Bytes stored in the bucket that motte does not already store, as a ratio to source bytes | at most 1.5 |
| B4 | Memory that one loaded index of the reference corpus holds in the service | at most 256 MiB |
| B5 | Freshness: time from a land that changes at most 100 files to the index of the new tip | p50 at most 5 s, p99 at most 30 s |
| B6 | Full build of the reference corpus | at most 10 min, and at most 1 GiB of memory |
| B7 | Correctness: the results of the index equal the results of a brute-force grep over the same tree, for every query of the query set, after a full build and after each of 500 delta updates | exact |
| B8 | Build cost for motte: what a dependency adds to `cmd/motte` | at most 8 MiB of binary, no cgo, no provider SDK, no new process |

## Query set

TODO

## Measurements

TODO

## Recommendation

TODO
