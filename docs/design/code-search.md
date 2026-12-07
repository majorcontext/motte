# Code search index

Status: design with measurements, for review. It is not part of the contract until `docs/architecture.md` takes the route. No production code exists.

## Problem

An agent that works in a mounted workspace searches the code of its repository with a grep over the files of the mount. Each grep reads every blob of the tree through the node daemon. On a repository the size of the Linux kernel (97,293 files, 1.6 GiB), one grep reads 1.6 GiB, and a brute-force scan of the files in memory takes 0.05 to 12.6 s on 4 cores (table 3). The service already holds every blob, and the default branch moves only by lands. An index of the tip on the service answers the same question with a few ranged reads.

## Budgets

These budgets were fixed before any measurement, in the first commit of this document. A candidate that misses a budget is out, or the budget changes here with a reason.

The reference corpus is the tip of the Linux kernel. The reference machine is one service replica with 4 cores. The bucket has the latency model of `docs/baselines.md` (first byte 20 ms at p50, 80 ms at p99).

| ID | Budget | Value |
|---|---|---|
| B1 | Query latency, warm cache, at most 100 files of results | p50 at most 50 ms, p99 at most 250 ms |
| B2 | Query latency, cold cache (index files only in the bucket, nothing in memory or on local disk) | p99 at most 3 s for the first query, and the second query meets B1 |
| B3 | Bytes stored in the bucket that motte does not already store, as a ratio to source bytes | at most 1.5 |
| B4 | Memory that one loaded index of the reference corpus holds in the service | at most 256 MiB |
| B5 | Freshness: time from a land that changes at most 100 files to the index of the new tip | p50 at most 5 s, p99 at most 30 s |
| B6 | Full build of the reference corpus | at most 10 min, and at most 1 GiB of memory |
| B7 | Correctness: the results of the index equal the results of a brute-force grep over the same tree, for every query of the query set, after a full build and after each of 500 updates | exact |
| B8 | Build cost for motte: what a dependency adds to `cmd/motte` | at most 8 MiB of binary, no cgo, no provider SDK, no new process |

### Classes of B1

The measurements below show that no index meets B1 p99 for every query, because a query must verify every candidate file until it has its answer. The coordinator accepted a split of B1 into classes. The boundaries and limits below were fixed before plan step 1 measured anything, in their own commit, so the budget does not follow the result.

The verification bytes of a query are the bytes of the files that the trigram plan of the query selects (the candidates, refused files included), in path order, from the first candidate up to and including the candidate that completes the answer (the file that reaches `limit`, or the last candidate). They depend on the tree, the request and the planner, not on the implementation or the cache, so the oracle of the benchmark computes them.

| Class | Verification bytes | Warm p50 | Warm p99 | Cold (B2) p99 |
|---|---|---|---|---|
| V1 | at most 16 MiB | 50 ms | 250 ms | 3 s |
| V2 | over 16 MiB, at most 256 MiB | 500 ms | 2 s | 6 s |
| V3 | over 256 MiB | 10 s, the deadline: the answer is complete, or it is a true path-ordered prefix with `complete` false and `reason` `deadline` | the same | the same |

B1 and B2 above apply as V1. A query of the query set is in the class of its verification bytes on the corpus where it runs. B6 changes to "at most 10 min, and at most 128 MiB of the service budget" (accepted).

## Corpora, query set and method

| Corpus | Commit | Files (no symlinks) | Source | Text that an index takes (at most 2 MiB, no NUL byte) |
|---|---|---|---|---|
| motte | `43375a74` | 817 | 4.9 MiB | 4.9 MiB |
| Go | `78b766c9` | 16,650 | 153.2 MiB | 116.0 MiB |
| Linux | `292ac9b6` | 97,293 | 1,600.1 MiB | 1,219.9 MiB |

The query set has 12 queries for each of Go and Linux, and 10 for motte. Each corpus has the same classes: a common, a mid and a rare literal, a literal without case, three or four regular expressions (one with alternation), a literal with a path filter, a literal that matches nothing, a two-byte literal (`if`), and a regular expression with no literal (`\b\d{9}\b`). The Linux set:

| Name | Pattern |
|---|---|
| lit-common | `spin_lock_irqsave` |
| lit-mid | `copy_from_user` |
| lit-rare | `kvm_vcpu_ioctl` |
| lit-icase | `deadbeef`, without case |
| re-probe | `static int \w+_probe\(struct platform_device \*` |
| re-define | `^#define\s+MAX_[A-Z_]+\s+\d{4,}` |
| re-init | `[a-z]+_init\(void\)` |
| path-lit | `irq` in paths that match `^drivers/gpu/` |
| nomatch | `zzqxj_no_such_symbol` |
| short | `if` |
| re-noliteral | `\b\d{9}\b` |
| re-alt | `(kmalloc\|kzalloc)\(sizeof\(\*\w+\), GFP_ATOMIC\)` |

The semantics are those of grep: RE2 syntax, `^` and `$` at line ends, case-sensitive unless asked, and a result is a file and the numbers of its lines that hold a match. The oracle is a brute-force scan with Go `regexp` over every file of the tree that the index takes. A harness outside the repository runs every candidate through the same queries, on an arm64 machine with 7 cores, with `GOMAXPROCS` 4 for queries and builds. "Warm" is the p50 and p99 of 20 runs of each query after a first run (10 runs for some rows, as marked). The latency model sleeps for the first-byte time and the transfer time of each simulated bucket read.

The candidates:

- zoekt (`github.com/sourcegraph/zoekt` at `d3b208e5`) as a library, with ctags off. Three ways to read a shard: an mmap of a local file; an `IndexFile` over the bucket with a range cache; and a "virtual shard", an `IndexFile` that serves the file contents section of the shard from the blobs and the rest from the bucket.
- A file-level trigram index in the way of Russ Cox's codesearch: the posting list of each trigram names the files that hold it, and a query verifies each candidate file with the regular expression. The prototype uses the index writer and the query planner of `github.com/google/codesearch/index` (v1.2.0), and verifies candidates in path order, 256 at a time on 4 workers, until it has 100 matching files.
- Sparse n-grams, the scheme of GitHub code search: a gram is a substring whose two end bigrams weigh more than every bigram inside it, with bigram weights from the corpus frequency. Only the index size and the candidate counts are measured.
- Brute force: the oracle, also timed.

## Measurements

### Table 1: storage and build

Ratios are to all source bytes of the corpus (B3).

| | Linux | Go | motte |
|---|---|---|---|
| zoekt shards | 3,290 MiB (2.06x), 13 shards | 318 MiB (2.08x) | 15.1 MiB (3.05x) |
| zoekt shards without the contents section (virtual shard: 24 bytes for each file to name its blob) | 2,073 MiB (1.30x) | 202 MiB (1.32x) | 10.1 MiB (2.05x) |
| zoekt build | 4 min 11 s, 4 cores, max RSS 1,170 MiB | 10.4 s, 744 MiB | 0.6 s, 159 MiB |
| trigram index, codesearch format (varint postings, names) | 168 MiB (0.105x) | 22.2 MiB (0.145x) | |
| trigram index build (codesearch writer, 1 core) | 11.5 s | 2.2 s | |
| trigram postings, Elias-Fano | 125.6 MiB + 2.1 MiB dictionary (0.080x) | 14.3 + 1.6 MiB (0.104x) | |
| trigram postings, varint delta | 157.5 MiB (0.098x) | 17.2 MiB (0.112x) | |
| trigram postings, roaring | 196.4 MiB (0.123x) | 28.6 MiB (0.187x) | |
| sparse n-grams (prototype: 12-byte dictionary entry for each gram, varint postings) | 10 % sample: 2.67x | 2.57x | |

Full decode of all trigram postings of Linux: varint 479 million IDs/s, Elias-Fano 365 million IDs/s. Elias-Fano is 20 % smaller than varint and seeks to a document without a decode of the list before it, which an intersection uses.

### Table 2: query latency, warm, Linux

Times in ms, p50 / p99. zoekt reads from an mmap of local shards; a shard stops at the match count that the column names. The trigram prototype reads its index from a local mmap and verifies the blobs from memory. Brute force scans the text files from memory.

| Query | zoekt, 1,000 matches a shard | zoekt, 100 matches a shard | trigram + verify, 5 runs | brute force, 3 runs |
|---|---|---|---|---|
| lit-common | 8.5 / 9.2 | 0.8 / 1.0 | 3.2 / 3.2 | 178 |
| lit-mid | 4.5 / 5.0 | 0.9 / 1.5 | 3.0 / 3.3 | 157 |
| lit-rare | 0.4 / 0.7 | 0.3 / 0.7 | 1.0 / 1.1 | 68 |
| lit-icase | 1.4 / 1.5 | 0.7 / 1.5 | 245 / 246 | 9,032 |
| re-probe | 67 / 77 | 12 / 15 | 15 / 15 | 293 |
| re-define | 2,855 / 2,974 | 2,886 / 2,931 | 373 / 374 | 5,105 |
| re-init | 1,905 / 1,961 | 329 / 335 | 18 / 18 | 12,632 |
| path-lit | 1.5 / 2.1 | 0.4 / 1.3 | 2.4 / 2.5 | 49 |
| nomatch | 0.1 / 0.1 | 0.0 / 0.1 | 0.9 / 1.0 | 55 |
| short | 4.5 / 5.2 | 0.9 / 1.2 | 15 / 15 | 388 |
| re-noliteral | 5,648 / 5,682 | 3,510 / 3,621 | 126 / 126 | 6,909 |
| re-alt | 3.9 / 4.5 | 3.9 / 4.2 | 16 / 16 | 233 |
| All queries | 4.5 / 5,675 | 1.0 / 3,530 | 14.7 / 374 | 233 / 12,632 |

The two engines stop at different points. zoekt ranks its results and counts matches, not files, so with 100 matches a shard `short` returns 74 files and `path-lit` 53. The trigram prototype returns the first 100 matching files in path order, so it stops after it has verified the files that it needs. Both are exact on the full result (table 6). zoekt is faster on literals, where its positional postings verify without a scan of the file. The trigram prototype is faster on the regular expressions where many files hold the literals but few match, because it stops at the first 100 files in path order. `lit-icase` is slow in the prototype because Go `regexp` with `(?i)` scans 45 MiB of candidates; a case-folded literal matcher removes that cost.

Go (all queries, p50 / p99): zoekt 2.5 / 1,730 ms, trigram 1.8 / 387 ms, brute force 18 / 1,990 ms. motte: zoekt 0.7 / 125 ms, brute force 0.9 / 32 ms.

### Table 3: cold reads

zoekt reads a shard with many small synchronous reads, which an mmap makes free. Two `IndexFile` adapters over the bucket were measured. The first caches each exact range that zoekt asks for. The second reads aligned blocks of 1 MiB (256 KiB for one Go row) and keeps every block that it read; it has no bound, so its cache size below is what a bound would have to hold.

| | Linux (13 shards) | Go (2 shards) | motte (1 shard) |
|---|---|---|---|
| exact ranges: reads to load all shards | 99,724 (49.4 MiB) | 17,024 (7.6 MiB) | 1,004 (1.0 MiB) |
| exact ranges: reads of the first run of lit-common | 18,222 | 7,085 | 1,469 |
| exact ranges: with the latency model | not run (about 7,700 reads for each shard one after another) | stopped after 6 min | load 24 s, first query p50 5.9 s |
| 1 MiB blocks: reads to load | 119 (115 MiB) | 15 (14 MiB); 51 with 256 KiB blocks | |
| 1 MiB blocks: reads of the first run of each query | 0 to 653 (re-define) | 0 to 36 | |
| 1 MiB blocks, latency model: load | 5.6 s | 0.8 s | |
| 1 MiB blocks, latency model: first run of each query after the load, p50 / p99 | 0.7 s / 3.7 s | 0.16 s / 0.34 s | |
| 1 MiB blocks, latency model: warm p50 / p99 | 8.5 ms / 3.5 s | 2.0 ms / 159 ms | |
| 1 MiB blocks: bytes in the block cache after the query set | 1,580 MiB | 110 MiB | |

So zoekt can serve from the bucket with a block adapter, but a cold replica needs 5.6 s to load the Linux shards before its first answer (B2 missed), and the query set read 1.6 GiB of distinct shard blocks. That is the reads that accumulated, not a proven minimum working set: a bounded cache was not measured, and some queries may lose little to eviction. A replica has no local disk today (the chart mounts only an `emptyDir` for a filesystem bucket).

The trigram design reads its postings from the bucket in one round of parallel reads (one read for each trigram of the plan, 15 for lit-common), and then verifies candidates in path order. From the verified counts and the latency model, with at most 64 reads in flight and no coalescing of neighbor blobs, the first run of a query costs about 0.2 s for the literals (256 files, 5 MiB) and about 1 s for re-define (2,304 files, 94 MiB). This is a model: it does not hold the shared byte budget of bucket reads (48 MiB) or the decode of packed blobs. Step 1 of the plan measures it on the real path.

### Table 4: memory

| | Linux | Go |
|---|---|---|
| zoekt, heap that the loaded shards hold | 12.9 MiB | 2.8 MiB |
| zoekt, heap and init time that the import adds at process start | 13.0 MiB, 27 ms | |
| zoekt, page cache that mmap needs to stay warm | up to 3.3 GiB, charged to the memory of the container | |
| trigram, dictionary in memory (Elias-Fano keys and posting offsets) | 2.1 MiB | 1.6 MiB |

### Table 5: updates

The Go corpus, 500 first-parent commits from `644e8ae2` (2026-11-20) to `78b766c9` (2026-12-07). A commit changes 3 paths at p50, 73 at p99 and 107 at most. Times are local, with no upload. The query and the oracle ran after every 50 updates.

| Update mode | Time of one update | After 500 updates | Exact |
|---|---|---|---|
| zoekt delta shards (`IsDelta`, tombstones in `.meta` sidecars) | p50 38 ms at 50 updates, 128 ms at 500; p99 226 ms | 501 shards, 638 MiB | yes, 10 of 10 checks |
| zoekt shard of the changed files, with motte layers (a query on an older layer adds `Not(FileNameSet(paths that newer layers name))`) | p50 20 ms, p99 92 ms | 501 layers, 638 MiB, query p50 3.4 ms | yes, 10 of 10 |
| the same, and a merge of the delta layers when they are 8 | p50 19 ms; merges p50 1.0 s, max 1.7 s | 4 layers, 399 MiB, query p50 2.2 ms | yes, 10 of 10 |
| full rebuild of the tip | 9.7 s | 2 shards, 318 MiB | yes |

A zoekt delta writes the `.meta` sidecar of every older shard, so its time grows with the shard count, and on a bucket it is one write for each shard for each land. The reader reads the sidecar with `os.ReadFile(Name() + ".meta")`, so an `IndexFile` over the bucket cannot supply tombstones. The motte layers need neither: the layer list and the shadowed paths are motte state.

### Table 6: correctness

| Candidate | Result against the oracle |
|---|---|
| zoekt, mmap, full results | exact on all 22 motte and Go queries |
| zoekt, virtual shard (contents from blobs) | exact on all 12 Go and 12 Linux queries |
| zoekt, 500 updates, three modes | exact at every check (table 5) |
| trigram + verify | exact on all 24 Go and Linux queries, after one fix: the codesearch writer refuses files that do not look like text (48 Go files, 13 Linux files), and the first prototype missed matches in them. A refused file must stay a candidate for every query. |

The first zoekt run also differed on two queries: zoekt parses `^` as the start of the file unless the parse leaves out `syntax.OneLine`, and a zero `ShardMaxMatchCount` means 100,000, not no limit. Both are fixes in the adapter, not in zoekt, and both are the kind of difference that the conformance suite must catch.

### Table 7: candidates on Linux

Files that a query must verify. Trigram counts are of the whole index; sparse n-gram counts are of a 10 % sample, beside the trigram counts of the same sample.

| Query | Matches | trigram | sample: matches / trigram / sparse |
|---|---|---|---|
| lit-common | 3,439 | 3,794 | 368 / 402 / 395 |
| lit-rare | 17 | 93 | 2 / 9 / 6 |
| re-probe | 5,137 | 5,883 | 495 / 557 / 520 |
| re-define | 470 | 6,337 | 55 / 607 / 1,846 |
| re-alt | 2 | 437 | 0 / 45 / 19 |

Sparse n-grams cut the candidates of literals by a few percent here, at about 6 times the posting bytes of trigrams. They pay where verification costs more than the postings, which is not the case at these sizes. (The worse re-define figure comes from the literal extraction of the prototype, not from the scheme.)

### Table 8: dependency cost for `cmd/motte`

| | binary | packages | `go.sum` lines | cgo |
|---|---|---|---|---|
| base | 77.1 MB | 934 | 262 | |
| + zoekt `index`, `query`, `search` | +9.4 MiB (87.0 MB) | +39 (go-enry and its language data, roaring, grafana/regexp, go-ctags, fsnotify, opentracing, promauto, grpc protos) | +58 | not needed |
| + codesearch `index` (planner only) | +80 KB | +2 | +2 | not needed |

### Budget results

Each cell says how the figure was found: measured, modeled, derived from another measurement, or not shown.

| Budget | zoekt, local copy (mmap) | zoekt over the bucket, 1 MiB blocks | own trigram index (prototype) |
|---|---|---|---|
| B1 warm | missed: p50 1.0 to 4.5 ms, p99 3.5 to 5.7 s from three regular expressions (measured) | missed: p50 8.5 ms, p99 3.5 s (measured) | missed: p50 14.7 ms, p99 374 ms from re-define and lit-icase (measured, with blobs in memory and no line extraction) |
| B2 cold | missed: 4 to 7 s to copy 2.1 to 3.3 GiB (derived at 500 MB/s) | missed: 5.6 s load, then p99 3.7 s (measured) | about 0.2 s for literals and 1 s for re-define (modeled) |
| B3 bytes | missed: 2.06x; 1.30x with the virtual shard (measured) | 1.30x with the virtual shard (measured) | met: 0.080x (measured, postings and dictionary; the document table is not counted) |
| B4 memory | 26 MiB heap and up to 3.3 GiB of page cache (measured) | not shown: 1.6 GiB of distinct blocks read, a bounded cache not measured | 2.1 MiB dictionary and the range cache (measured); a query bound is in the design |
| B5 freshness | 20 ms p50 for a layer before upload (measured) | the same | not shown: derived from the writer rate of 100 MB/s |
| B6 build | 4 min 11 s met; 1,170 MiB missed (measured) | the same | 11.5 s with the codesearch writer (measured); memory not measured |
| B7 exact | met on the tip and over 500 updates, with the oracle below (measured) | met on the tip with the virtual shard | the tip only, and only the set of files, not the lines (measured); updates not shown |
| B8 dependency | missed: +9.4 MiB (measured) | missed | met: +80 KB (measured) |

The oracle has two limits. It uses the document check of zoekt, so it leaves out files of 1 or 2 bytes and files with more than 20,000 distinct trigrams, which the proposed route searches; and the trigram check compares the set of files, not the lines and ranges. The suite of the design (see Seam) uses an independent oracle with the eligibility rule of the route.

No candidate meets B1 p99 on the whole query set: a regular expression whose literals are in thousands of files must verify those files. B1 is therefore missed as written. re-define and lit-icase stay unmet for the trigram index until the feasibility step shows otherwise. A budget class for B1 needs a measure of verification cost (bytes that a query must verify at its limit), not only a candidate count; the feasibility step proposes one from its numbers, for the coordinator to accept.

## Feasibility (plan step 1)

The prototype ran on the read path of a real service: one `cmd/motte` server in the process of the benchmark, over SQLite and a filesystem bucket with the latency model, with the repository imported through `PUT /v1/vcs/packs`, the tree read through `GET /v1/vcs/tree-index`, and every blob, for the build and for verification, read through `POST /v1/vcs/blobs/stream` with a `read` grant (4 streams for each batch of 256). The index layers live in the same bucket, and the postings go through a range cache of 256 MiB. The B1 classes were fixed before this run. The code and the raw results are on the bookmark `scratch/search-feasibility`, which is never landed.

### Linux tip, query set, 20 warm runs and 3 cold runs of each query (each cold run on a new service with empty caches)

| Query | Class (verification bytes) | Exact | Warm p50 / p99 ms | Cold max ms | Candidates / verified |
|---|---|---|---|---|---|
| lit-common | V1 (4.3 MiB) | yes | 39.5 / 40.3 | 1,072 | 3,798 / 106 |
| lit-mid | V1 (4.8 MiB) | yes | 44.6 / 45.4 | 1,072 | 1,435 / 108 |
| lit-rare | V1 (6.6 MiB) | yes | 41.0 / 41.5 | 696 | 97 / 97 |
| re-probe | V1 (4.6 MiB) | yes | 44.7 / 48.6 | 1,104 | 5,887 / 127 |
| re-init | V1 (2.8 MiB) | yes | 93.4 / 95.3 | 957 | 8,881 / 129 |
| path-lit | V1 (4.8 MiB) | yes | 42.0 / 44.7 | 1,131 | 1,190 / 100 |
| nomatch | V1 (2.3 MiB) | yes | 21.0 / 22.1 | 489 | 4 / 4 |
| short | V1 (0.8 MiB) | yes | 23.4 / 24.9 | 721 | 97,230 / 169 |
| lit-icase | V2 (37.5 MiB) | yes | 514 / 532 | 2,596 | 328 / 133 |
| re-define | V2 (91.5 MiB) | yes | 661 / 785 | 3,649 | 6,341 / 2,140 |
| re-noliteral | V2 (19.1 MiB) | yes | 243 / 339 | 3,543 | 97,230 / 4,591 |
| re-alt | V2 (48.6 MiB) | yes | 128 / 213 | 3,109 | 441 / 441 |

| Budget | Fixed limit | Measured | Result |
|---|---|---|---|
| B1 V1 (8 queries, 160 warm runs) | p50 50 ms, p99 250 ms | p50 41.3 ms, p99 95.3 ms | met |
| B1 V2 (4 queries, 80 warm runs) | p50 500 ms, p99 2 s | p50 480 ms, p99 785 ms | met, with 4 % margin at p50 |
| B1 V3 | deadline 10 s, true prefix | no query of the set is V3 | not shown |
| B2 V1 (24 cold runs) | p99 3 s | p50 0.90 s, p99 1.10 s (includes 0.2 s to open the layer) | met |
| B2 V2 (12 cold runs) | p99 6 s | p50 3.1 s, p99 3.6 s | met |
| B3 | 1.5x | 135 MB layer for 1.6 GiB of source: 0.080x | met |
| B6 time | 10 min | 78.5 s for the full build over the blob stream | met |
| B6 memory | 128 MiB of the service budget | postings held before a spill: 76 MiB peak; process heap peak 638 MiB, which counts garbage and the stream buffers; the prototype makes no reservation | not shown |
| B4 | 256 MiB | reader state (dictionary and document table) 19.7 MiB; process heap peak of one query 18 to 625 MiB, which counts garbage; no reservation | reader met; request bound not shown |
| B7 (tip) | exact | 12 of 12 queries, files, line numbers and match offsets | met |

The searched files are 97,230; 63 are not searched (over 2 MiB or with a NUL byte), and 4 were refused by the trigram bound and stayed candidates.

### Go, 500 first-parent commits as updates (`644e8ae2` to `78b766c9`)

Each commit is imported as a pack, the ref moves, and the job reads the new tree index, diffs it against the old file list, streams the changed blobs, writes a delta layer and publishes it. After every update, the 12 queries run against the layers and the oracle.

| Budget | Fixed limit | Measured | Result |
|---|---|---|---|
| B5 | p50 5 s, p99 30 s | from the ref move to the published layer: p50 363 ms, p99 615 ms, max 963 ms (changed paths p50 6, max 208) | met |
| B7 (updates) | exact after each of 500 updates | 6,000 of 6,000 checks exact, through 71 merges of the delta layers | met |

A merge ran after its publish and took p50 1.3 s, max 6.3 s; it grows with the paths changed since the base, because the prototype has no new-base rule.

### Limits of this run

- The oracle selects files without the index (every searched file of the tree), but it shares the line-mapping function of the prototype, so a fault in that function would not show. The suite of step 2 needs an oracle with its own line mapping.
- The prototype implements no memory reservation, no meta-store state (the layer list is in memory), no new-base rule, and it spills runs to local files, not to the bucket. B4 for a request and B6 memory are therefore not shown.
- One process, one replica, no concurrent queries. The blob decode of the service is the largest cost: on Go with no latency, 2.6 MiB of blobs took 20 to 27 ms through one stream.
- The prototype stops at `limit` files with `complete` false even when no later file matches, so it need not verify the rest. The design says "complete is true when the answer holds every matching file"; this run uses the cheaper rule, which the route should adopt: `reason` `limit` whenever the answer has `limit` files.

## Recommendation

Build a motte-native trigram index. Use the query planner of codesearch (`github.com/google/codesearch/index.RegexpQuery`, BSD-3-Clause, no dependencies) as a library. Do not use zoekt as a library, and do not fork it.

zoekt is the mature engine, and it is the fastest one on literals (sub-millisecond, table 2). It wins only if its file model is acceptable, and for motte it is not:

1. Serving. zoekt is built for mmap. With an adapter that reads 1 MiB blocks, it can serve from the bucket, but a cold replica needs 5.6 s to load the Linux shards, and the query set read 1.6 GiB of distinct blocks (table 3). Whether a bounded block cache keeps it inside B1 is not measured; it is not the deciding reason, which is the bytes, the dependency and the build below.
2. Bytes. A shard stores every file again (0.76x of source for Linux). The virtual shard avoids that without a fork, but it depends on private facts of the shard format (the contents section is first, raw, with a boundary table), which a zoekt upgrade can change. A trigram index stores no file contents: 0.08x of source.
3. Updates. zoekt tombstones live in `.meta` sidecar files on a local file system, rewritten for every shard on every delta. motte layers work around it (table 5), so this alone is not a blocker.
4. Dependency. +9.4 MiB, 39 packages, 13 MiB of heap at start for language detection, ranking and symbol features that the route does not use (B8).
5. Build. About 80 times the CPU time of the trigram build (4 cores for 4 min 11 s, against 1 core for 11.5 s), and over 1 GiB of memory at the default parallelism (B6).

A fork that removes the language data, the sidecar and the read pattern would rewrite the read path of an active 30,000-line project and follow its releases by hand. That is more work than the index below, and it keeps the bytes of item 2.

The cost of the recommendation is code that motte owns: an index format, a layer rule, a publication and pruning protocol, and a verifier. The format is small and pure (unit tests on the codec), the planner is mature, and the conformance suite runs the index against a brute-force scan on every query, which is the oracle that found the refused-file bug in the prototype. Literal latency is 1 to 3 ms against zoekt's sub-millisecond, inside B1. If ranked results or symbol search become a goal, zoekt is the reference to measure against again.

The recommendation is conditional. The prototype has not yet shown B2, B5 and B7 on the real path. Step 1 of the plan is a feasibility benchmark that does, before the format is fixed; if it fails, this document comes back with the numbers.

## Design

### Scope

The service indexes the tree of the tip of each ref that it keeps walks for (`MOTTE_WALK_REFS`, default the default branch), in the job that runs after each move, as it keeps the tree index (see the tree-index route). Not every commit gets an index. A request for another commit is answered from the index of the default branch plus an overlay (see Query). The state of the index lives in the meta store, as the pack manifest does, and the layer files are immutable bucket files that the retire rule of the packs deletes (see Publication and Lifecycle).

### Eligibility

A blob of a regular file is searched when it has at most 2 MiB and no NUL byte. Every other blob, a symlink, a submodule and a directory is not searched. The rule is the same for the index, for `scan`, for the overlay and for the oracle of the suite, and it does not depend on the trigram count or on the length of the file: a file of 1 or 2 bytes is searched, and a file that the index refuses (more than 20,000 distinct trigrams) is a candidate of every query.

### Format

One index layer is one immutable bucket file, `<repo prefix>/search/layers/<id>.mtsx`, under a key that no other write uses (a random id, as the files of a pack), so a deleted key never comes back, with these parts, each in blocks of at most 1 MiB so that a reader reads only what it needs:

- Documents: the searched files of the layer in path order (so a path prefix is one range of document numbers), with path names front-coded with a restart every 16 names, the blob id (20 bytes), the size (varint) and a flag for a refused file.
- Tombstones (delta layers only): the paths that the layer removes from the layers below it, front-coded in path order (see Layers).
- Dictionary: the trigrams that occur, the offsets of their posting lists and the running count of their entries, as Elias-Fano sequences, with the first path of every block. Decoded, it holds 16 bytes for each trigram (about 7 MiB for Linux), and `mtsx.OpenWithin` charges that exact size before it decodes. The landed format is specified to the bit in `docs/architecture.md`, section Code search; a block has at most 2 MiB (256 paths of up to 4 KiB), which replaces the 1 MiB of the first draft.
- Postings: one Elias-Fano list of document numbers for each trigram (a partitioned Elias-Fano list when a benchmark shows that it pays).
- Header and trailer: magic `MTSX`, a version byte, the root tree that the layer brings the index to, the number of documents and tombstones, the section offsets, and a checksum of each block. A reader refuses an unknown version, a root tree that the search state does not name for that layer, and a block whose checksum fails (see Damage).

### Layers and updates

The index of a ref is a list of layers, oldest first. Layer 0 is a base, which holds every searched file of a tree. Each later layer is a delta, which holds the searched files that changed and carries tombstones.

The hide rule: a document of layer k is hidden when a layer above k holds a document of the same path or a tombstone of the same path. The delta of a move from tree A to tree B holds a tombstone for every path of A that B deletes, that B changes into a symlink, a submodule, a directory or a blob that is not searched, and that B changes to another searched blob (beside the new document). A rename is a delete and an add. A path that B adds again after an earlier delta deleted it is a new document, which hides the tombstone below it. A merge of deltas keeps the union of their tombstones, less the paths that the merged layer holds as documents, until a new base replaces them. The suite tests delete, rename, a change of type, a change to binary, a delete followed by an add, and a merge after each.

The job of a move of a ref of `MOTTE_WALK_REFS`:

1. Reads the search state of the repository (below). When it names no index for the ref, or a layer of the index is damaged, it builds a base.
2. Diffs the tree of the index against the new tree, with the tree indexes of both. It builds a base instead when the diff has more than 20,000 paths, or when the distinct paths that the deltas hide (documents and tombstones of all delta layers, with this diff) would pass 50,000. So no published index hides more than 50,000 paths, and a reader refuses a state that does, as damage.
3. Reads the changed blobs and writes one delta layer.
4. Merges when the deltas reach 8, or one eighth of the bytes of the base: the merged delta replaces them. When the merged delta passes half of the base, the job writes a new base.
5. Publishes the new list of layers (below).
6. A base build finishes inside one job or is dropped: its spilled runs live under fresh keys, the job records them with `RetireFiles` before it writes them, and nothing resumes them. A build is at most 32 runs. Whether a base of the Linux size fits the deadline of the job on the real path is a gate of the feasibility step.

### Publication

The search state is one row for each repository in the meta store, `search_manifests`, with a generation, as `pack_manifests` is. It holds, for each ref of `MOTTE_WALK_REFS`, the ref generation of the move that the index reflects, the root tree, and the list of layers with their keys, root trees, sizes and checksums of their headers. It changes only by a compare and swap on its generation, so the meta store decides every race between replicas:

- A job writes its new layer files first, under fresh keys, and then swaps the state. It swaps only when the ref generation it indexed is above the one that the state holds for the ref, or equal to it when the job repairs damage (see Damage), which the compare and swap on the generation of the state orders; a repair that finds the state already repaired by another replica stops as done, so a late job of an old move, and a second replica that indexed the same move, change nothing. A force push is a move with a higher generation, and its job diffs against whatever tree the state names.
- A job that loses the swap reads the state again. When the state already holds a newer index of the ref, the job retires the files that it wrote and stops; otherwise it rebuilds its delta on the new state and tries once more, and then gives up until the next move.
- A swap that removes layers from the state (a merge, a new base, a lost race) records each freed file first with `RetireFiles`, in the same table as the freed files of packs, so a crash never drops a file that is not recorded.
- A writer refers only to layers that the state lists at the generation that it swaps against, so no new reference to a retired file can appear: a layer that a swap removed is never listed again, and its key is never written again.

`meta.Store` gets the methods that read and swap the row, with the conformance suite on all three backends, in the step that adds the job.

### Lifecycle

- Deletion: a retired search layer follows the Retire rule of the packs: deleted after `MOTTE_COMPACTION_GRACE` (at least 20 minutes, longer than a job and a query, which reads a layer for at most its 10 s deadline), at the version that the collector read, only when the current search state lists no layer with that key, and with the `BeginDelete` claim, so concurrent collectors and restarts are safe. The collector of maintenance does this. When maintenance is off, every job attempt, also one that loses its swap, fails, or repairs, collects up to 64 due search files of its repository at its end. One attempt retires at most 42 files (8 deltas, a base, 32 spilled runs, and its own layer after a lost swap; a retry after a lost swap is a new attempt), so every attempt collects at least as much as it can retire once those files are due. The retired search files of a repository therefore converge: at any time they are at most those of the attempts within one grace, plus a backlog that each later attempt cuts by up to 64.
- Retention: the state holds one index for each ref of `MOTTE_WALK_REFS`; nothing else retains a layer. An index that a request builds is not kept.
- Repository delete: the delete of a repository lists `repos/native/<path>/`, which holds `search/`, and deletes the `search_manifests` row with the other rows. A job checks after its swap, with the same read-only call as a kept walk, that the repository still exists; the swap itself fails on a deleted repository, because the row is gone and its tombstone fences the write as it fences a pack write.
- Retry: a move whose job skipped the index (no reservation, a lost swap, a damaged layer, a deadline) leaves the state as it was. The next move of the ref builds it again, and a request that finds no index for a ref of `MOTTE_WALK_REFS` starts the job of the current tip once, coalesced across requests of the replica, as a request starts a tree-index build. A base build that passes the deadline of the job is dropped (Layers and updates, item 6).

### Damage

A reader checks the header of each layer against the state (root tree, size, header checksum) and the checksum of each block that it reads. A layer that fails makes the request answer from `scan` when the tree has at most 20,000 searched files and 409 `vcs_search_unindexed` otherwise, and it starts a repair job for the tree and ref generation that the state holds, which builds a base, publishes it at the same ref generation, and retires the damaged layers through the swap. The suite tests a repair with no move of the ref. Nothing deletes a layer outside the Retire rule.

### Query

1. Parse the pattern (RE2, multi-line mode) and plan it with `RegexpQuery` into an AND/OR tree of trigrams.
2. Find the index: the index of the ref of `MOTTE_WALK_REFS` whose tree is the tree of the commit, else the index of the default branch with an overlay. The overlay is the diff of the index tree against the tree of the commit, with the tree indexes of both, which stops at 4,096 changed paths (409 `vcs_search_unindexed`). Without an index, or without a tree index of either tree, the route answers from `scan` when the tree has at most 20,000 searched files, else 409.
3. For each layer, look up the trigrams in the dictionary, read the posting lists in parallel through the range cache, and intersect or unite them with Elias-Fano seeks. Add the refused documents. Remove the hidden documents, the paths of the overlay and the `exclude` paths.
4. Merge the documents of all layers and the searched overlay paths into one stream in path order, by a k-way merge of the sorted streams of the layers, in windows of 4,096 candidates, so no list of all candidates is held. Verify the candidates of a window in that order, 256 at a time, through the blob read path that `POST /v1/vcs/blobs/stream` uses.
5. Match each candidate with a whole-file matcher (multi-line mode). A file matches when the pattern matches in it. Its lines are the lines where a match starts, at most 100 for each file (`lines_cut` is set when there are more); a match that crosses a line end reports its first line, with its range clipped to the end of that line.
6. Clip the text of a line to a window of 512 bytes that starts 128 bytes before the first match of the line (or at the line start), cut at UTF-8 boundaries; `ranges` are byte offsets in the window, clipped to it, and `cut` says that the line was clipped. So one file adds at most about 100 times 700 bytes of encoded JSON to the answer, well under its cap.
7. Add files in path order. Before a file is added, the service counts its encoded JSON. It stops before the file that would bring the answer over 4 MiB (`reason` `bytes`) or after the file that reaches `limit` files (`reason` `limit`); `limit` is checked first. A file is in the answer whole or not at all. These rules depend only on the tree and the request, so every implementation gives the same answer.
8. At the deadline of 10 s, the service answers 200 with the files of the verified prefix, `complete` false and `reason` `deadline`. The suite compares such an answer with the oracle as a prefix: every file of it is the same, and no matching file before its last verified candidate is missing. A deadline before the first candidate is verified, or a failure before any answer, answers 503 `vcs_search_unavailable`.

### Memory and background work

A request reserves from the 512 MiB service budget, before it allocates, the sum of what is live at once, and grows its hold as the blob reads do, never holding one reservation while it waits for another:

| Live state | Reservation |
|---|---|
| Plan | 4 MiB, fixed: the parsed pattern, the regexp, the trigram plan, the search state row |
| Dictionaries of the layers that the request uses | their decoded size (16 bytes for each trigram, 8 for each block offset, and the first paths), charged by `OpenWithin` while the request pins them, also after the process cache evicts them |
| Hide set | 300 bytes for each tombstone and changed path of the layers above the base, at most 50,000 paths (step 2 of the job keeps every published index under that), and the bytes of the names |
| Overlay and exclude | 300 bytes for each path, at most 8,192 paths |
| Postings | 4 bytes for each entry of each posting list that it decodes, from `Lookup` before the reads, at most 64 MiB; a plan over that drops its longest lists, which keeps it a superset of the matches |
| Candidate window | the window ends at 4,096 candidates or 8 MiB of names (each name counted by its bytes plus 64), whichever comes first; the document blocks of each layer are decoded one at a time (at most 2 MiB each) |
| Verification | one decoder, as the blob stream: 10 MiB at first (6 MiB of read-ahead), and 3 times the bytes of the blob that it decodes, 16 MiB for a blob that the pack stores as a delta, so at most 54 MiB. The decoder hands each decoded blob (at most 2 MiB) to one of 4 matchers and charges it until the matcher ends, so the matchers add at most 4 times 2 MiB. The batch of 256 is a unit of scheduling, and no blob is kept after its match. A contract test searches small blobs that the pack stores as deltas of large bases |
| Answer | its encoded bytes, at most 4 MiB, twice for its encoding |

The dictionaries of all repositories share one process cache of 64 MiB, which evicts by the CLOCK rule of the layer cache; a pinned dictionary is charged to its request, so it stays inside the budget. The request reserves the plan, the dictionaries, the hide set, the overlay and the posting sizes before it reads a posting; when that sum passes 128 MiB, it answers from `scan` when the tree has at most 20,000 searched files and 409 `vcs_search_unindexed` otherwise.

A build or a merge is work of the job of a move and runs in its precompute workers (2 at once), which the server owns and `Server.Close` joins. It reserves from the same budget: for a delta, the tree diff (300 bytes for each changed path, at most 20,000 paths) and one blob decoder as above (at most 54 MiB), with the decoded blob held until the writer has taken its trigrams; for a base, a walk of the kept tree index that decodes one block at a time (at most 8 MiB, the decoded block bound of the tree index) and never the whole index, and a writer that holds at most 64 MiB of postings before it spills a run to a bucket file; a merge of runs reads at most 16 runs at once with 1 MiB of buffer each. The job reserves 128 MiB at its start; a job that cannot reserve does nothing, and Retry applies. B6 changes to "at most 10 min, and at most 128 MiB of the service budget".

### Route

This section proposes caller-visible behavior that the spec does not decide; the coordinator decides it before the spec takes it.

`POST /v1/vcs/search`, scopes `node` and `read`, in the objects family. The grant names the repository; the request never does. A POST, and not a GET, because the workspace sends the paths of its dirty set.

Request (JSON, at most 1 MiB):

| Field | Meaning |
|---|---|
| `commit` | The commit whose tree to search. Required. |
| `pattern` | RE2 syntax, or a literal when `regex` is false. 1 to 1,024 bytes. |
| `regex` | Boolean, default false. |
| `ignore_case` | Boolean, default false. Folds case as RE2 `(?i)` does, with Unicode simple folding. |
| `path` | Optional RE2 that a path must match. |
| `exclude` | Optional list of at most 4,096 paths to leave out (the dirty set of a workspace). |
| `limit` | Files to return, 1 to 1,000, default 100. |

Answer 200: `{commit, tree, index_tree, files: [{path, blob, lines_cut, lines: [{number, text, cut, ranges}]}], skipped, complete, reason}`. `files` are in path order. `complete` is true when the answer holds every matching searched file of the tree less `exclude`, and then `skipped` counts every file of the tree that the request admits (path and `exclude`) and that the eligibility rule does not search; when `complete` is false, `skipped` counts those files only in the prefix that the answer covers, up to the point where it stopped, and never the rest of the tree (accepted by the coordinator). `reason` is then `limit` (the answer has `limit` files; the service does not check whether a later file matches), `bytes` (the next matching file would pass the byte bound) or `deadline` (the matching files among the candidates verified before the deadline, a true prefix in path order). A pattern that matches the empty string (such as `x*`) matches on every line of a searched file, as grep does, within the 100-line bound. The text of a line shows each invalid UTF-8 byte as U+FFFD, and its ranges count bytes of that text.

Errors: 400 `vcs_search_invalid` (a pattern that does not parse, a field out of range); 404 `vcs_not_found` (a commit that the repository lacks); 409 `vcs_search_unindexed` (no index within 4,096 changed paths and a tree too large to scan), with `state` `building` (a job for the tip runs or is queued) or `absent` (no ref of `MOTTE_WALK_REFS` reaches the tree, so no job will build it), and for `building` a `Retry-After` header and `retry_after_s`, from the time the last build of the repository took; 503 `vcs_search_unavailable` (nothing could be served before the deadline, or the store failed). The four codes are new in the error table.

### Seam

The index is not an external provider, but a second implementation is what makes the results trustworthy, so the design follows the seam rule:

| Seam | Interface | Suite | Implementations |
|---|---|---|---|
| code-search | `internal/search.Index` | `internal/search/searchtest.Run` | `internal/search/trigram`, `internal/search/scan` |

`scan` is the brute-force search over the blobs of a tree. The suite has its own oracle, written for the suite: a whole-file matcher with an explicit map from byte offsets to lines, and the eligibility rule above. It runs the query classes above, files of 0, 1 and 2 bytes, files over the trigram bound, Unicode case folding, patterns that match the empty string, matches that cross a line end, long lines, generated patterns, and a sequence of updates with every case of the hide rule. It requires the same answer, lines, ranges, `skipped`, `complete` and `reason` included, from the oracle and both implementations, and the prefix rule for an answer with `reason` `deadline`. The service uses `scan` for the overlay and for a small tree without an index.

### Clients

- The node daemon gets a control op `search` with the fields of the route. It calls the route with the base commit of the mount and its dirty paths as `exclude`, scans the dirty files of the upper directory itself, and merges the two lists in path order.
- `jj motte grep PATTERN [-e] [-i] [--path RE] [--limit N] [--json]` calls the op.
- `client.Search` in the Go client calls the route.

### What the indexer needs from the native pack format

The pack format is in its measurement phase and has another owner. The indexer needs:

1. A full build reads every text blob of a tree in path order. A path-ordered blob section lets it do that in large sequential reads.
2. Verification reads candidate blobs at random, in path order. Each blob must decode alone from one ranged read: stored whole or with its delta base close by, in its own compression frame or a small block. Neighbor candidates in path order are then neighbor ranges, and one read serves several.
3. The size of a blob without a read of the blob (the size files of the layers have it), so that a build skips a file over 2 MiB.
4. Nothing in the search index points into a pack. It names blobs by id, so a repack or a compaction does not invalidate it.

## Decisions of the coordinator

1. The route is `POST /v1/vcs/search` with an `exclude` list.
2. Results are in path order, the first `limit` files, with no ranking in this version.
3. A commit without an index: the overlay over the newest index, then `scan` for at most 20,000 searched files, else 409 `vcs_search_unindexed` with `state` and a retry hint.
4. Files over 2 MiB or with a NUL byte are not searched, and the answer counts them in `skipped`.
5. At the deadline, the answer is the verified path-ordered prefix with `complete` false and `reason` `deadline` (200); 503 only when nothing could be served.
6. B1 is split into the classes of "Classes of B1", fixed before step 1; B6 is 128 MiB of the service budget.
7. `github.com/google/codesearch` is a module dependency, pinned in `go.mod`, not vendored.
8. When the answer reaches `limit` files, it has `complete` false and `reason` `limit` without a check of the later files (accepted after the feasibility run).
9. `skipped` counts the unsearched files only in the prefix that the answer covers (all of them when `complete` is true); the route spec says so in the same sentence as `complete`.
10. Gates before the route is enabled in a release: B4 per request and B6 build memory with real reservations, a V3 query that shows the true prefix, and a run of parallel queries and an update stream on one replica with B1 measured under it. V2 p50 (480 against 500 ms) is the first optimization target: the blob decode of the service.

## Plan of changes

Each step lands alone, keeps the contract and the seam rules true, and runs the strict `testtime` check on the packages it changes.

1. Feasibility, not landed: a benchmark in a scratch bookmark that runs the trigram prototype on the real read path of a service (a Linux-sized repository in a filesystem bucket with the latency model, blob reads through the blob stream, the shared read budget, line extraction), over 500 updates with layers and the independent oracle. It measures B1, B2, B4, B5, B6 and B7 as the design states them. The format is fixed only after it passes.
2. `feat(search)`: the query model, the planner adapter, the match and line rules, candidate streams with `Merge` and the one verifier `Verify`, `scan`, and the suite with an oracle of its own; the internal contract is the section "Code search" of `docs/architecture.md`.
3. `feat(search)`: the `MTSX` codec (Elias-Fano dictionary, postings and running counts, front-coded documents and tombstones, first paths of blocks, `OpenWithin` with a budget), with unit tests and two fuzz targets. The streaming writer that the builder needs comes with step 4.
4. `feat(search)`: the `trigram` index with layers, the hide rule and merges, the suite `searchtest`, and the seam row with both implementations, in one change.
5. `feat(server)`: `POST /v1/vcs/search` over `scan` only, with the route row, the scopes, the four error codes, the memory row and the 409 for a tree over 20,000 files, contract tests first, in the same change as the spec.
6. `feat(meta)`, `feat(server)`: the `search_manifests` row and its swap in `meta.Store` with the metatest suite; the move job builds and publishes layers; retire, collection with and without maintenance, retry and repository delete, with lifecycle and race tests on SQLite and PostgreSQL, and the shutdown contract of the workers; the route reads the index; metrics `vcs.search` with the source (`index`, `overlay`, `scan`), candidates, verified files and bytes.
7. `feat(server)`: the overlay for a commit without an index, which lifts the 409 for trees within 4,096 changed paths.
8. `feat(vfs)`: the daemon op `search` with the dirty set, and `jj motte grep`.
9. `perf`: a `search` scenario in `motte-loadtest baseline`, to watch B1, B2 and B5 on each release.
