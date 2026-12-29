# AGENTS.md

Rules for AI coding agents in this repository.

## Read first

Read `docs/architecture.md` before you change behavior. It is the contract. A difference from it is a defect. A spec change updates the spec in the same pull request.

## Public repository

This repository is public. No file, commit message, branch name, pull request title or body, or comment may name an internal project, host, address, bucket, person or product of a caller. Use "workspace" for the identity concept and "the caller" or "a control plane" for the client.

The CI job `leak` runs `go tool leaklint` (majorcontext/tools) against the secret `LEAK_DENYLIST`. It builds the tool from `main`, and the tree of the change is only its input. Never commit denylist content.

## Tests

- Write the failing contract test first for a change in what a caller receives.
- Write a unit test only for pure code: codecs, the grant, the pack format.
- Name the failure a test catches before you write it.
- Added test lines stay at or below added code lines, except the failing-first proof of a fix, which has no line limit.
- No wall-clock waits in tests: `time.Sleep` and `time.After` only inside a `synctest.Test` bubble; otherwise use channels. A wait that no bubble can hold, such as a cross-process wait, carries a `//lint:allow wallclock REASON` comment on its line. The analyzer `wallclock` of majorcontext/tools enforces this (`go tool lint`).
- A test passes at any speed of the machine. A wait for something that must happen has no deadline of its own: when it never happens, the `-timeout` of `go test` ends the run and prints every goroutine. Two waits keep a deadline: one that is itself under test, and one on a kernel mount or another process, which can hang where `-timeout` cannot end it. A client of a test server has no time budget: use `testserver.Server.Client` or `client.WithBudget(0)`, because the default budget of a call is 2 s.
- Run Go tests with `-race`.
- Before every land, run the strict `testtime` check (allowance 1.00) on each package that you changed and on each package that imports a test helper that you changed, with the variables of Checks: `MOTTE_TEST_PG_BIN=/usr/lib/postgresql/17/bin MOTTE_TEST_REQUIRE_PG=1 GORACE=atexit_sleep_ms=0 go test -race -count=1 -p 1 -json ./internal/server ./internal/store | go tool testtime`. It must pass. `GORACE=atexit_sleep_ms=0` stops the race detector from sleeping 1 s when each test binary exits, as CI and the land runner do, so a package time is the time of its tests. The check of the land runner allows 1.15 times the budget and so hides an overrun that CI reports.
- A test is at most 10 s and a package at most 10 s, unless `testdata/test-time-budget.txt` says more. Make a slow test fast; raise a budget only with a stated reason in the same change. `testtime` of `majorcontext/tools` enforces the budget in CI. CI times each package alone (`go test -p 1`), so a package time is its own cost.

### Test cost

Test time differs by machine, so the repository limits the causes of slow tests exactly and keeps time only as a calibrated backstop.

- Every top-level `TestXxx` calls `t.Parallel()` on its own `t`, directly or through a helper of the same package that calls it. A test that cannot run in parallel is listed in `testdata/serial-tests.txt`, one `package TestName reason` per line, where `package` is the import path below the module path. A line without a reason, and a line that names a test that does not exist or already runs in parallel, fails the analyzer `paralleltests` of majorcontext/tools.
- PostgreSQL tests use `MOTTE_TEST_DATABASE_URL` when it is set; with `MOTTE_TEST_DATABASE_DISPOSABLE=1` too, `pgtest` treats that server as throwaway, turns off `fsync`, gives each test a copy of a template database and drops them at the end, as on its own cluster, which CI sets for its service container. Otherwise `pgtest` starts one throwaway cluster for each package from `initdb` and `postgres` on `PATH` or in `MOTTE_TEST_PG_BIN`, and the cluster counts as one process. `MOTTE_TEST_REQUIRE_PG=1` makes a missing database fail the test instead of skipping it. The check `budget` of `.ward/checks.json` sets both, with the PostgreSQL 17 binaries of the box image, so the land gate runs every PostgreSQL test.
- A test helper that starts a server (`testserver.Start`), creates a PostgreSQL schema (`pgtest.Pool`) or starts a process (`testcount.Command`) counts it through `testcount` of `majorcontext/tools`. A package that uses these helpers calls `testcount.Run` from its `TestMain`; the helpers fail a test in a package that does not. At the end of the run the package prints one line `testcount {"processes":N,"schemas":N,"servers":N}`. Under `-count=N` the counts are those of one run. A cached run prints the same line.
- `testdata/test-time-budget.txt` holds one limit for each count: `count PATH NAME MAX` for one package, `count default NAME MAX` for a package without its own line. A package or name without a line, and without a default, has the limit 0. `testtime` of `majorcontext/tools` fails a package whose count passes its limit and prints the counts. A change that raises a count raises its line in the same diff and states why.
- `testtime` runs a fixed calibration workload (a CPU loop and a loop of file create, write, stat and remove) after the test stream ends, when the machine is idle. The line `calibrate SECONDS` of the budget file is the calibration time on the reference runner, the GitHub `ubuntu-latest` job. `testtime` multiplies every time budget by measured divided by reference, and never by less than 1. It prints the calibration time and the factor.
- `testtime` prints, for each package, the sum of the time of its leaf tests divided by the wall time of the package. The ratio has no limit.

## Provider seams

- Put each external provider behind an interface that the consumer owns. See `docs/architecture.md` "Provider seams".
- Give each seam a conformance suite that every implementation runs, and at least two implementations. A local or in-memory implementation counts.
- Import a provider SDK only in an implementation package or under `cmd/`.
- Name a provider host only in a file of `testdata/provider-hosts.txt`. A non-Go file under `deploy/` may name a provider host without a listing; a Go file under `deploy/` follows this rule. The YAML scan covers only `.github` and `charts`.
- Update the seams table in the same diff as a change to a seam.
- A seam that does not meet the rule is a gap row in the table and a line of `testdata/seam-gaps.txt`. The list only shrinks.
- `seams` of `majorcontext/tools` enforces these rules in `go test`.

## Comments

Write no comment by default. A comment states why: a constraint, a hazard, or a rejected alternative. It never restates the code. It carries no history, no date, no person, no pull request number and no path to justify the code.

## Style

- Use standard Go style. Run `gofmt` and `go vet`.
- Use ASD-STE100 Simplified Technical English for prose. Use one term for one concept and the active voice.
- Write tooling in Go.

## Commits and pull requests

- Use Conventional Commit subjects: `type(scope): description`, lowercase, no final period.
- Squash merge.
- A commit body gives the problem, the design, the semantic change and the verification. Hard-wrap it at 76 columns.
- Do not hard-wrap a pull request body.
- Add no attribution footer.

## Checks

ward lands a branch onto `main` only after it runs the checks of `.ward/checks.json`; the file mirrors the commands below in two checks, because the runner runs the checks of a repository one after another: `static` (build and vet for Linux and for darwin, lint, gofmt) and `budget`, which runs every test with `-race` and so covers a plain `go test`. `budget` first compiles every package and test in parallel with `go list -export`, because `-p 1` also compiles and reads the build cache one package at a time. It then runs `go vet -race` in parallel and the tests with `-vet=off`, for the same reason: `static` vets without `-race` and does not see a file that only a race build has. Its check `budget` runs the `testtime` command with `-time-allowance 1.15`, because the land runners are slower than the CI reference: the counts of processes, servers and schemas stay strict, and the time limits grow by that factor beside the calibration factor. CI keeps the strict limits. The CI job `tofu` runs the last two commands below: they validate `deploy/cloudflare/tofu` and `deploy/gcp/tofu` against their committed lock files, and run the tests of the second one, which use no account. It also validates the second one with Terraform 1.15.5 and runs its plan tests, with the lock file `deploy/gcp/terraform/lock.hcl`; change the provider versions in both lock files together. It is not a ward check, because the init downloads the providers and a ward check has no network.

The CI workflow `compat` runs the release check of operations.md: it builds the motte-vfsd of the previous release tag and the jj of the commit, and runs `e2e/linux` as root under `testtime`, because the test mounts FUSE and overlayfs. This job runs on x86-64 and on arm64. It is not a ward check, because a ward check has no root. Without root the test skips, so the check `budget` runs it as a skip.

The CI workflow `kernel` runs the tests of `e2e/linux` that need no `jj` and no registrar in a virtual machine with one pinned kernel. It runs on a release tag and on a pull request that changes the takeover, the mounts or their tests. The kernel version and its checksums are in `.github/workflows/kernel.yml`; the version follows the kernel of the machines that run the plugin.

```bash
go build ./...
GOOS=darwin go build ./...
go vet ./...
GOOS=darwin go vet ./...
GOOS=linux GOARCH=386 go vet ./...
go tool lint ./...
go list -race -test -deps -export ./... >/dev/null
go vet -race ./...
MOTTE_TEST_PG_BIN=/usr/lib/postgresql/17/bin MOTTE_TEST_REQUIRE_PG=1 GORACE=atexit_sleep_ms=0 go test -race -vet=off -count=1 -p 1 -json ./... | go tool testtime
test -z "$(gofmt -l .)"
LEAK_DENYLIST="$(cat denylist.txt)" go tool leaklint
tofu -chdir=deploy/cloudflare/tofu init -backend=false -lockfile=readonly && tofu -chdir=deploy/cloudflare/tofu validate
tofu -chdir=deploy/gcp/tofu init -backend=false -lockfile=readonly && tofu -chdir=deploy/gcp/tofu validate && tofu -chdir=deploy/gcp/tofu test
```
