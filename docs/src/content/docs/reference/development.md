---
title: "Development"
description: "How to run abay's tests, the side-by-side tests against pg-boss, the stress test and the crash tests."
---

## Running the tests

The tests need a PostgreSQL database. `compose.yaml` starts one on `127.0.0.1:5466` with its data on tmpfs:

```sh
docker compose up -d
go test -race ./...
```

Tests connect to `ABAY_TEST_DATABASE_URL`, by default `postgres://abay:abay@127.0.0.1:5466/abay?sslmode=disable`. Each test creates a schema with a random name and drops it afterwards, so tests run in parallel and leave nothing behind. Tests skip when the database is unreachable; the examples cannot skip, so they fail. Benchmarks run only when asked for: `go test -run '^$' -bench . -benchtime 3s .`

Timing tests are written to pass on slow, shared CI runners. They wait up to 30 seconds for an outcome that must come. A fast path, such as a wake-up, is checked against a slow alternative made long on purpose, not against a small fixed bound. `go test -v` logs the measured latencies.

## Through PgBouncer

To run the suite through PgBouncer, start one in front of the test database and point the tests at it. `ABAY_TEST_LISTEN_URL` sends the tests' LISTEN connections, and the test clients' `ListenConnString`, to the database directly:

```sh
docker run -d --name abay_pgbouncer --network host \
  -e DATABASE_URL=postgres://abay:abay@127.0.0.1:5466/abay \
  -e LISTEN_ADDR=127.0.0.1 -e LISTEN_PORT=6466 -e POOL_MODE=transaction \
  -e AUTH_TYPE=scram-sha-256 -e MAX_CLIENT_CONN=2000 -e DEFAULT_POOL_SIZE=80 \
  edoburu/pgbouncer:latest
ABAY_TEST_DATABASE_URL='postgres://abay:abay@127.0.0.1:6466/abay?sslmode=disable' \
ABAY_TEST_LISTEN_URL='postgres://abay:abay@127.0.0.1:5466/abay?sslmode=disable' \
  go test -race -count=1 -skip '^TestReindexNonOwnerReports$' ./...
docker rm -f abay_pgbouncer
```

Host networking needs Linux. Outside session mode, skip `TestReindexNonOwnerReports`: its `SET ROLE` would stay on PgBouncer's server connections and reach other tests. A few tests fail behind PgBouncer because they assume a direct connection; [`docs/DESIGN.md`](https://github.com/dagimg-dot/abay/blob/main/docs/DESIGN.md) lists them under "PgBouncer".

## Side by side with pg-boss

The side-by-side tests in `compat/` run random sequences of operations on abay and on pg-boss 12.41.0 against the test database and compare every result and the job and queue tables after every step. They need Node.js and are skipped unless `ABAY_PGBOSS_DIR` names a directory with pg-boss in `node_modules`. `compat/package-lock.json` pins it:

```sh
(cd compat && npm ci --ignore-scripts)
ABAY_PGBOSS_DIR=$PWD/compat go test -count=1 ./compat
```

By default the test runs 200 sequences of 60 steps, four at a time, in about a minute. `ABAY_COMPAT_RUNS`, `ABAY_COMPAT_STEPS` and `ABAY_COMPAT_PARALLEL` change that. A divergence is reported with its seed, shrunk to a short list of operations, with the first field that differs; `ABAY_COMPAT_SEED` replays one sequence. [`docs/DESIGN.md`](https://github.com/dagimg-dot/abay/blob/main/docs/DESIGN.md) lists what is compared and what is left out under "Side-by-side tests against pg-boss".

## Stress test

`TestStress` runs several clients on one schema under random load and checks every handler run and every row change afterwards. By default it runs one round of about two seconds of load as part of the suite. `ABAY_STRESS_DURATION` (such as `20m`) runs rounds back to back for that long, each with `ABAY_STRESS_ROUND` of load (default 30s). `ABAY_STRESS_SEED` sets the first round's seed, `ABAY_STRESS_CLIENTS` the number of clients (up to 8) and `ABAY_STRESS_AUDIT=off` leaves out the audit trigger that most checks read. A failed round prints its seed and configuration. The seed fixes the queues and option mixes, not the interleaving, so a rerun may need a few rounds. [`docs/DESIGN.md`](https://github.com/dagimg-dot/abay/blob/main/docs/DESIGN.md) lists what it checks under "Concurrency tests".

```sh
ABAY_STRESS_DURATION=20m go test -race -count=1 -timeout 30m -run '^TestStress$' -v .
```

## Crash tests

The crash tests in `crash/` start their own PostgreSQL containers and kill backends, restart and pause the server, and kill a client process, then check that every job still ends as its options say and that every client recovers by itself. They need Docker with the `postgres:18.7-alpine` and `postgres:13-alpine` images and are skipped unless `ABAY_CRASH=1`:

```sh
ABAY_CRASH=1 go test -race -count=1 -v -timeout 60m ./crash
```

The containers and one small volume have names starting with `abay_crash_`, and the servers listen on `127.0.0.1:5520` to `5529`. Each is removed afterwards, also after a failure, and a run first removes any that an interrupted run left behind. [`docs/DESIGN.md`](https://github.com/dagimg-dot/abay/blob/main/docs/DESIGN.md) lists the scenarios and checks under "Crash tests".

## CI

CI ([`.github/workflows/ci.yml`](https://github.com/dagimg-dot/abay/blob/main/.github/workflows/ci.yml)) runs `go test -race ./...` against PostgreSQL 13, 14, 15, 16, 17 and 18, one job per version. It also checks `gofmt`, `go vet` and `go mod tidy`. On macOS and Windows, where GitHub runs no database, it builds, vets and runs the tests that need none. The database tests skip there, and the root package runs only its `Test` functions, since its examples need a database.

## Code layout

The public package is in the repository root with its tests beside it, and everything else is under `internal/` (SQL builders, schema install, supervisor, scheduler, leader, listener). Design decisions are in [`docs/DESIGN.md`](https://github.com/dagimg-dot/abay/blob/main/docs/DESIGN.md).
