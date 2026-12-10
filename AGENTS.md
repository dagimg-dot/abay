# AGENTS.md

Notes for coding agents working on abay itself. For writing code that *uses* abay, read
[`docs/src/content/docs/start/agents.md`](docs/src/content/docs/start/agents.md), served as
<https://abay-go.netlify.app/llms.txt>.

## What is where

- The package `abay` is the repository root: `client.go`, `send.go`, `worker*.go`, `settle.go`,
  `flow.go` and the rest. Its SQL is built in `internal/plans`, and the schema and its versions live
  in `internal/schema`.
- Background loops have their own packages under `internal/`: `supervisor`, `timekeeper`
  (schedules), `resolver` (flows), `leader`, `listener`, `claimtimer`.
- `example_*_test.go` are runnable examples. The docs show parts of them, so they are documentation.
- `docs/` is the docs site (Astro and Starlight, built with bun). `docs/DESIGN.md` explains the
  design and every change from pg-boss.
- `compat/` holds the side-by-side tests against pg-boss, and `crash/` the crash tests. Both are
  opt-in; see `docs/src/content/docs/reference/development.md`.

## Running the tests

```sh
docker compose up -d          # PostgreSQL on 127.0.0.1:5466, data on tmpfs
go test -race -count=1 ./...  # about 2 minutes
```

Tests skip when the database is unreachable, but the examples fail. Each test uses a schema of its
own, so tests run in parallel.

## Rules for changes

- Every bug fix comes with a test that fails without the fix. Check that it does.
- The docs tests in `docs_test.go` pin the docs to the code:
  - A block marked `<!-- example: FILE REGION -->` must equal the lines between
    `// docs:begin REGION` and `// docs:end REGION` in that example file, and
    `<!-- output: FILE FUNC -->` must equal that example's `// Output:`. Change the example
    first, then copy the region into the page.
  - `reference/configuration.md` lists every `Config` field with its type.
  - `reference/api.md` lists every exported function and `Client` and `TypedQueue` method with its
    exact signature.
- The SQL functions installed in the schema are compared with
  `internal/schema/testdata/schema.json`. Changing one means changing that file.
- Run `gofmt` and `go vet`. Build the docs with `cd docs && bun run build` when they change.
- Commit messages follow Conventional Commits (`fix:`, `docs:`, `refactor:`), one change per
  commit, and say why.
- Write docs in plain, short sentences: say what a thing does and what to do, without marketing
  words.
