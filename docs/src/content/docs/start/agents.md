---
title: "Using abay with AI agents"
description: How coding agents read these docs, and the rules an agent should follow when it writes code with abay.
---

Coding agents such as Claude Code, Cursor and Codex can read every page of these docs as Markdown. Point your agent at [`llms.txt`](/llms.txt), or paste a page's Markdown into a chat with the links under each page title.

## What the site serves

| URL | What it holds |
|---|---|
| [`/llms.txt`](/llms.txt) | What abay is, the rules below, and a link to every page's Markdown, in the order of the sidebar. |
| [`/llms-full.txt`](/llms-full.txt) | Every page in one file. |
| A page's URL with `.md` instead of the trailing slash | That page as Markdown, for example [`/guides/workers.md`](/guides/workers.md). |
| Any page, requested with `Accept: text/markdown` | That page as Markdown. Claude Code, Cursor and OpenCode send this header. |

Each HTML page also names its Markdown in a `<link rel="alternate" type="text/markdown">`. Go's own documentation is on [pkg.go.dev](https://pkg.go.dev/github.com/dagimg-dot/abay), and `go doc github.com/dagimg-dot/abay` prints it in a terminal. Runnable examples are the `example_*_test.go` files in the repository; the test suite runs every one.

## Rules for writing code with abay

- **Start, then Stop with a fresh context.** Call `Start` before any other method. On shutdown call `Stop` with a new context whose deadline outlasts `Config.StopTimeout` (30 s by default) plus `abay.StopHandlerWait` (3 s), not the signal's context, which is already cancelled.
- **Create queues before sending.** `CreateQueue` on an existing queue does nothing, so call it at startup. A send to a missing queue fails with `ErrQueueNotFound`.
- **An empty id is a refused send.** `Send` returns `""` and a nil error when the queue's policy, a throttle or a debounce refuses the job. Check the id, not only the error.
- **Handlers run at least once, not exactly once.** A job can run again after a timeout or a crash, so make handlers safe to repeat, and return when their context is done.
- **`Work` fails the whole batch.** An error from a `Work` handler fails every job of its batch. Use `WorkJob` unless the jobs are processed together.
- **Send in your transaction with `SendOptions{DB: tx}`.** The job then commits or rolls back with `tx`. Workers in other processes see it at once only if the queue was created with `Notify: true`; otherwise at their next poll (2 s by default).
- **Optional settings are pointers.** Set them with `abay.Ptr`, for example `RetryLimit: abay.Ptr(0)`. Durations on queues and jobs must be whole seconds; only `SendOptions.StartAfter` may hold fractions.
- **`RetryLimit` counts retries.** `RetryLimit: abay.Ptr(3)` allows 4 attempts. The default is 2 retries with no delay.
- **Payloads are JSON.** Read one with `job.Unmarshal(&v)`, or use `abay.NewTypedQueue[T]` to have the compiler check what is sent and get it decoded.
- **Test errors with `errors.Is`.** Errors wrap sentinels such as `ErrQueueNotFound`, `ErrNotSettled` and `ErrInvalidArgument`. See [Errors and warnings](/reference/errors/).
- **One of `ConnString` or `Pool`.** Set exactly one in `Config`. abay closes a pool it opened from `ConnString` at `Stop`, and never closes a pool you pass in.
- **Queue names** hold letters, digits, `_`, `-`, `.` and `/`.

## A prompt to start from

> Use the Go package github.com/dagimg-dot/abay. Read https://abay-go.netlify.app/llms.txt first and follow its rules. Check method signatures with `go doc` before using them.
