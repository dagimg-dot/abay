# abay

[![Release](https://img.shields.io/github/v/release/dagimg-dot/abay)](https://github.com/dagimg-dot/abay/releases)
[![Go Reference](https://pkg.go.dev/badge/github.com/dagimg-dot/abay.svg)](https://pkg.go.dev/github.com/dagimg-dot/abay)

A job queue for Go that keeps its queues and jobs in PostgreSQL. Send a job in the same transaction as your data, and workers in any of your processes pick it up. No broker, no extra service.

**Docs: [abay-go.netlify.app](https://abay-go.netlify.app)**

```sh
go get github.com/dagimg-dot/abay
```

```go
type welcome struct {
	Email string `json:"email"`
}

abayClient, err := abay.New(abay.Config{ConnString: os.Getenv("DATABASE_URL")})
if err != nil {
	return err
}
if err := abayClient.Start(ctx); err != nil {
	return err
}
defer abayClient.Stop(context.Background())

// Error handling trimmed below; the quick start has all of it.
abayClient.CreateQueue(ctx, "welcome-email", abay.QueueOptions{})

abayClient.WorkJob(ctx, "welcome-email", func(ctx context.Context, job *abay.Job) error {
	return nil // nil completes the job; an error fails it and it is retried
}, abay.WorkOptions{})

abayClient.Send(ctx, "welcome-email", welcome{Email: "ada@example.com"}, abay.SendOptions{})
```

The complete program is the [quick start](https://abay-go.netlify.app/start/quick-start/).

Already have a `*pgxpool.Pool`? Pass it instead of a connection string. abay runs on it and never closes it:

```go
abayClient, err := abay.New(abay.Config{Pool: pool})
```

## Features

- Jobs sent inside your own `pgx.Tx`, so they commit or roll back with your data
- Retries with backoff, dead letter queues and redrive
- Queue policies: `short`, `singleton`, `stately`, `exclusive`, `key_strict_fifo`
- Cron, RRULE and interval schedules (down to 100 ms), stored in the database
- Flows: jobs that wait for other jobs, across queues
- Pub/sub, group concurrency limits, update and upsert
- SQL functions (`abay.send` and friends) for triggers, `pg_cron` and other languages
- Workers wake on sends, NOTIFY and due times instead of waiting for the next poll

Requires Go 1.25+ and PostgreSQL 13 to 18. The only dependency is [pgx v5](https://github.com/jackc/pgx).

## Status

The latest release is v0.3.0. Until v1.0.0 the API and the database schema may change in a minor release (v0.2.0, v0.3.0), and the release notes will say how to upgrade. abay has not run in production yet.

## Credits and license

abay's design and SQL are derived from [pg-boss](https://github.com/timgit/pg-boss) by Tim Jones (MIT). See [what abay changes](https://abay-go.netlify.app/improvements/) and the [design notes](docs/DESIGN.md).

MIT. See [`LICENSE`](LICENSE) and [`NOTICE`](NOTICE).
