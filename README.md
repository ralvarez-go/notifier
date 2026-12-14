# notifier

Email and Web Push delivery for Go, extracted from `notifier-service`: idempotent enqueue per
`(application, key)`, a worker with exponential backoff, permanent-failure classification, per-application
rate limits and pause, an attempt history, dead letters an operator can retry, and outcome events relayed
through [`outbox`](https://go.ralva.dev/lib/outbox). Pre-release.

| Package | What |
|---|---|
| `notifier` | model, ports, `Service`, `Worker`, `PollDispatcher`, `Retention`, `EventRelay`, `Console`/`Admin` |
| `notifier/postgres` | pgx + sqlc store and embedded goose migrations (`Migrations`, `MigrationsDir`, `SchemaVersionTable`) |
| `notifier/memory` | in-memory store for tests and single-process use |
| `notifier/channel/{mail,webpush,logging}` | sender routers over `go.ralva.dev/lib/email` and `go.ralva.dev/lib/webpush` |
| `notifier/health` | health checks over the store and worker |
| `notifier/notifiertest` | test support: a `Service`, `Worker` and dispatcher over `memory` with recording senders; no database |

Apply the schema with `go.ralva.dev/lib/db/postgres/migrate`:
`migrate.Config{FS: postgres.Migrations, Dir: postgres.MigrationsDir, TableName: postgres.SchemaVersionTable}`.
The table name is the one `notifier-service` already uses, so its database needs nothing re-applied.

MIT. See [LICENSE](LICENSE).
