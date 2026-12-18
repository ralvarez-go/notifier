# notifier — agent guide

Email and Web Push delivery as a library: a `Delivery` goes in, a `Worker` sends it through a
channel with retries, rate limits and an attempt history, and outcomes are announced as events.
The domain of `notifier-service`, extracted so an app can embed it against its own database.
The deployable (RPC transports, operator console UI, NATS dispatch, authentication, config) stays
in `notifier-service`. Design: `libraries/go/identity/docs/designs/2026-10-31-outbox-and-notifier-libraries.md`.

## Commands

- `task test` (`go test -race -count=1 ./...`; the `postgres` package starts a container),
  `task lint`, `task check` is the full gate, `task fmt`, `task sqlc:generate`, `task tag VERSION=x.y.z`
- `task scan:deps` — osv-scanner over every lockfile, all ecosystems (advisory; needs network).

## Layout

- root (`package notifier`): the delivery model, ports (`Repository`, `Outbox`, `Pruner`,
  `EmailSender`, `PushSender`, `Dispatcher`), `Service`, `Worker`, `PollDispatcher`, `Retention`,
  `EventRelay` (an adapter over `go.ralva.dev/outbox`), and the operator operations on
  deliveries (`Console`, `Admin`: dead letters, retry, history, export, queue pause, sender book,
  domain checks)
- `postgres/` (sqlc under `postgres/db`, embedded goose migrations in `postgres/migrations`),
  `memory/`, `channel/{mail,webpush,logging}`, `health/`, `notifiertest/` (test support; production code must not import it)

## House rules

- The root imports no driver. Adapters are sibling packages.
- Schema changes are forward-only goose migrations, regenerated through sqlc (`task sqlc:generate`).
  The goose version table keeps its deployed name, `notifier_service_schema_version`.
- Deciding whether to notify (rules, preferences) stays in the owning application; the caller
  supplies the recipient and the rendered content.
- Pre-1.0: the `Outbox` port may move into `go.ralva.dev/outbox` (its `Queue`), which would break it.
- Additive changes only between tags; TDD; extend a kit only when a second consumer imports it.
