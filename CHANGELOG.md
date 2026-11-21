# Changelog

All notable changes to this project are documented in this file. The format
follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the
project adheres to [Semantic Versioning](https://semver.org/).

## [Unreleased]

## [0.3.0] - 2026-11-21

### Added
- `Application`, `PushSettings`, `ApplicationStore` and `ApplicationBook`: an application is now a row
  (`postgres/migrations/00011_applications.sql`) instead of a key in the apps file, and its push
  identity and rate limits come from the registry. `postgres.Store.SeedApplication` inserts what is
  missing and never overwrites a row, so the apps file is a seed and a console edit survives a boot.
- `mail.Router.WithRegistry` and `webpush.Router.WithRegistry`: a registered application with no apps
  file entry sends through the shared relay or its saved push settings, and an archived application
  does not send.
- `SenderCatalog.WithApplications`: a registered application's limits win over the file's.

### Changed
- The wrapcheck ignore list names the modules as they are published (`go.ralva.dev/lib/errkind`,
  `go.ralva.dev/lib/db/postgres`, `go.ralva.dev/lib/outbox`), so the lint gate passes again.

Upstreamed from the ralvasend copy, which is the only consumer; no API changes to the delivery path.

## [0.2.0] - 2026-11-07

### Changed
- **Breaking:** the module path is `go.ralva.dev/notifier` (was `go.ralvarez.dev/notifier`); every import changes. The old host keeps serving the earlier tags. Minor bump.

- The backlog is one file per item now: `docs/backlog/project.md` plus one file per item under `pending/`, `active/`, `done/` and `archive/`, with the item id in the filename. `docs-architect` 1.1.0 documents both layouts (this one and the list). Documentation only: no runtime change.

## [0.1.0] - 2026-11-01

Extracted from `notifier-service` (commit `d068628`, the event relay already on `go.ralva.dev/outbox`).
Code moved as it was, with imports rewritten to `go.ralva.dev/notifier`; no behaviour changed.

### Added

- The delivery model and ports: `Delivery`, `Channel`, `Status`, `Payload`, `Job`, `Attempt`, `Repository`,
  `Outbox`, `Pruner`, `EmailSender`, `PushSender`, `Dispatcher`.
- `Service` (`SendEmail`, `SendPush`, `GetDelivery`, `ListDeliveries`), `Worker` (retry with
  `outbox.Delay`/`outbox.Jitter`, permanent failures, per-application rate limits through `Defer`),
  `PollDispatcher`, `Retention`.
- `EventRelay`, `OutcomeEvent` and `EventSink`: outcome events relayed through `outbox.Relay`.
- `Console`, `Admin` and the sender book: dead letters, bulk retry and discard, delivery history and export,
  queue pause and resume, failure statistics, SPF/DKIM/DMARC checks (moved whole because they share one store
  with the worker; see the design note).
- `postgres`: the store, sqlc-generated queries and the ten goose migrations, with `Migrations`,
  `MigrationsDir` and `SchemaVersionTable` (`notifier_service_schema_version`, the deployed name).
- `memory`, `channel/{mail,webpush,logging}`, `health`.
- `notifiertest`: `New()` returns a `Harness` (`Service`, `Repo`, recording `Email` and `Push`) and `Deliver` makes one
  dispatcher pass, so a consumer's tests send and assert without a database or a service.
- Tooling copied from `outbox`; `task sqlc:generate` and `task sqlc:check`.

[Unreleased]: https://github.com/ralvarez-go/notifier/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/ralvarez-go/notifier/releases/tag/v0.1.0
