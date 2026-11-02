# notifier backlog

Design and decisions live in the identity repository: [outbox and notifier as libraries](../../../identity/docs/designs/2026-10-31-outbox-and-notifier-libraries.md)
(sections 4 and 6) and [River or our own Queue](../../../identity/docs/designs/2026-11-01-river-vs-own-queue.md).
Extracted from `notifier-service`; released as v0.1.0. See [CHANGELOG](../../CHANGELOG.md).

## Doing

Parked (2026-11-01). The repository is archived; `go.ralvarez.dev/notifier` v0.1.0 keeps resolving through `go-vanity`. `notifier-service` keeps its delivery domain in its own tree and does not consume this module, so nothing is in flight here. Revive it only if a second app needs the full delivery domain embedded (see the identity design, section 4).

## Next

Parked with the repository. The items below stay as the record of what a revival would need.


- [ ] Move the job queue onto `go.ralvarez.dev/outbox` `Queue`: implement it on the notifier's own `outbox` and `application_queue_state` tables, keep the gate (pause, rate limits through `DeferUntil`, `SentSince`) and run `storetest.RunQueue`. This changes the `Outbox` port, so the library stays v0.x until it is done  #notifier  P2
- [ ] `Enqueue` joins the ambient transaction when a `Transactor` is set (design 4.2 item 1), the property embedded mode exists for; today `Repository.Enqueue` opens its own transaction  #notifier  P2
- [ ] The embedded `email.Mailer` adapter (a `notifier/emailadapter` sub-package) so identity can send durable mail inside its transaction; needs the item above and identity's `Deps.Transactor` (design section 6)  #notifier  P3

## Later

- [ ] Split the console, sender book, domain checks, export and health into sub-packages; they moved whole because they share a package and one `postgres.Store` with the worker (design 4.2 item 4 had them in the service)  #notifier  P3
- [ ] Enable `betteralign` in `task check`: 11 structs in the moved code would be reordered (one is built with a positional literal at `console_applications.go:61`), and run `task lint:doccheck` on it  #notifier  P3
- [ ] Contract tests shared by `postgres` and `memory` (`console`, `store`, `events`) so the two stores cannot drift; `notifier-service` `internal/conformance` overlaps with the `postgres` tests today  #notifier  P3
- [ ] Pluggable channels (design 4.3 option B) only when SMS or Telegram is a real requirement; the worker switches on `Payload.Channel` in one place  #notifier  P3
- [ ] Metrics and tracing baseline (the notifier inbox item): OpenTelemetry in the library code, queue depth, delivery latency, send failures by provider, retries and dead-letter size  #notifier  P3

- [ ] If the module is ever revived, start from the drift, not from a sync: against
  `notifier-service`'s in-tree copy this repository differs in 30 files, 25 exist only in the
  service and 3 only here, and `postgres/db` is byte-identical (2,261 LOC, 8 files) — so the schema
  and migrations are not the problem. `dispatch/` and `transport/` were never here; they would move
  out of the service first, then the service imports the module and deletes its tree.
  Origin: [reuse audit](../../../identity/docs/reviews/2026-11-01-reuse-audit.md)  #notifier  P3

