---
title: '`Enqueue` joins the ambient transaction when a `Transactor` is set (design 4.2 item 1), the property embedded mode exists for'
priority: p2
section: notifier
topics:
    - notifier
---

today `Repository.Enqueue` opens its own transaction

Done (2026-12-26): Updated `Store.Enqueue` in `postgres/store.go` to check
`postgres.TxFromContext(ctx)` and execute `InsertDelivery` + `InsertOutbox`
on the ambient transaction via `s.q.WithTx(tx)` when present (opening a new
`postgres.RunInTx` otherwise). Added live Postgres integration test
`TestStore_enqueueJoinsAmbientTransaction` in `postgres/store_test.go`
exercising both rollback (delivery and outbox discarded) and commit
(delivery found and outbox claimable) via `libpg.NewTransactor(pool).WithinTx`.
Verified with Docker Postgres: `go test -race ./postgres/...` (`11 passed in
2 packages`), `golangci-lint run ./postgres/...` (`No issues found`).
