---
title: '`Enqueue` joins the ambient transaction when a `Transactor` is set (design 4.2 item 1), the property embedded mode exists for'
priority: p2
section: notifier
topics:
    - notifier
---

today `Repository.Enqueue` opens its own transaction

Progress (2026-12-26): Updated `Store.Enqueue` in `postgres/store.go` to check
`postgres.TxFromContext(ctx)` and execute `InsertDelivery` + `InsertOutbox`
on the ambient transaction via `s.q.WithTx(tx)` when present (opening a new
`postgres.RunInTx` otherwise). Verified `go test -race -short ./...` (97 passed)
and `golangci-lint run ./postgres/...` (0 issues). Remaining: add a
Postgres-backed integration test exercising `Transactor.WithinTx` commit and
rollback joining (requires live Postgres / testcontainers).
