---
title: 'Move the job queue onto `go.ralvarez.dev/outbox` `Queue`: implement it on the notifier''s own `outbox` and `application_queue_state` tables, keep the gate (pause, rate limits through `DeferUntil`, `SentSince`) and run `storetest.RunQueue`. This changes the `Outbox` port, so the library stays v0.x until it is done'
priority: p2
section: notifier
topics:
    - notifier
---
