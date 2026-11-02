---
title: 'Contract tests shared by `postgres` and `memory` (`console`, `store`, `events`) so the two stores cannot drift'
priority: p3
section: notifier
topics:
    - notifier
---

`notifier-service` `internal/conformance` overlaps with the `postgres` tests today
