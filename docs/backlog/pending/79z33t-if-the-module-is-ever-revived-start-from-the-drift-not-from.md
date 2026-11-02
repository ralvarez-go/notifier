---
title: 'If the module is ever revived, start from the drift, not from a sync: against `notifier-service`''s in-tree copy this repository differs in 30 files, 25 exist only in the service and 3 only here, and `postgres/db` is byte-identical (2,261 LOC, 8 files) — so the schema and migrations are not the problem. `dispatch/` and `transport/` were never here; they would move out of the service first, then the service imports the module and deletes its tree. Origin: [reuse audit](../../../../identity/docs/reviews/2026-11-01-reuse-audit.md)'
priority: p3
section: notifier
topics:
    - notifier
---
