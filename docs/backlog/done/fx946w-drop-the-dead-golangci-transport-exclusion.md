---
title: 'Drop the `.golangci.yml` exclusion that names `notifier/transport/`'
priority: p3
section: notifier
topics:
    - notifier
---

`.golangci.yml:49` excludes `wrapcheck` for `notifier/transport/(grpc|connect|adminconnect)/`, but this repository has
no `notifier/` directory: the module root *is* the notifier library, and its servers live in the services that import
it. The rule can never match, so the exclusion is dead weight that reads as if it applied.

Delete it (or point it at the packages that really hold unwrapped returns, if the intent was to spare them). Check with
`task lint` before and after: with no match, the count should not move.

**2026-11-10: done.** Deleted the rule (and its comment) from `.golangci.yml`; `task lint` was 0 findings before and
stays 0 after, which confirms the exclusion never matched. No code changed.

