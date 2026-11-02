---
title: 'Split the console, sender book, domain checks, export and health into sub-packages'
priority: p3
section: notifier
topics:
    - notifier
---

they moved whole because they share a package and one `postgres.Store` with the worker (design 4.2 item 4 had them in the service)
