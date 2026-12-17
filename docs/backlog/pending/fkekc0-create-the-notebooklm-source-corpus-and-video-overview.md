---
title: Create the NotebookLM source corpus and video overview
priority: p3
section: notifier
topics:
    - docs
    - video
    - notebooklm
---
Build a grounded source corpus for Gemini Notebook (NotebookLM) with `notebook-source-writer`, then generate the video overview.

Planned corpus under `docs/learning/notifier/`:
- `00-overview.md`: the notification library and the ideas worth a video.
- `01-reliable-delivery.md`: idempotent enqueue, exponential backoff and permanent-failure classification.
- `PROMPTS.md`: upload order, video/audio prompts, study questions and verification checks.

Video ideas:
- "Reliable delivery: idempotent enqueue, backoff, failure classification"

Acceptance: `scripts/check_corpus.py docs/learning/notifier --repo .` passes, `PROMPTS.md` has video and audio prompts, and the generated video overview is reviewed for citations, grounded numbers and code references.