---
date: 2026-12-21
---

2026-12-21, planning decision 8: design reviews run on Fable (`claude-fable-5-2`), and the whole
model split is one table, [Models](../../release-process.md#models): Sonnet 5.5 for mechanical work
(watchers, rebases, ledger updates, doc moves, triage data gathering, cutting branches, the
coordinator's loop), Opus 5.5 for writing code and every code review (independent, delta and
security), Fable 5.2 for design review (`design-drafter`, `plan-dry-run`, a plan's API,
architecture and domain-model reviews). A review on a lower tier than its row does not count and
is rerun; when in doubt, the higher tier (Kyle).
