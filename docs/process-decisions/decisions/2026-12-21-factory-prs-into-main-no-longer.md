---
date: 2026-12-21
---

2026-12-21 (superseded 2026-12-22): [factory PRs](../../release-process.md#factory-prs) (into `main`) no longer wait for CodeRabbit. One whose independent
review and delta reviews passed merges once CI is green and every CodeRabbit thread is answered.
When CodeRabbit did not review it (its quota), `@coderabbitai review` is posted after the merge
and any finding becomes a follow-up PR (retro, Kyle).
