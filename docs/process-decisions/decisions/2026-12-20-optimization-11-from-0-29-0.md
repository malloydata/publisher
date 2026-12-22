---
date: 2026-12-20
---

2026-12-20, optimization 11: from 0.29.0 the release loop is driven by scripts and the ledger (watchers, merge-when-green, landing-report, ledger claim and record) with a Sonnet 5.5 coordinator that claims the next ready step and dispatches the agent it names. Exceptions go to an Opus agent or the maintainer: a red run past its window, a verdict of 'Needs eyes on the code' or 'Do not merge', a flagged section, or any decision. It starts once #2912, #2909 and #2928 merge.
