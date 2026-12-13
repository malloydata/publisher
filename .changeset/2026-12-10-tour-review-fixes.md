---
"@malloy-publisher/skills": patch
---

Fixes from the review of the intro to Publisher, its apps and the eval loop

- **The eval loop's unattended run (`eval.py optimize`)** ends cleanly when a baseline check is
  unverified, instead of crashing and leaving the run locked. It puts back an edit it did not keep,
  records the candidate's edit rather than the baseline's, and serves each model it measures.
- **The latency loop** no longer refuses a valid rollup whose measure is filtered on a joined field,
  reads stored views and named queries as the replay reports them, compares a confirm only against
  a real baseline, and keeps fractional daily traffic instead of rounding it to zero.
- **The data-app kit** keeps keyboard focus when a page redraws, clears stale notes on an empty
  block, and reports a failed start in `?check=1`. A share's total now counts only rows that have a
  value, so shares where some rows have none come out larger and correct.
- **The optimization app** links each summary to the right page, labels a query that got slower as
  slower, and waits for every table before `?check=1` passes.
- **The intro to Publisher** is rewritten in plain words throughout, with a short list of the words
  a newcomer will meet.
