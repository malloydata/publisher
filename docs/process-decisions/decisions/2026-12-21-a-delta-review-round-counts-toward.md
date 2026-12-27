---
date: 2026-12-21
---

2026-12-21: a delta review round counts toward the two-delta limit unless every changed line is
docs, comments or specs, or the reviewer names each code change and why it only narrows behavior
(fails closed); a change to a gate's decision (what passes, holds or merges) always counts. Every
round still gets a delta review, and every delta summary says `Round counts: yes|no (<why>)`, a
`no` listing the code changes it relies on. Security-path and gate-loosening PRs still go to the
maintainer at the end (retro, Kyle).
