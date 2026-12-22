---
date: 2026-12-21
---

2026-12-21, planning decision 1: kickoff is gated per PR row by `scripts/release/plan-check.mjs`:
a row starts when it is ready to start (scope, design, reservations) and lands when it is ready to
land (consumers, rollout, monitoring); an unparsable plan fails closed (Kyle).
