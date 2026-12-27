---
date: 2026-12-20
decision: No CI on a PR into a release branch. It merges on `DCO`, the independent reviewer's verdict and the reviewer's own clean local run (drift, typecheck, lint, targeted specs) at the head, in one marker. CI runs on each push to the branch, never cancelled; a watcher finds the breaking merge, holds merges, gives a fix 30 minutes, then reverts it and reopens its PR; 3 hours red stops for the maintainer. The landing needs the tip green, nightly macOS and Windows included.
why: Per-PR CI spent most of the runners and waited hours per PR for checks the branch run repeats. The reviewer runs the local checks because every agent pushes as the maintainer, so an author's own run is self-reported.
reopen: A red branch costs more agent time than per-PR CI saved, or a break the local checks should have caught reaches the branch more than once a week.
---
