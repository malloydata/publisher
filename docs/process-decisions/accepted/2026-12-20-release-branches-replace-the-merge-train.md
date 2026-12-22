---
date: 2026-12-20
decision: Release branches replace the merge train from 0.29.0. A minor's PRs squash-merge into `release/<minor>` with one independent agent review, and no human approval; `main` is merged forward after each patch.
why: The train needed a human approval per PR to reach `main`, which made the maintainer the bottleneck, and a maintainer-run replay at release. Conflicts are cheap for agents to resolve in forward merges.
reopen: Forward merges cost more than a day of agent time in a minor, or a release branch's landing conflicts with `main`.
---
