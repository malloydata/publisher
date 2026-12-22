---
date: 2026-12-20
decision: A release branch lands on `main` as a merge commit, through the admin bypass of `main`'s squash merge queue: one admin action per minor. The branch is kept afterwards.
why: Each PR's identity (its title, number and independently revertable diff) must survive landing, and bisect must reach it. A squash of the branch would lose all three.
reopen: GitHub's merge queue gains a merge-commit landing for one PR, or a landing's merge commit breaks a release tool that reads `main`'s first-parent line.
---
