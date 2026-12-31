---
date: 2026-12-21
decision: A patch is always built on its own `release/<x.y.z>` branch, as 0.28.6 and 0.28.7 were, and lands on `main` as a minor does. The rule is in [The patch flow](../../release-process.md#the-patch-flow). Asked to confirm that "patch releases always run on their own release/x.y.z branch", Kyle: "yes".
why: The branch gives a patch the same review, branch CI, gates and landing as a minor, and keeps unrelated work on `main` out of it.
reopen: A patch's branch costs more time than it saves, such as an urgent one-line fix held up by the landing.
---
