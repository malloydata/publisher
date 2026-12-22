---
date: 2026-12-22
---

2026-12-22: PRs on a release branch never append to a shared list, table or guide. Each adds its
own file, and a generator assembles the shared page. From 0.30.0 an upgrade note is one file under
`docs/upgrading/<minor>/`, and `scripts/release/upgrade-guide.mjs` writes
`docs/upgrading-to-<minor>.md` once, before the branch lands; the drift check fails when the two
differ. The page is not committed earlier, since every PR would conflict on it again. Fourteen
0.29.0 PRs edited `docs/upgrading-to-0.29.md`, so each merge made the others rebase. 0.29.0 and
older guides stay as they are (Kyle).
