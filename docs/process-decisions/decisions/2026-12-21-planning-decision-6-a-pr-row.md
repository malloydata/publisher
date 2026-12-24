---
date: 2026-12-21
---

2026-12-21, planning decision 6: a PR row is split when it crosses more than one domain directory
(`docs/design/server-structure.md` §2) or is likely over 100 files (CodeRabbit's limit);
`plan-check.mjs` warns on a row naming more than one domain (Kyle).
