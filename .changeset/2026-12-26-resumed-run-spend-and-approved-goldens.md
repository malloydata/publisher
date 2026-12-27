---
"@malloy-publisher/skills": patch
---

**A resumed eval run counts the whole run's spend, and the goldens in your repository win.**

- R stores what a run's answers, judging, diagnosis, flip classifier and model reading cost, so `R show` and `--budget-usd` count the whole run after `R begin --resume`. A run whose cost was never stored is named as not in the total.
- `R end` names `R definitions` first when a finished run left terms nobody defined, while the step it needs is still open. After `R end`, `R definitions` says the run has ended instead of saying to begin another one.
- A run resumed with another `--agents-version` or skills commit lists both on its row, in the order they worked on it.
