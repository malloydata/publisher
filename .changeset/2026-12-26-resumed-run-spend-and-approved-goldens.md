---
"@malloy-publisher/skills": patch
---

**A resumed eval run counts the whole run's spend, and the goldens in your repository win.**

- R stores what a run's answers, judging, diagnosis, flip classifier and model reading cost, so `R show` and `--budget-usd` count the whole run after `R begin --resume`. A run whose cost was never stored is named as not in the total.
