---
"@malloy-publisher/skills": patch
---

**A resumed eval run counts the whole run's spend, and the goldens in your repository win.**

- R stores what a run's answers, judging, diagnosis, flip classifier and model reading cost, so `R show` and `--budget-usd` count the whole run after `R begin --resume`. The total never falls on a resume. A run whose cost was never stored is named as not in the total.
- `R end` names `R definitions` first when a finished run left terms nobody defined, while the step it needs is still open. After `R end`, `R definitions` says the run has ended instead of saying to begin another one.
- A run resumed with another `--agents-version` or skills commit lists both on its row, in the order they worked on it.
- `pull_set.py --base <folder>` scores the set in that folder, the approved set in your repository. A golden a run repaired, a question from the logs, or a person's review or retire waits and is not used until a person rejects it or merges it: the pull, `R show` and `R end` name each by id. `--take-waiting` puts the waiting changes in the set, for a pull request, and `R begin` refuses to measure a copy that holds them.
- A resumed run keeps the questions and goldens it measured, and its own repairs, whatever a pull request changed since, so it can still decide. On a new machine, pull with `--workflow <W>` before `R begin --resume <W>`. The report names what changed.
- A pull with no `--base` scores the newest stored goldens, as before, and says nobody approved them in a pull request.
