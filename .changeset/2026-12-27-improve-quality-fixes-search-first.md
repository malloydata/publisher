---
"@malloy-publisher/skills": patch
---

The eval loop's quality run fixes search before answers

A quality run now works for the `first_search` objective unless told otherwise: right answers alone do not end it while search still misses a field an answer needs. It aims its search changes first at the questions answered wrongly, does not stop as stalled while one of them has a missing field no change has aimed at, and asks for a reason that names each one it leaves. A run begun earlier keeps its objective, and `--objective answer_quality` is the old behavior.

`R begin` says what the run works for and how to choose otherwise. `eval.py optimize` stops when an edit is refused twice running for the same reason, or four times running for any. It exits non-zero when it then leaves no kept edit and no proposed definition; else it ends well and says what was refused (`refused` in `optimize.json`). Edits it kept at search still get their answer check; a run cut short lists those that did not (`unchecked` in `optimize.json`).

A missing grouping key is now the model's to fix when the search asked for the figure grouped by it and got that figure.

An improve run no longer asks for a budget, prices itself before it starts, or skips a step to save money. It ends when the target is reached, when no diagnosed cause is left, or after a stated number of edits with no gain. What it spent is still recorded and shown afterwards. These flags are gone: `--budget-usd`, `--max-cost-usd`, `--max-usd`, `--max-usd-each` and `--max-calls`. `R judge-check` now judges 15 answers unless `--sample` says otherwise.

Every search and answer result also records the release the server says it runs (`server_release`). Two results from different releases are not compared, so a change in the server is never counted as a gain in the model. When the server's release changes during a run, `R` names the ways to go on.
