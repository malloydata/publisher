---
"@malloy-publisher/skills": patch
---

Eval runs work with a published server that gives no content hash, and say what a log cannot tell

- When the server under `[published]` in `eval.toml` does not say its content hash, the served model is compared with the published one by the text of every file, hidden files included. Before, no golden that rests on the model could be settled there, and a changed hidden file was not seen. `R measure` names any file it could not compare, adds it to the run's caveat, and `R end` prints the caveat for the reply. An old `.malloynb` is compared by its cells.
- `workload_from_logs.py --given` also fills a given the log names without its value. Before, those runs were left out.
- Its summary says "cannot say" when runs name no session, or when none can be counted for reuse. Before, it printed 0 of N. A query run from two surfaces counts as one distinct query.
