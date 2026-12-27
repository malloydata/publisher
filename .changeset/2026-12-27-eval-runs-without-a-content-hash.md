---
"@malloy-publisher/skills": patch
---

Eval runs work with a published server that gives no content hash, and say what a log cannot tell

- When the server under `[published]` in `eval.toml` does not say its content hash, the served model is compared with the published one by the text of every file, hidden files included. Before, no golden that rests on the model could be settled there, and a changed hidden file was not seen. `R measure` names any file it could not compare, adds it to the run's caveat, and `R end` prints the caveat for the reply. An old `.malloynb` is compared by its cells. A latency run compares the reports the model server serves, and refuses when that server does not show a file and does not watch the folder.
- `workload_from_logs.py --given` also fills a given the log names without its value. Before, those runs were left out.
- Its summary says "cannot say" when runs name no session, or when none can be counted for reuse. Before, it printed 0 of N. A query run from two surfaces counts as one distinct query.
- `R model-edit --diff` on a change already stored keeps its commits, branch and time where the call names none. Before, it cleared them.
- A quality run also compares the files an `index.malloy` hides with the published version, whether or not the servers give a content hash. Before, a change in one passed as "matches its published version".
- `R caveat` keeps what R could not compare when it sets a person's own caveat.
