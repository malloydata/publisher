---
"@malloy-publisher/server": patch
---

Eval skills: an improve-quality run can work for the first search, not only for right answers

`R begin` and `eval.py optimize` take `--objective`. The default, `answer_quality`, stops as before once every working question is right on every try. With `first_search`, right answers alone do not stop the run while the first search still misses a working question and a search edit can act on it. The objective is set once, when the run begins, and a resume keeps it.

Before a baseline, `R measure` now has the golden agent write the routes that scorable goldens lack, in one paid call. A route is a query over the model that gives a golden's value, and search is judged against it. Every set's version (`datasetSha`) changes once, because it is now a hash of the content and leaves out empty fields. A run recorded before this cannot be resumed or exported against the new version: the command says so, and the fix is to start a new run.

A golden is verified only on evidence of the value it holds now: two derivations that agree with it, the first by its current query, or a route checked on the model being served. `R show` and `R end` say how many first `get_context` calls were a complete search, with the unknown ones apart. A model call whose cost never came back is counted as an estimate toward the budget. When the server does not give the model's text, a run says the served model is unknown and why; it no longer reads a folder in its place. A run's answering and judging lines, its report and a golden check count the held-out questions and do not name them.
