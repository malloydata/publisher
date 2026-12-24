---
"@malloy-publisher/server": patch
---

Eval skills: a latency replay survives a time limit, and four more fixes

- A replay that is stopped part way keeps its finished timings, and the same command goes on from them. Queries that always fail no longer keep the others from being timed. It starts over when the model, its tables, the queries or a setting changed, or the last timing is over two hours old.
- The queries of a `layout="linear"` report are replayed. They were dropped as queries of a file the package does not serve.
- `R measure` times a draft that differs from the published version only in descriptions, and `run.json` names the files. Any other difference, in a report as well, is still refused, and so is a draft with files the server does not show.
- `eval.py check` calls a set that only times queries ready without questions.
- The improve-latency guide says when a table needs `name=` with a dataset, and to time each query at least 3 times.
