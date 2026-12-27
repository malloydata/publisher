---
"@malloy-publisher/skills": patch
---

A run resumed on another machine reads every value its rows name

- `R begin --resume` fetches the model versions, question sets and results a run's rows name by id. Before, it fetched only rows that carried the run's own id, so `R show` and `R decide` could refuse with `no subject sb-...` when another run, or the model reading, had stored the same value.
- When a value the run names is stored nowhere, or a question set comes without all of its questions, the resume refuses and names it.
- After a resume, an edit the run already dropped is refused again. An edit whose diff states a golden is fetched without its diff.
- A failed `[store]` command's error no longer prints the command, which can hold a secret.
- `R decide` passes on the reason and the fix `eval.py accept` gives when it cannot check, instead of saying to run `R decide` again.
- After a resume, `R show` names the searches of each failing question again, and a latency run whose base replay is on the other machine is told to run `R measure` before the options.
