---
"@malloy-publisher/server": patch
---

The eval loop takes the meaning of a term from the model.

- A golden that rests on a definition in the model can be verified by a query over the model, with no raw-table model. Where a raw check is also run and disagrees, the golden goes to review. Reports count the goldens that rest on the model alone.
- A question that uses a term nobody has defined is now scored: a good answer says the term is undefined and states what it assumed.
- An unattended run no longer keeps or scores a definition that no convention of the set backs. It proposes definitions at the end instead, one commit each on the run's branch, and writes the pull request's text with a section "New definitions to approve". The run's numbers never include them.
- In an unattended run, an edit of any kind that adds a field for a term nobody has defined counts as a definition, and the convention it cites must be about that term.
- A definition only counts once a person let it in: the served model must equal the published version, or the git remote's default branch. With neither, the loop's own versions do not count.
- Once a proposed definition is merged, the next run moves the golden to the model's definition before it measures.

Fixes from running the loop on a large package:

- `improve.py` no longer crashes when it records its edits, after its agents have been paid for.
- The coverage check and the answer judge read the whole model, not only `index.malloy`. A check that saw part of a model never reports a gap.
- An old `claude` CLI is refused before anything is paid for, and a run records the model that answered.
- `simulate.py` leaves out stored tables that Publisher refuses because of an access gate, and gives no dollar figure for a warehouse it does not know.
- `workload_from_logs.py --given NAME=VALUE` supplies a value the logs do not hold.
- `simulate.py` recognizes a lookup measure (a stored figure read only when one row is in scope) and proposes a rollup over its full key, after checking that the key is unique. Row counts send the workload's givens, and an unknown row count prints "cannot tell", not "no gain".
- A replay prints the fastest time the connection allows beside the target, and names queries whose timings are too noisy to use.
- A question can carry `givens` (`{"REGION": "West"}`), sent on every query and search a script runs for it, so goldens on an access-gated model can be verified. A route refused for a missing given says which one.
- The coverage check works on a model over 400,000 characters: it reads the sources a question could use first, and reports a gap only once it has read the rest.
- An answer that ends on a promise to answer is asked once more, and if it is still unfinished is counted as not right and reported apart from the model's failures.
- The answer judge is shown the sources the question, the golden and the queries use, not the whole model, and a third judge is asked only when the first two do not settle it.
- A replay leaves a query that found no data here out of its timings and says why, and `workload_from_logs.py` weighs a question repeated across many sessions as one session of it.
- `serve.py` refuses a port anything answers on over IPv4 or IPv6, and a run stops when another server starts answering on its port.
- A question's `givens` now go with every query a script runs for it, so goldens on an access-gated model can be verified.
- The coverage check works on a model above 400,000 characters: it reads the sources a question could use first.
- An answer that ends before it states anything is asked once more, and is reported as unfinished if it still does not finish. It still counts as not right.
- The judge reads only the sources a question concerns, and a third vote is asked only when two do not settle it.
- A replayed query that returns no rows is not timed, and questions repeated across many sessions no longer outweigh the ones people ask once.
- `serve.py` refuses a port that anything already answers on, and a run stops when another server answers.
