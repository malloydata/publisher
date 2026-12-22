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
