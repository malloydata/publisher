---
"@malloy-publisher/server": patch
---

Eval skills: improving latency finds the source a model lacks

- `simulate` names each key that two or more slow queries on one source share (one row per order, or per site and season), with the queries, their share of the slow runs, and with `--count-rows` how many keys there are. The improve-latency guide says how an agent then writes that source and the rewritten queries, checks that they return the same rows, and proposes them. An edit that changes the model's code, not only its annotations, is never kept by itself: when every rule holds it is undecided with `needs_approval`, and a person approves it.
- All extracts are scored together as one option, `all-extracts`. A source that extends an extracted source reads its copy, so its queries no longer count as failing and it gets no extract of its own.
- The time to read a large stored table is "not known: build it and measure" until this target's speed was measured. It was a guess, and could rank an option as slower.
- `[performance] serving` accepts `either`. The report says which value it used, what that means, and when it was assumed.
- `simulate --gates` reads the model's text and estimates, before any replay, which sources no table can be built over because of an access gate, and the shape that is allowed.
- `simulate`, `R options` and `R end` say when a shared key covers more of the slow runs than `fastest` speeds up.
- In improve-quality, `R candidate --why` on a search candidate with nothing to go past is refused, with the command that does end the search phase (`--skip-search` and `--why`). When edits wait for an answer run and every question still open already had a change dropped, `R show` offers that command first.
- `R begin --resume <W>` fetches the run's stored rows itself, from the history server eval.toml's `[truth]` names, and the run goes on to its decision. `--print-queries` is gone. It refuses when a row is missing, and `R decide` refuses when a question, its dev/test split or a golden changed since the stored run was judged.
- `R measure` refuses a candidate's run while the server still serves the unedited model.
- A query rewritten for a candidate counts as one it was aimed at, so a faster rewrite with the same rows ends as `needs_approval`, even when the edit is only annotations: its gain needs callers to change. So does any latency edit when the record does not say whether it changes the model's code, or which queries were rewritten. A person approves it, and the history app shows it as waiting for a person.
- `simulate` never proposes a stored view or query that aggregates with no `group_by`, and an edit that adds one is refused before the build: Publisher would build its table and never read it. A source of one row works.
- `R undo` after a dropped latency candidate takes out every file its edit changed.
- `R predict --dry-run serves` refuses a table the option did not cost, before the build.
