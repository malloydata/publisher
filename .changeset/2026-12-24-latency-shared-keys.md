---
"@malloy-publisher/server": patch
---

Eval skills: improving latency finds the source a model lacks

- `simulate` names each key that two or more slow queries on one source share (one row per order, or per site and season), with the queries, their share of the slow runs, and with `--count-rows` how many keys there are. The improve-latency guide says how an agent then writes that source and the rewritten queries, checks that they return the same rows, and proposes them. An edit that adds a source is never kept by itself: when every rule holds it is undecided with `needs_approval`, and a person approves it.
- All extracts are scored together as one option, `all-extracts`. A source that extends an extracted source reads its copy, so its queries no longer count as failing.
- The time to read a large stored table is "not known: build it and measure" until this target's speed was measured. It was a guess, and could rank an option as slower.
- `[performance] serving` accepts `either`. The report says which value it used, what that means, and when it was assumed.
- `simulate --gates` reads the model's text and says, before any replay, which sources no table can be built over because of an access gate, and the shape that is allowed.
