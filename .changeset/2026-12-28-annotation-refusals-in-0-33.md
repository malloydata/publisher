---
"@malloy-publisher/server": patch
---

Annotation warnings name 0.33.0 as the release that refuses

The refusals that 0.32.0 was to bring ship in 0.33.0. In 0.32.0 these go on working as in 0.31.x, with the warning, which now names 0.33.0: a given's helper text written `#(description="…")`, `#(description) …` or `# description="…"`; `#(markdown)` on a source, a named query or a given; a near miss of `#(classification)` or `#(carries)`, one of the two where nothing reads it, and a word such as `#(pii)`; and a near miss of any other route, such as `#(docs)`. Do now what the warning says.

`#(agent-hidden)` goes on warning until 1.0.0, which refuses a new publish with it. Remove it now: it has no effect.

After the upgrade the first start lists each stored version again before it is ready, which takes longer than usual; it compiles no model file.
