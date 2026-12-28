---
"@malloy-publisher/server": patch
---

Three annotation warnings name the right release

The warnings for `#(agent-hidden)`, for a given's helper text written `#(description="…")`, `#(description) …` or `# description="…"`, and for `#(markdown)` on a source, a named query or a given said that 0.31.0 refuses a new publish with them. That refusal ships in 0.32.0. In 0.31.0 they go on working as in 0.30.0, with the warning. Do now what the warning says: write `#(doc)`, or remove `#(agent-hidden)`. A version already published keeps loading in every release.
