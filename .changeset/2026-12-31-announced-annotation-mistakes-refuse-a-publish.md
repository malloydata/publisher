---
"@malloy-publisher/server": minor
---

A new publish with an annotation that does nothing is refused

**[breaking] Three annotation mistakes that 0.32.x warned of, and that named 0.33.0, now refuse a new publish with a 400.** The error lists every such line, with the file, the code and the line to write:

- `annotation-near-miss`: a near miss of an annotation Publisher reads, such as `#(doc "Revenue")` for `#(doc) Revenue`, `#(docs)`, `# (doc)` or `#(dbtt)`. A word within a letter or two counts, whatever it means: `#(meta)`, `#(contact)` and `#(insert)` do. The name of the tool that reads it, as in `#(acme/meta)`, makes it that tool's own;
- `description-deprecated`: a given's helper text written `#(description="…")`, `#(description) …` or `# description="…"`;
- `markdown-misplaced`: `#(markdown)` on a source, a named query or a given.

A version that is already published keeps loading, at a start and at a reload, with the same warning. So does a version that its host accepted: one published with `strict=false`, or placed with no `strict`. A dry run answers as the publish does. Watch mode, and a compile at scope `file`, still warn.

**Before you upgrade,** run 0.32.x with `--check --check-fail-on-warnings`, or look for the three codes in each package's `warnings`, and write the line that the warning names. Do this also for a package that your configuration names: where the server has no version of it yet, as on a new server root or in a container that keeps none, its start is a new publish, and a refused package is not served.

`#(agent-hidden)` still warns; 1.0.0 refuses it.
