---
section: authors
breaking: yes
situation: `#(markdown)` on a source, a named query or a given
before: the package loads, and no reader sees the note
after: the load fails with `markdown-misplaced`
action: write the `#(doc)` line the message names (`#(markdown) Orders` becomes `#(doc) Orders`); report prose is a model-level `##|(markdown) name` block
check: Search your `.malloy` files for `#(markdown)` and `#|(markdown)` above a `source:`, `query:` or `given:`. A line that starts `##` is a model note and stays.
---
