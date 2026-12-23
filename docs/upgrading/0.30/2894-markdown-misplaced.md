---
section: authors
breaking: no
situation: `#(markdown)` on a source, a named query or a given
before: the package loads, and no reader sees the note
after: the package loads, and warns `markdown-misplaced` with the `#(doc)` line to write; 0.31.0 fails the load on it
action: write the `#(doc)` line the message names (`#(markdown) Orders` becomes `#(doc) Orders`); report prose is a model-level `##|(markdown) name` block
check: Search your `.malloy` files for `#(markdown)` and `#|(markdown)` above a `source:`, `query:` or `given:`. A line that starts `##` is a model note and stays.
---
