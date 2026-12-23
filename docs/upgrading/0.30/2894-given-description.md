---
section: authors
breaking: no
situation: A given's helper text written `# description="…"`, `#(description="…")` or `#(description) …`
before: read as the control's helper text, after `#(doc)`; `Given.description` carries only the `# description=` tag
after: still read when the given has no `#(doc)`, and warns `description-deprecated` with the `#(doc)` line to write; 0.31.0 fails the load on it
action: write the `#(doc)` line the message names, on its own line above the `given:`; remove `description=` from a `#` tag that keeps other keys. A field's `# description="…"` is the renderer's tooltip and stays
check: Search your `.malloy` files for `#(description` and for `description=` above a `given:`.
---
