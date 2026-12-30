---
section: authors
breaking: no
situation: A given's helper text written `# description="…"`, `#(description="…")` or `#(description) …`
before: read as the control's helper text, after `#(doc)`; `Given.description` carries only the `# description=` tag
after: still read when the given has no `#(doc)`, and warns `description-deprecated` with the `#(doc)` line to write; 0.33.0 (moved from 0.32.0) is planned to refuse a new publish with it, and a version already published will keep loading
action: do what the message says: it names the `#(doc)` line to write and where, or says to remove the old spelling, so that each given keeps the text it shows; remove `description=` from a `#` tag that keeps other keys. A field's `# description="…"` is the renderer's tooltip and stays
check: Search your `.malloy` files for `#(description` and for `description=` above a `given:`.
---
