---
section: clients
breaking: yes
situation: A client that reads `Given.description`, or reads helper text from a given's raw `annotations`
before: `Given.description` is the `# description="…"` tag, and is absent for a given described only with `#(doc)`
after: `Given.description` is the `#(doc)` text, also for a given that has a `# description=` too, or a deprecated spelling's text when there is no `#(doc)`
action: read `Given.description` for helper text; `annotations` still carries every note as written
---
