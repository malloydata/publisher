---
"@malloy-publisher/server": patch
---

Caller-supplied Malloy text with an annotation over 8 KB is refused with 400 before it is parsed.

**[change] A query's text or names, a `/compile` or `compile_model` `source` or `files` entry at any scope, and a report write are refused with a `400` when one annotation in them is longer than 8,192 characters.** The message names the limit. An annotation is a `#` or `##` line, or a `#|` / `##|` block from its opener through its closer. Prose notes (`#(doc)`, `#(markdown)`, `#"`) are text and are not bounded. A package's own files, loaded from disk, are not checked by this.
