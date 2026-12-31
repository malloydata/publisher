---
"@malloy-publisher/server": patch
---

Caller-supplied Malloy text with an oversized annotation is refused with 400 before it is parsed.

**[change] Caller-supplied Malloy text is refused with a `400` before it is parsed when its annotations exceed a bound.** This covers a query's text or names, a `/compile` or `compile_model` `source` or `files` entry at any scope, and a report write. The bounds:

- one tag annotation longer than 8,192 characters, or nested more than 16 braces or brackets deep;
- tag annotations adding up to more than 65,536 characters in one request, counting every overlay file;
- one prose annotation (`#(doc)`, `#(markdown)`, `#"`) longer than 262,144 characters.

The message names the bound. An annotation is a `#` or `##` line, or a `#|` / `##|` block from its opener through its closer. A package's own files, loaded from disk, are not checked by this.
