---
"@malloy-publisher/server": patch
---

The pre-compile scan reads an unterminated block comment as Malloy does

A `/*` that never closes is not a comment to Malloy's lexer: it reads the `/` and the `*` as code, and everything after them. Publisher's readers of caller text blanked it to the end of the text instead, so a name after it was not read by the checks that run before a query compiles. They now read it as Malloy does. A query whose text ends in an unclosed `/*` still fails to compile, as before; a name after it is now decided by those checks first.
