---
"@malloy-publisher/server": patch
---

SQL literals, identifier quoting and annotation routes follow Malloy's own rules

Publisher now writes SQL string literals and quotes identifiers through Malloy's dialect rules,
so a value holding a newline or another control character is written in the dialect's escaped
form (it reads back the same). A note on a bracketed punctuation route such as `#(_)` is now
listed in a given's `annotations`, as Malloy routes it. A backquoted source name holding `@` is no
longer confused with a shorter name when a stored table is matched to its source. Nothing else
changes: no API value, code, route or response shape moves.
