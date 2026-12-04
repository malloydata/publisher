---
"@malloy-publisher/server": patch
---

Text that only looks like an extract no longer breaks a package that declares none

**[fix] A notebook that mentions `(extract)` no longer fails its package's load (0.18.13).** Any `.malloynb` holding the text `(extract)` anywhere, a markdown cell included, was refused as an `extract-in-notebook` finding, and the whole package failed to load. Now only an extract note in a code cell is refused, as Malloy reads one: not text in prose, a comment or a string.
