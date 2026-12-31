---
"@malloy-publisher/server": patch
---

A source whose backquoted name holds `@` is read by its whole name

**[fix] Every place Publisher reads a compiled source's identity now splits it where the file URL starts.** A source declared with a backquoted name containing `@` (`` `a@b` ``) was read by the part before the first `@` in a few places: an index over it could be planned although its file was left out of the plan, and a model's published view could keep the identity of a hidden source of that name. It is now read by its whole name everywhere.
