---
"@malloy-publisher/server": minor
---

An environment rebound to a new registry row keeps one set of version rules

Behavior change. When a loaded environment's registry row is replaced under it
(deleted and created again under the same name), 0.26.x made a second set of
version rules whose version locks did not exclude the first set's, and left
the first set's compiled copies in memory until a restart. 0.27.0 rebinds the
one set in place: its locks, pending rebinds and publishes in flight are
kept, what was read from the old row is forgotten, and its compiled copies
are released, so the next request reloads from the new row. Nothing to do;
see [docs/upgrading-to-0.27.md](../docs/upgrading-to-0.27.md#3-operators).
