---
"@malloy-publisher/server": patch
---

A standalone build no longer reuses a generation after the run that built it is deleted

Deleting a run, archiving a version or deleting a package removes run records but leaves the
tables they built, stamped with their build. The next standalone run of the same source could then
mint the deleted run's generation again, or a lower one, so two builds shared one identity. Each
address's highest generation is now kept in `publisher.db` (migration
`0034_stored_generation_marks`, a new table that 0.28.x ignores), and a standalone run mints past
it and past the build stamp on the table it is about to build. Nothing to do. See
[docs/design/stored-generations.md](docs/design/stored-generations.md) (W5) and #2831.
