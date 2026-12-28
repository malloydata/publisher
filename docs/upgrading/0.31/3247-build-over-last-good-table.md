---
section: operators
breaking: no
situation: A run of a published version that builds a stored table, view, query, rollup or extract over another source's stored table, while an input of that other source no longer holds what the version was published with
before: 0.30.1 fails the build with `source_refused`, as for an input that it reads itself; 0.30.0 builds it
after: the build is judged by the inputs that it reads itself, so it is built over the other source's last good table, and its data is as old as that table's. When the same run was to build the other source too, both fail with `source_refused` and keep their tables. The entry for 0.30.1, "a build that extends or joins it, at any depth, fails", now holds only where the build does not read the other source from its table. Each build also checks its inputs again before its table replaces the served one, so a change made while it ran fails it and keeps the old table; 0.30.1 found such a change at the next run
action: none. Repair the input, or publish a new version, to have both sources built from new data again
rollback: 0.30.x refuses a build over another source's last good table again, and keeps the tables both sources have.
---
