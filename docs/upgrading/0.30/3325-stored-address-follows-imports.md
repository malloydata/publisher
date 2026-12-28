---
section: operators
breaking: yes
situation: From 0.30.1, a stored table that reaches a source through a file that re-exports it, through a file or folder name with a space or an accent, or beside another source or given of the same name; that reads an imported query beside a source of its own file, or several givens of which one is imported under another name; or that reads a given whose default reads another given
before: the table has the address the earlier release gave it
after: its address follows each of those names to the file that declares it, so the table has a new address and is built once more; until then its source is answered live, or refused with `freshness.fallback="refuse"`. A definition that reads a name no import resolves has no address, so no table is built for it (`address_unresolved`) and it is answered live
action: run a build after the upgrade, or let the scheduler do it; every other stored table keeps its address and its rows
check: No check lists these tables before the upgrade. After it, `GET …/packages/{packageName}/status` reports each one in `serveVerdicts` as `awaiting_build` until it is built. A package that loads on the earlier version still loads.
rollback: A table that 0.30.1 or later built again at a new address is answered live on 0.30.0 and 0.29.x until it is built there once more.
---
