---
"@malloy-publisher/server": minor
---

One walk of a run's tables, whatever their kind

**[refactor] A run builds every table in one walk of its build graph.** Stored tables and extract generations were built in two fixed passes, stored first. A run now orders every table after the tables it reads, whatever their kind, and hands each to its mechanism's builder: an extract over a stored table still builds after the table this run rebuilt, and reads it. No content address moves, and no table builds or answers differently.

**[breaking] An extract that reads no failed table is built when every stored source fails.** A run whose every stored source failed or was refused failed before any extract was attempted. Each extract that reads none of them is now built, and the run commits with the stored sources' failures recorded. A run that builds nothing at all still fails, and its failures now name the extracts too.

**[breaking] A run cancelled while its extracts build settles `CANCELLED`.** A cancel was checked before each stored table only: one that landed during the extracts let each remaining extract fail on the stopped run, and the run committed. The walk now checks it before every table of any kind, and the run settles `CANCELLED`, committing nothing, as a cancel during the stored tables always did.

**[feat] A top-level `generation` on the build instruction and the manifest entry.** For every kind built in generations (today an extract), `BuildInstruction.generation` and `ManifestEntry.generation` (v0 and v1) name the generation. In v0, `extract.generation` is read as their deprecated alias for one release, and a manifest entry carries both; an instruction or entry whose two differ is refused. v1 has no alias: its `ExtractInstruction` and `ExtractManifestFields` carry no `generation`.

See [docs/upgrading-to-0.25.md](docs/upgrading-to-0.25.md#run-outcomes-2506).
