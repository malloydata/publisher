---
"@malloy-publisher/server": patch
---

The `storage-rewritten` warning names the `#(extract)` to write, and says `storage=` fails the load in the next release

**[deprecation] `storage=` fails the load in the next release.** It still loads in this one, rewritten into an extract as before. Each `storage-rewritten` warning on a source, view or named query now reads `` `storage="<dest>"` is retired: write `#(extract) into="<connection>.<table>" …`. It is served as that extract now, so it never answers live and answers only once its extract is built; on a host that does not build extracts yet it will not answer. This fails the load in the next release. ``, naming the exact `#(extract)` note, the managed connection and table included. A rollup's dropped `storage=` reads `` `storage="<dest>"` on a rollup is retired and is dropped: the rollup is built in its base's own warehouse. Remove it. This fails the load in the next release. `` **What to do:** replace each `storage=` as its warning says. See `docs/extracts.md`.
