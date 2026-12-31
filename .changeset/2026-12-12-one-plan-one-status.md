---
"@malloy-publisher/server": minor
---

One build plan and one serve-verdict list for every kind of table

**[breaking] Extracts have serve verdicts on a served package.** `GET …/packages/{packageName}/status` lists, in `serveVerdicts`, one row per `#(extract)` its load did not refuse, beside its stored tables: `origin` and `tier` `extract`, `verdict` `serves` or `awaiting_build`, never `live`. These are the rows a dry run already previewed. The `/status` entry's `extracts` is unchanged and still carries each extract's generation detail. A client that counts `serveVerdicts` filters on `tier` `extract` to keep its old view.

**[breaking] v1 draft: `VersionStatus.serveVerdicts` replaces `VersionStatus.extracts`.** v1 status carries one verdict list for every planned table, stored and extract alike, and each extract's row carries its `ExtractStatus` as `extract`. v1 is a draft that nothing serves yet.

**[fix] A standalone run of named sources checks the names against the whole plan.** On a package whose only tables are extracts, a name the package does not declare now answers 400, as it does on a package with stored tables. Before, the run accepted it and built nothing.

Internally, the package has one build-plan accessor, and code that must skip extracts says so. No content address moves.

See [docs/upgrading-to-0.25.md](docs/upgrading-to-0.25.md).
