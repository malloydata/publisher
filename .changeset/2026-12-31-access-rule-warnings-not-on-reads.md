---
"@malloy-publisher/server": patch
---

A read of a published version no longer carries the three warnings of access rules

**[breaking] `GET …/packages/{pkg}` of a published version, its `?reload=true` and MCP `reload_package` leave `access-rule-answers-live`, `given-may-be-access-rule` and `access-rule-over-extract` out of `warnings`.** These three are for the package's author and for whoever runs the server. They are now in the answer to a publish (`POST …/packages`), to its dry run and to a manifest bind, in what `--check` prints, in the server's log (one `warn` line for each code and source, when a version loads and again only when they changed), and in a read of a package that the server serves from its source directory in watch mode. Every other warning is where it was.

Every package answer has a new field, `accessRuleWarnings`: `included`, or `withheld` where the three are left out. A read of a published version always says `withheld`, whether or not the package has any, so an empty `warnings` there does not say that it has none.

**What to do.** A client or script that looked for one of the three codes in a package read takes it from the answer to the publish or the bind, from `--check` in CI, or from the server's log. Nothing changes for a package served in watch mode. See [docs/authorize.md](docs/authorize.md#where-the-warnings-of-access-rules-are-shown).
