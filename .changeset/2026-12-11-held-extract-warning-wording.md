---
"@malloy-publisher/server": patch
---

The warning on an extract held past an origin-state finding no longer says its next build fails

**Who is affected:** anyone reading the package warning `[<code>] …: it keeps serving the generation it has …` on an extract whose bound generation outlived a finding about its origin. The warning said the next build fails. That was not always so: a finding from the load's column prediction means no build is attempted, and a standalone run of named sources carries the extract's entry forward. The warning now says a build may not replace the generation until the finding is fixed, and that a standalone run of every source may leave the extract refused. [docs/extracts.md](https://github.com/malloydata/publisher/blob/main/docs/extracts.md#findings) spells out each case. Nothing about what is served or built changed.
