---
"@malloy-publisher/server": minor
---

An import that spells the package's own folder no longer finds the stored tables of the file it names

**[breaking] Write such an import as the plain path between the two files.** A package's files now compile under one fixed folder, whatever folder the package is in. An import that names the package's own folder, by its absolute path or as `../<package folder>/shared/base.malloy`, still reads the file and gives the same rows. Through it, a source marked `#(materialize)` in that file is answered live, not from its table, and a stored view or `#(rollup)` over that source is not built.

The package gets an `import-by-own-folder` warning when it is published and on each load, with the file that has the import and the path to write, such as `import "shared/base.malloy"`. A package with plain relative imports is not affected: its stored tables keep their addresses, and nothing is built again.
