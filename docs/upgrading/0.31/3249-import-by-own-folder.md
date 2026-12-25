---
section: authors
breaking: yes
situation: An import that spells the package's own folder, by its absolute path or as `../<package folder>/x.malloy`
before: a source marked `#(materialize)` in the imported file is answered from its table, and a stored view or `#(rollup)` over it is built
after: the rows are the same, but that source is answered live through the import, and a stored view or `#(rollup)` over it is not built; the package gets an `import-by-own-folder` warning at publish and load
action: write the plain path between the two files, which the warning gives, such as `import "shared/base.malloy"`
check: Find imports that start with `/` or `file:`, or that leave the package's folder and come back.
---
