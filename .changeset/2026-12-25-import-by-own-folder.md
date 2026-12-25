---
"@malloy-publisher/server": minor
---

An import that names the package's own folder is refused

**[breaking] Write such an import as the plain path between the two files.** An import may no longer name a file of its own package by the package's folder: by its absolute path (`/srv/.../1.0.0/shared/base.malloy`, or the same as a `file:` URL), or by leaving the folder and coming back (`../1.0.0/shared/base.malloy`). The publish is refused, a package that has one already does not load, and a compile reports it. The error gives the file, the line and the path to write, such as `shared/base.malloy`.

A package's files now compile under one fixed folder, whatever folder the package is in, so its own folder's name is no part of its model. Imports that stay inside the package, `../` between its folders included, are not affected.
