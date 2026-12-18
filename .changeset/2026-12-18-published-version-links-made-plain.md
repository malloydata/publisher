---
"@malloy-publisher/server": minor
---

BREAKING: a published version holds no symbolic links

**[breaking] When a package version is published, its links are made plain.** A link that leads to a file or directory inside the package is published as a copy of its target, so the version serves the file itself. A link out of the package, a dangling link, a link loop and a special file are removed from the version and reported as a `package-link-dropped` package warning naming the path; none of them was readable before. A link in a package no longer fails its publish. Publishing the same source again is still the same version. See [docs/packages.md](docs/packages.md) and [docs/upgrading-to-0.28.md](docs/upgrading-to-0.28.md).
