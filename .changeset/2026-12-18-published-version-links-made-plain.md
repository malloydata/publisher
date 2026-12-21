---
"@malloy-publisher/server": minor
---

BREAKING: a published version holds no symbolic links

**[breaking] When a package version is published, its links are made plain.** A link that leads to a file or directory inside the package is published as a copy of its target, so the version serves the file itself. A link out of the package, a dangling link, a link loop and a special file are removed from the version and reported as a `package-link-dropped` package warning naming the path; a reader that followed such a link before (a sandbox `.sql()` read) no longer finds it. Every removed link is reported alike, so a publish never says whether a path outside the package exists. A link in a package no longer fails its publish. A file a publish copies that is removed, replaced or grows while it is copied answers `409 PACKAGE_TREE_CHANGED` (publish again), and links whose copies pass 100,000 entries or 8 GiB answer `413`; nothing is placed either way. Publishing the same source again is still the same version. See [docs/packages.md](docs/packages.md) and [docs/upgrading-to-0.28.md](docs/upgrading-to-0.28.md).
