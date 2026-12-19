---
"@malloy-publisher/server": patch
---

Watch mode serves a package from its source directory, and no longer needs `--init`

`--watch-env <env>` now reads each of the environment's local packages from its source directory, where it is, instead of linking it under `publisher_data/<env>/<pkg>` (a symlink, or a junction on Windows, which fell back to a copy without live reload where links were refused). Edits recompile live as before. The flag now takes effect on any boot: a package an earlier boot without it published as a version is served from its source while the flag is on, and its versions stay, so a boot without the flag serves them again. `--watch-env <env> --init` is no longer needed to switch a package over. A package only a watched boot ever served has no version, so the next boot without the flag publishes it as the version its `publisher.json` declares, as a first boot does. On a watched boot, a package whose source directory is missing fails to load with that error instead of serving a version published earlier, and `/status` lists a watched package unversioned, beside any versions it keeps. An install over a watched package is refused, since it serves its source. A link an older release made at a package's folder is still read; Publisher no longer creates one.
