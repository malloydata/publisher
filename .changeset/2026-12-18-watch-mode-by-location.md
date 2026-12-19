---
"@malloy-publisher/server": patch
---

Watch mode serves a package from its source directory, and no longer needs `--init`

`--watch-env <env>` now reads each of the environment's local packages from its source directory, where it is, instead of linking it under `publisher_data/<env>/<pkg>` (a symlink, or a junction on Windows, which fell back to a copy without live reload where links were refused). Edits recompile live as before. The flag now takes effect on any boot: a package an earlier boot without it published as a version is served from its source while the flag is on, and its versions stay, so a boot without the flag serves them again. `--watch-env <env> --init` is no longer needed to switch a package over. A link an older release made at a package's folder is still read; Publisher no longer creates one.
