---
"@malloy-publisher/server": minor
---

BREAKING: a package name that differs only in letter case from another is refused

**[breaking] A package is identified by its name in any letter case (SD-A6).** A package's folder is named after it, and on macOS and Windows `Sales` and `sales` are one folder, so two packages whose names differ only in case could share, and overwrite, each other's files. Four things change:

- **A publish is refused** with 409 `PACKAGE_NAME_CASE_CONFLICT` when its name differs only in case from a package the environment holds, or from a folder in the environment's directory, on every OS. So is an environment create whose package list names such a pair. Publish under the existing spelling, or choose a name that differs in more than case.
- **A request naming a package in another case answers 404**, and the message names the spelling the package is registered under. Before, it could find the package (a resident copy), or on a case-insensitive disk load its folder a second time under the other spelling. Names still match only as spelled: send the registered spelling.
- **A boot whose `publisher.config.json` declares, or whose `publisher.db` holds, two such packages in one environment fails** with `PUBLISHER_INIT_FAILED`, naming both spellings. No package row or file is changed: a config pair is refused before the store is opened, and a store pair once the store is open (with this release's migrations applied, as on every boot) and before anything is restored. Remove or rename one, then start again.
- **A `PATCH …/packages/{name}` whose body's `name` differs from `{name}` answers 400**, on every package, versioned or not, and nothing of it is applied. Before, on an unversioned package it changed the served copy's name and left the manifest's, so the copy could no longer be found under its own name; on a versioned package it answered 409 `PACKAGE_IS_VERSIONED`. A PATCH never renames: send `{name}` or leave `name` out, and rename a package by publishing it under the new name and deleting the old one.

Display keeps the case: listings, `/status` and the package's own name are spelled as registered. **Who is affected:** deployments on a case-sensitive file system (Linux) that published two packages differing only in case, clients that addressed a package in another case, and clients that sent another `name` in a package PATCH. See [docs/upgrading-to-0.27.md](docs/upgrading-to-0.27.md).

## Upgrading

### API clients and hosts

| Situation | Before | After | What to do |
| --- | --- | --- | --- |
| Publish (`POST …/packages`) a name that differs only in letter case from a package the environment holds, or from a folder in its directory | Accepted: a second package, sharing the first's folder on a case-insensitive disk | 409 `PACKAGE_NAME_CASE_CONFLICT`, on every OS; nothing is published | Publish under the existing spelling, or a name that differs in more than case |
| An environment create whose `packages` name two packages that differ only in case | Accepted | 409 `PACKAGE_NAME_CASE_CONFLICT` | Keep one of them |
| A package route naming a package in another case than it was registered under (`…/packages/SALES` for `sales`) | Could find a loaded copy, or load its folder again under the other spelling on a case-insensitive disk | 404; the message names the registered spelling | Send the registered spelling |
| `PATCH …/packages/{name}` whose body's `name` differs from `{name}`, on any package | Unversioned: changed the served copy's name only, the manifest kept `{name}`. Versioned: 409 `PACKAGE_IS_VERSIONED` | 400 on every package, versioned or not; nothing is applied | Send `{name}` or leave `name` out. To rename a package, publish it under the new name and delete the old one; for a rename in letter case only, which that publish refuses while the old spelling exists, follow the case check below |

### Operators

| Situation | Before | After | What to do |
| --- | --- | --- | --- |
| Two packages in one environment whose names differ only in letter case, in `publisher.config.json` or in the store | Both served, sharing one folder on a case-insensitive disk | Startup refused: `PUBLISHER_INIT_FAILED` names the environment, both spellings and the fix, and changes no package row or file (a store is migrated first, as on every boot) | Before the upgrade, keep one: see [the check below](#4-check-before-you-upgrade). Remove one from the config |

### Check before you upgrade

- **Package names that differ only in case.** 0.27.0 refuses to start when one environment holds
  two packages whose names differ only in letter case (`GET /api/v0/environments/{env}/packages`
  lists both), or `publisher.config.json` names two. On 0.26.x, before the upgrade, keep one of
  them. On macOS and Windows the two spellings share one folder, and deleting either spelling
  deletes that folder and every version record of that package, so the other loses its files too:
  1. Copy the whole `publisher_data/<env>/<name>/` folder under the server root to a place outside
     `publisher_data/`. Each published version is in its own `<copy>/<version>/` folder; an
     unversioned package's files are directly in `<copy>/`.
  2. Note what a delete removes and a publish does not restore: which version is `latest`, which
     are archived, and each version's bound manifest (`manifestLocation`). The run history is not
     restored at all.
  3. Delete both spellings (`DELETE …/packages/{name}`).
  4. Publish each version you need again, from its own `<copy>/<version>/` folder (or the source you
     published it from), under the one spelling you keep. A publish restores only the version its
     `publisher.json` names. Then move `latest`, archive, and bind manifests again as you noted.

  On Linux the two folders are separate, and deleting one spelling leaves the other's files. In
  every case, remove one of the two from `publisher.config.json`. A later rename in letter case
  only follows the same steps.
- **Clients that spell a package in another case.** A route that names a package in another case
  than its registered spelling answers 404. Use the spelling `GET …/packages` lists.
