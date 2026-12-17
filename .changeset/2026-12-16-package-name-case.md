---
"@malloy-publisher/server": minor
---

BREAKING: a package name that differs only in letter case from another is refused

**[breaking] A package is identified by its name in any letter case (SD-A6).** A package's folder is named after it, and on macOS and Windows `Sales` and `sales` are one folder, so two packages whose names differ only in case could share, and overwrite, each other's files. Three things change:

- **A publish is refused** with 409 `PACKAGE_NAME_CASE_CONFLICT` when its name differs only in case from a package the environment holds, or from a folder in the environment's directory, on every OS. So is an environment create or update whose package list names such a pair. Publish under the existing spelling, or choose a name that differs in more than case.
- **A request naming a package in another case answers 404**, and the message names the spelling the package is registered under. Before, it could find the package (a resident copy), or on a case-insensitive disk load its folder a second time under the other spelling. Names still match only as spelled: send the registered spelling.
- **A boot whose `publisher.config.json` declares, or whose `publisher.db` holds, two such packages in one environment fails** with `PUBLISHER_INIT_FAILED`, naming both spellings. No package row or file is changed: a config pair is refused before the store is opened, and a store pair once the store is open (with this release's migrations applied, as on every boot) and before anything is restored. Remove or rename one, then start again.

Display keeps the case: listings, `/status` and the package's own name are spelled as registered. **Who is affected:** deployments on a case-sensitive file system (Linux) that published two packages differing only in case, and clients that addressed a package in another case. See [docs/upgrading-to-0.27.md](docs/upgrading-to-0.27.md).
