<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# package-versioning: every package is a published version

| | |
| --- | --- |
| id | `package-versioning` |
| since | 0.18.8 |
| kind | breaking: a package without a semantic `version` is refused at publish and fails to load |
| applies to | each package's `publisher.json`, `publisher.config.json`, environment files |

From 0.18.8 a publish from a location always publishes the immutable version its `publisher.json` declares. A publish with no `version` answers 400 `MANIFEST_VERSION_MISSING`; one that is not a semantic version answers 400 `MANIFEST_VERSION_INVALID`; a configured package without one fails to load. A watched environment (`--watch-env`) is unchanged: its packages are mounted in place, with no versions.

## Detect

1. **Packages with no version.** Every package directory in scope whose `publisher.json` is missing, is not valid JSON, or has a top-level `version` that is missing or is not a semantic version: `MAJOR.MINOR.PATCH`, with an optional pre-release (`1.0.0-rc1`) and optional build metadata (`1.0.0+20261120`). Report the file and what is wrong.
2. **The removed setting.** `PUBLISHER_PACKAGE_VERSIONING` in the environment, or `packageVersioning` in `publisher.config.json`. The `retired-settings` check removes it.
3. **Combined names.** A package name of the form `<package>___<semver>` (such as `sales___1.2.0`) in `publisher.config.json`, in scripts or in API calls. A deployment that ran with versioning off may have installed one.

## Fix

1. **Packages with no version (needs you).** Add `"version": "<semver>"` at the top level of each `publisher.json`. Ask the user for each package's version; offer `1.0.0` for a package never versioned. Every later release of the package bumps it.
2. **Combined names (needs you).** After the upgrade, a request for `sales___1.2.0` is read as package `sales` at version `1.2.0`, which does not exist, and the old package can no longer be reached or deleted through the API. **Before upgrading**, for each one:
   - publish its content again as `<package>` with `"version": "<semver>"` in its `publisher.json` (or under a name with no `___<semver>` suffix);
   - point every caller at the new name;
   - delete the old package.

   One missed before the upgrade keeps its row in `publisher.db` and its folder under `publisher_data/<environment>/`, and both have to be removed by hand.

## Verify

Every `publisher.json` in scope has a semantic `version`. With the user's agreement, run the target release's `--check` against the configuration (every target of this check is 0.18.8 or later, so it has `--check`): no package fails with `MANIFEST_VERSION_MISSING` or `MANIFEST_VERSION_INVALID`.

## More

[Package versions](https://github.com/malloydata/publisher/blob/main/docs/package-versions.md)
