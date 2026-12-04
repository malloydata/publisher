<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# patch-location-to-publish: new package content is a publish

| | |
| --- | --- |
| id | `patch-location-to-publish` |
| since | 0.18.8 |
| kind | breaking: a `PATCH` with a new `location` answers 409 `PACKAGE_NOT_VERSIONED` and changes nothing |
| applies to | scripts, CI workflows and code that call the Publisher API or the `malloy-pub` CLI |

From 0.18.8, `PATCH …/packages/{package}` with a `location` other than the one the package was installed from is refused with 409 `PACKAGE_NOT_VERSIONED`, and a `PATCH` naming a package that does not exist answers 404 instead of installing it. New content from a location is a publish, and every publish is an immutable version.

Unchanged: a `PATCH` whose `location` is the one already installed, as an orchestrator's manifest rebind sends with `manifestLocation`, and a `PATCH` of `description`, schedule or scope.

## Detect

In scripts, CI workflows and code in scope:

- `malloy-pub update package` with `--location`;
- an HTTP `PATCH` to a path ending in `/packages/<name>` whose body sets `location` (curl `-X PATCH`, `fetch` or `axios` with `method: "PATCH"`, a generated client's `updatePackage` call with `location`).

Report file and line. Leave a call whose `location` is always the installed one; say why it was left.

## Fix

Replace each with a publish of that location:

- CLI: `malloy-pub create package --environment <environment> --package <package> --location <location>`.
- HTTP: `POST …/environments/{environment}/packages` with body `{"name": "<package>", "location": "<location>"}`.

The package at that location needs a semantic `version` in its `publisher.json`; the `package-versioning` check covers it. A package's first publish replaces the unversioned package of the same name.

## Verify

No `PATCH` with a new `location`, and no `malloy-pub update package --location`, is left in scope.

## More

[Publish a version](https://github.com/malloydata/publisher/blob/main/docs/package-versions.md#publish-a-version)
