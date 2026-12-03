---
name: publisher-migrate
description: Use to upgrade a Malloy Publisher deployment or its packages to a newer release, or to clear deprecation warnings. Finds the version this directory runs (or asks), lists what is breaking between it and the target, and offers to migrate what it can - setting names, retired settings, package versions, skill sets, `#(rollup)` - one change at a time, after the user says yes.
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Migrating to a newer Publisher

Checks the files in scope against every breaking change between the version they run and a target version, then offers to fix what it can. Each check is one file under `migrations/`, listed at the end.

| Invocation | Does |
| --- | --- |
| `/publisher-migrate 0.18.10` | Migrates up to and including 0.18.10. |
| `/publisher-migrate` | Asks for the target, then the same. |
| `/publisher-migrate package-versioning` | Runs that one check, whatever the versions. |

An argument that is a version (`0.18.10`, `v0.18.10`) is the target; one that names a file under `migrations/` is a check.

## Rules

- **Never call a running server**, at any version and on any route, `/status` included. Releases before 0.3.0 return connection credentials from the API. The version comes from files or from the user.
- **Report names, never values.** Env files, compose files, Kubernetes manifests, Helm values, Terraform and `publisher.config.json` hold secrets. Report "`PUBLISHER_PACKAGE_VERSIONING` is set in `.env:12`", not its value. A check may read a value it needs for a decision, and reports only the name and the decision. A fix renames and leaves the value as it is, unless the check says the value must change; then say what to write, without echoing the old value.
- **A secret never moves into a file.** It stays in the environment; the file names it as `"${VAR}"`.
- **Ask for the scope** (directories, deployments, files) unless the request names it.
- **Change nothing without a yes.** Before the first edit, suggest committing or copying the files in scope so every edit can be undone. Show each check's edits first, apply them on a yes, one check at a time.
- **Ask before running anything that reaches a database.** `--check` binds no port and writes nothing, but it loads every package, which connects to its databases.

## Step 1: the two versions

Find the Publisher version the files in scope pin, with file and line:

- `@malloy-publisher/server` in `package.json`, and the version the lockfile resolved;
- `npx @malloy-publisher/server@<version>` in a script, Makefile, CI workflow or README;
- an image tag: `Dockerfile` `FROM`, compose `image:`, Kubernetes or Helm `image`, a Terraform variable;
- a version manifest the repository keeps.

- One pin: that is the current version.
- Pins that disagree: list them, ask which one is in use. Two deployments are migrated separately.
- No pin, or `latest`: ask. Do not assume the newest release.
- A pin already bumped: ask which version ran before.

The target is the version the invocation names; with none, ask. A target at or below the current version: say there is nothing to migrate.

[`releases.md`](releases.md) lists only releases with breaking changes, so a target with no section of its own is normal. Say once, in the report, which release the newest section is, and that `npx -y @malloy-publisher/skills@latest install` updates the skill if the target came out after this copy was installed.

Compare versions as semver, ignoring pre-release and build suffixes.

## Step 2: what is breaking

From [`releases.md`](releases.md), take every section above the current version and at or below the target. An **Unreleased** section counts as the release after the newest numbered section. Each entry is one breaking change, with the check that covers it, or where it shows if no file does. For releases older than the first section, point the user to the release notes.

## Step 3: what applies here

For each check the window names, read its file in full and run its **Detect** over the files in scope. Record each finding as file, line and name. Then run the optional checks' **Detect**.

## Step 4: the report

```text
This directory runs 0.16.1 (docker-compose.yml:7). Target: 0.18.10.

Breaking between them:
  0.18.7  retired-settings           2 names in .env, 1 in publisher.config.json   can migrate
  0.18.8  package-versioning         3 packages have no version                    needs you: pick each version
  0.18.8  patch-location-to-publish  nothing found
  0.18.7  inherited row filters      not in files: a gated source may answer 403   read the release note

Optional:
  settings-to-config-file            9 settings in .env can move to publisher.config.json
```

List every breaking change in the window, including those no file shows. Then ask whether to apply the ones marked "can migrate".

## Step 5: apply and verify

For each accepted check, oldest release first: show the edits, apply them on a yes (a step marked **needs you** waits for the user's answer), say what each edit did, then run its **Verify**. End with what changed, what is left for the user, and the release-note sections to read.

## Checks

| id | Since | Migrates | Kind |
| --- | --- | --- | --- |
| [`setting-names`](migrations/setting-names.md) | 0.15.0 | Deprecated setting names to the names derived from each key | breaking: old names refused in 1.0 |
| [`preaggregate-to-rollup`](migrations/preaggregate-to-rollup.md) | 0.15.0 | `#(preaggregate)` and `#@ preaggregate` to `#(rollup)`; `namespace=` to `name=` | breaking |
| [`retired-settings`](migrations/retired-settings.md) | 0.18.7 | Removed settings, and what replaces a value that changed behaviour | breaking |
| [`package-versioning`](migrations/package-versioning.md) | 0.18.8 | A semantic `version` in every `publisher.json`; packages under a `<package>___<semver>` name | breaking |
| [`patch-location-to-publish`](migrations/patch-location-to-publish.md) | 0.18.8 | `PATCH` with a new `location`, and `malloy-pub update package --location`, to a publish | breaking |
| [`agents-to-workflows`](migrations/agents-to-workflows.md) | 0.18.9 | A root `skills/` folder to the `default` skill set; `agents` to `workflows` and skill sets | breaking |
| [`settings-to-config-file`](migrations/settings-to-config-file.md) | 0.15.0 | Settings in the environment moved into `publisher.config.json` | optional |
