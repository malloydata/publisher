---
name: malloy-migrate
description: Use to upgrade a Malloy Publisher deployment or its packages to a newer release. Finds the version this directory runs (or asks), lists what is breaking between it and the target, and offers to migrate what it can - setting names, retired settings, package versions, skill sets, `#(rollup)` - one change at a time, after the user says yes.
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Migrating to a newer Publisher

Checks the files in scope against every breaking change between the version they run and a target version, then offers to fix what it can. Each check is one file under `migrations/`, listed at the end.

| Invocation | Does |
| --- | --- |
| `/malloy-migrate 0.18.10` | Migrates up to and including 0.18.10. |
| `/malloy-migrate` | Asks for the target, then the same. |
| `/malloy-migrate package-versioning` | Runs that one check, whatever the versions. |

An argument that is a version (`0.18.10`, `v0.18.10`) is the target; one that names a file under `migrations/` is a check.

## Rules

- **Never call a running server**, at any version and on any route, `/status` included. Releases before 0.3.0 return connection credentials from the API. The version comes from files or from the user.
- **Read setting names, not files.** Env files, compose files, Kubernetes manifests, Helm values, Terraform and `publisher.config.json` hold secrets, and a file read whole puts every value in the transcript. Never open one whole. Find settings with a search that prints the file, line and name only:
  - a variable in an env file or a script: `grep -noE '^\s*(export\s+)?[A-Z][A-Z0-9_]*=' <file>`;
  - a variable in compose or Helm YAML: `grep -noE '^\s*(-\s*)?[A-Z][A-Z0-9_]*\s*[:=]' <file>`, and in a Kubernetes `env:` list: `grep -noE 'name:\s*[A-Z][A-Z0-9_]*' <file>`;
  - a flag: `grep -noE -- '--[a-z][a-z0-9-]*' <file>`;
  - a key in `publisher.config.json`: `jq -r 'paths(scalars) | map(tostring) | join(".")' <file>`.

  For another shape, write a pattern that stops at the name. Report "`PUBLISHER_PACKAGE_VERSIONING` is set in `.env:12`", never the value.
- **Read a value only when a decision needs it**, one setting at a time (`grep -n '^PUBLISHER_MATERIALIZE_ENABLED=' .env`), and report the decision, not the value. Never read the value of a setting below, under any of its names, or of a connection's password, token, key or private key in `publisher.config.json`. A fix renames in place (`sed` on the name) and leaves the value as it is, unless the check says the value must change; then say what to write, without echoing the old value. Show an edit as the name it changes, not as the whole line.

<!-- settings-migration:secret:start (generated from packages/server/src/settings/registry; run `bun run generate-settings-reference` in packages/server) -->

| Setting | Names |
| --- | --- |
| `admin.catalogDatabase` | `PUBLISHER_ADMIN_CATALOG_DATABASE`, `admin.catalogDatabase` (file) |
| `admin.storage.keyId` | `PUBLISHER_ADMIN_STORAGE_KEY_ID`, `--admin-storage-key-id`, `admin.storage.keyId` (file) |
| `admin.storage.secret` | `PUBLISHER_ADMIN_STORAGE_SECRET`, `admin.storage.secret` (file) |
| `authorize.bypassSecret` | `PUBLISHER_AUTHORIZE_BYPASS_SECRET`, `PUBLISHER_BYPASS_AUTHORIZE_SECRET`, `authorize.bypassSecret` (file) |
| `authorize.bypassSecretPrevious` | `PUBLISHER_AUTHORIZE_BYPASS_SECRET_PREVIOUS`, `authorize.bypassSecretPrevious` (file) |
| `retrieval.embedding.apiKey` | `PUBLISHER_RETRIEVAL_EMBEDDING_API_KEY`, `EMBEDDING_API_KEY`, `retrieval.embedding.apiKey` (file) |
| `retrieval.llm.apiKey` | `PUBLISHER_RETRIEVAL_LLM_API_KEY`, `LLM_API_KEY`, `retrieval.llm.apiKey` (file) |

<!-- settings-migration:secret:end -->

- **A secret never moves into a file.** It stays in the environment; the file names it as `"${VAR}"`.
- **Ask for the scope** (directories, deployments, files) unless the request names it.
- **Say what you could not read.** A check reads only files in scope. It cannot see a package a configuration lists at a `gs://`, `s3://` or git location, a package published to a running server through its API (it lives in that server's data root, not in these files), or a hosted Publisher's packages. Never report "nothing found" for a check whose files you could not all read: report "could not check" and name what you could not see, so the user checks it there.
- **Change nothing without a yes.** Before the first edit, suggest committing or copying the files in scope so every edit can be undone. Show each check's edits first, apply them on a yes, one check at a time.
- **Ask before running anything that reaches a database.** `--check` binds no port and writes nothing, but it loads every package, which connects to its databases.
- **`--check` exists from 0.18.7.** An older release ignores the flag with a warning and starts a normal server: it binds its port, writes its data root and loads packages. For a target before 0.18.7, never run it; verify by reading the files.

## Step 1: the two versions

Find the Publisher version the files in scope pin, with file and line:

- `@malloy-publisher/server` in `package.json`, and the version the lockfile resolved;
- `npx @malloy-publisher/server@<version>` in a script, Makefile, CI workflow or README;
- an image tag: `Dockerfile` `FROM`, compose `image:`, Kubernetes or Helm `image`, a Terraform variable;
- a version manifest the repository keeps.

- One pin: that is the current version.
- Pins that disagree: list them, ask which one is in use. Two deployments are migrated separately.
- No pin, or `latest`: ask. Do not assume the newest release.
- A pin that names a line, not a release (an image tag `:0.19` or `canary`, a range `^0.19.0`, `~0.19.2` or `0.19.x`): take the version the lockfile resolved, if there is one; otherwise ask which release runs.
- `0.0.0-dev`, a build from a clone of the repository: ask which release or commit it was built from.
- A pin already bumped: ask which version ran before.

The target is the version the invocation names; with none, ask. A target at or below the current version: say there is nothing to migrate.

If the target came out after this copy of the skill was installed, its checks may not cover it: say so once in the report, and that `npx -y @malloy-publisher/skills@latest install` updates the skill.

Compare versions as semver: a pre-release sorts below its release, and build metadata (`+…`) is ignored. A canary, `0.19.5-canary.<time>.g<hash>`, was built before 0.19.5 shipped, so the window from it includes 0.19.5's breaking changes. Some may already be in the canary; listing them is safe, since a check finds nothing where the files already match.

## Step 2: what is breaking

The breaking changes of a release live in one of two places:

- **Releases before the move to tag releases** (the archive's newest section is the last of them): the archive, [`changelog/RELEASE_NOTES.md`](https://github.com/malloydata/publisher/blob/main/changelog/RELEASE_NOTES.md) (in a clone, at that path; otherwise fetch it from GitHub). Its sections are headed `## [<version>] — <title>`. A section is breaking when its heading marks it, in any of the spellings the file uses: `(BREAKING)` or `(BREAKING for …)` after the dash or at the end of the heading, or `breaking:` / `BREAKING:` after the dash. A release's "upgrading from …: the checklist" section summarizes the others; use it to check you missed none. Also count a change a section's text marks breaking without its heading saying so, such as `[cli, breaking for scripts]`.
- **Later releases:** each release's page, `https://github.com/malloydata/publisher/releases/tag/v<version>`. Its breaking changes come first, under `### Breaking changes`, each as a `#### <title>` with its migration note. The release's npm packages carry the same notes as `CHANGELOG.md`.

Take every release above the current version and at or below the target, oldest first, and list each breaking change in them as one line of the report. A check under **Checks** covers a change when the check's `since` is that release and its title names the change, or, for a later release, when the check's `covers` is the change's `####` title. Otherwise say where the change shows (which files, clients or answers), from its own note.

## Step 3: what applies here

First list where packages come from: package folders in scope, and every package location a `publisher.config.json` in scope names. A location outside the files in scope (`gs://`, `s3://`, a git URL, a path outside scope) is unread; so is any package the user publishes through the API. Ask whether there are any of those.

For each check the window names, read its file in full and run its **Detect** over the files in scope. Record each finding as file, line and name. A check whose Detect reads packages, run where some packages are unread, reports what it found in the rest and "could not check" for the unread ones, named. Then run the optional checks' **Detect**.

## Step 4: the report

```text
This directory runs 0.16.1 (docker-compose.yml:7). Target: 0.18.10.

Breaking between them:
  0.18.7  retired-settings           2 names in .env, 1 in publisher.config.json   can migrate
  0.18.8  package-versioning         3 packages have no version                    needs you: pick each version
                                     could not check 2 packages at gs://… (publisher.config.json:14): check their publisher.json there
  0.18.8  patch-location-to-publish  nothing found
  0.18.7  inherited row filters      not in files: a gated source may answer 403   read the release note

Optional:
  settings-to-config-file            9 settings in .env can move to publisher.config.json
```

List every breaking change in the window, including those no file shows. "Nothing found" means every file the check reads was read; otherwise it is "could not check", with what was not read. Then ask whether to apply the ones marked "can migrate".

## Step 5: apply and verify

For each accepted check, oldest release first: show the edits, apply them on a yes (a step marked **needs you** waits for the user's answer), say what each edit did, then run its **Verify** (its `--check` step only on a target of 0.18.7 or later). End with what changed, what is left for the user, and the release-note sections to read.

## Checks

<!-- settings-migration:checks:start (generated from the opening table of each file under migrations/; run `bun run generate-settings-reference` in packages/server) -->

| Check | Since | About | Kind |
| --- | --- | --- | --- |
| [`preaggregate-to-rollup`](migrations/preaggregate-to-rollup.md) | 0.15.0, 0.18.7 | `#(rollup)` replaces `#(preaggregate)` and `#@ preaggregate` | breaking |
| [`setting-names`](migrations/setting-names.md) | 0.15.0 | deprecated setting names to derived names | breaking |
| [`retired-settings`](migrations/retired-settings.md) | 0.18.0, 0.18.7, 0.18.8 | settings that were removed | breaking |
| [`package-versioning`](migrations/package-versioning.md) | 0.18.8 | every package is a published version | breaking |
| [`patch-location-to-publish`](migrations/patch-location-to-publish.md) | 0.18.8 | new package content is a publish | breaking |
| [`agents-to-workflows`](migrations/agents-to-workflows.md) | 0.18.9 | skill sets and workflows replace package agents | breaking |
| [`settings-to-config-file`](migrations/settings-to-config-file.md) | 0.15.0 | settings in `publisher.config.json`, secrets in the environment | optional |

<!-- settings-migration:checks:end -->
