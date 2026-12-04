<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# settings-to-config-file: settings in `publisher.config.json`, secrets in the environment

| | |
| --- | --- |
| id | `settings-to-config-file` |
| since | 0.15.0 |
| kind | optional: tidying, nothing breaks without it |
| applies to | environment files, compose and Kubernetes files, scripts, CLI flags, `publisher.config.json` |

Every server setting can be given three ways: a flag, a variable, or its key in `publisher.config.json`. When more than one is given, the flag wins, then the variable, then the file. Keeping settings in the file puts the configuration in one reviewed place; the environment keeps only the settings below and the secrets.

## Detect

Every `PUBLISHER_*` variable and `--` flag in scope that names a setting, found by name (SKILL.md, *Read setting names, not files*) and never by opening the files whole (the [configuration reference](https://github.com/malloydata/publisher/blob/main/docs/configuration.md#environment-variables--cli-flags) lists them). Leave out:

- the settings in the table below;
- the settings SKILL.md lists as never read: a move would read their values;
- deprecated names: run `setting-names` first;
- variables that a `publisher.config.json` value references as `${VAR}`.

Report file, line and name.

<!-- settings-migration:environment-only:start (generated from packages/server/src/settings/registry; run `bun run generate-settings-reference` in packages/server) -->

| Setting | Variable | Why it stays |
| --- | --- | --- |
| `root` | `PUBLISHER_ROOT` | A launch setting: it decides which file is read, so it is a variable or a flag only. |
| `config` | `PUBLISHER_CONFIG` | A launch setting: it decides which file is read, so it is a variable or a flag only. |
| `useBundledDefault` | `PUBLISHER_USE_BUNDLED_DEFAULT` | A launch setting: it decides which file is read, so it is a variable or a flag only. |
| `initializeStorage` | `PUBLISHER_INITIALIZE_STORAGE` | A launch setting: it decides which file is read, so it is a variable or a flag only. |
| `check` | `PUBLISHER_CHECK` | A launch setting: it decides which file is read, so it is a variable or a flag only. |
| `checkFailOnWarnings` | `PUBLISHER_CHECK_FAIL_ON_WARNINGS` | A launch setting: it decides which file is read, so it is a variable or a flag only. |
| `watchEnvironments` | `PUBLISHER_WATCH_ENVIRONMENTS` | A launch setting: it decides which file is read, so it is a variable or a flag only. |
| `admin.catalogDatabase` | `PUBLISHER_ADMIN_CATALOG_DATABASE` | A secret: in the file only as the whole reference `"${PUBLISHER_ADMIN_CATALOG_DATABASE}"`, with the value left in the environment. |
| `admin.storage.secret` | `PUBLISHER_ADMIN_STORAGE_SECRET` | A secret: in the file only as the whole reference `"${PUBLISHER_ADMIN_STORAGE_SECRET}"`, with the value left in the environment. |
| `snowflake.applicationName` | `PUBLISHER_SNOWFLAKE_APPLICATION_NAME` | The file must not carry it: a variable only. |
| `materialize.simulate` | `PUBLISHER_MATERIALIZE_SIMULATE` | The file must not carry it: a variable only. |
| `authorize.bypassSecret` | `PUBLISHER_AUTHORIZE_BYPASS_SECRET` | A secret: in the file only as the whole reference `"${PUBLISHER_AUTHORIZE_BYPASS_SECRET}"`, with the value left in the environment. |
| `authorize.bypassSecretPrevious` | `PUBLISHER_AUTHORIZE_BYPASS_SECRET_PREVIOUS` | A secret: in the file only as the whole reference `"${PUBLISHER_AUTHORIZE_BYPASS_SECRET_PREVIOUS}"`, with the value left in the environment. |
| `retrieval.embedding.apiKey` | `PUBLISHER_RETRIEVAL_EMBEDDING_API_KEY` | A secret: in the file only as the whole reference `"${PUBLISHER_RETRIEVAL_EMBEDDING_API_KEY}"`, with the value left in the environment. |
| `retrieval.llm.apiKey` | `PUBLISHER_RETRIEVAL_LLM_API_KEY` | A secret: in the file only as the whole reference `"${PUBLISHER_RETRIEVAL_LLM_API_KEY}"`, with the value left in the environment. |

<!-- settings-migration:environment-only:end -->

## Fix

For each setting found (**needs you**: confirm the list first):

1. Add its key to `publisher.config.json`: the key's dots are nesting, so `mcp.port` is `{"mcp": {"port": 4040}}`. Write a number, boolean or list as JSON, not as a string.
2. Remove the variable or flag it came from. Remove it from every place that sets it (an `.env` file, a compose `environment:` list, a Kubernetes `env:` entry, a start script), or the variable still wins over the file.
3. The value moves from where it was set into the file. A setting in the table above stays where it is.

Change one deployment at a time: two deployments that share a `publisher.config.json` and set different values in their environments need those values kept apart (one file each, or the variable kept).

## Verify

On a target of 0.18.7 or later, and with the user's agreement, run the target release with `--check` and the changed configuration (`--config <file>` when the file is not in the working directory). It binds no port, but it loads every package. Its startup line `Settings given: <key>=<value> from <source>` shows the config file as the source of each setting moved. Read the `from` parts only; do not repeat the line.

On a target before 0.18.7, `--check` does not exist: an older release ignores it and starts a normal server. Verify there by reading the changed files: no old name is left in scope.

## More

[Configuration](https://github.com/malloydata/publisher/blob/main/docs/configuration.md)
