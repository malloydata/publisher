<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.27

0.27.0 is a breaking minor. This guide lists every change by who has to act:

1. [Package authors](#1-package-authors-models): what a model now builds, refuses or warns.
2. [API clients and hosts](#2-api-clients-and-hosts): statuses, request shapes and response fields.
3. [Operators](#3-operators): settings, startup, logs and metrics.
4. [Check before you upgrade](#4-check-before-you-upgrade): find what changes first.

The release notes on the [GitHub Release](https://github.com/malloydata/publisher/releases) carry
the full note for each change.

## 1. Package authors (models)

| Situation | 0.26.x | 0.27.0 | What to do |
| --------- | ------ | ------ | ---------- |

## 2. API clients and hosts

| Field | 0.26.x | 0.27.0 | What to do |
| ----- | ------ | ------ | ---------- |

## 3. Operators

### Behavior

| Configured | 0.26.x | 0.27.0 | What to do |
| ---------- | ------ | ------ | ---------- |
| An unknown flag (`--mcp_prot 4041`), or an unknown `--flag=value` | Warned, ignored | **Breaking:** fails startup (`PUBLISHER_INIT_FAILED`), naming the nearest flag; a `--flag=value` is named without its value | Fix or remove the flag |
| A flag with no value after it (`--port` last) | Warned, ignored | **Breaking:** fails startup | Give it its value, or remove it |
| A value flag followed by another flag (`--root --init`) | The second flag became the first's value (the root was `--init`), with a warning | **Breaking:** fails startup | Write the first flag's value right after it |
| A value after a switch (`--allow-proxy-connections false`) | The value was ignored and the switch turned the setting on, with a warning | **Breaking:** fails startup, naming the `--no-` flag | Write the switch alone, or its `--no-` form |
| An unknown key in `publisher.config.json` (a typo such as `adminApiEnable`), or a dotted one (`"admin.allowedHosts"`) | Warned, ignored | **Breaking:** fails startup, naming the nearest key or the nested form | Fix the key, or nest it (`{"admin": {"allowedHosts": …}}`) |
| A section of the file that holds settings but is not an object (`"mcp": "on"`) | Warned, ignored | **Breaking:** fails startup | Make it an object, or remove it |
| A launch setting in the file (`root`, `config`, `useBundledDefault`, `initializeStorage`, `watchEnvironments`), or one never read from it (`materialize.simulate`, `snowflake.applicationName`) | Warned, ignored | **Breaking:** fails startup | Set it as a variable or a flag, and remove it from the file |
| A deprecated boolean name given a value it reads differently from every other boolean (`INITIALIZE_STORAGE=1`, `PUBLISHER_ALLOW_PROXY_CONNECTIONS=yes`, `DISABLE_RESPONSE_LOGGING=yes`, `"frozenConfig": "false"`) | Read the old way (the first two off, the third not disabling, the fourth frozen), with a warning | **Breaking:** fails startup | Write `true` or `false`, or move to the setting's derived name |
| `"frozenConfig": "${VAR}"` with the variable set to anything but `true` | Frozen, since any string read as on, with a warning | **Breaking:** fails startup | Set the variable to `true` or `false`, or write a JSON boolean |
| `LOG_LEVEL` an unknown level, or `mcp.includeHiddenFilesAndSources` a string in the file | The default (`debug`, `false`), with a warning | **Breaking:** fails startup | Write a level `LOG_LEVEL` names, or a JSON boolean |
| A deprecated name | Read, with a deprecation warning | Unchanged | Move to the derived name: a later release removes it |
| A removed setting's name (`retired.ts`), with a value or without one | Ignored, with a warning | Unchanged: ignored with a warning, never a failure, so it can stay set while a rollback is possible | Remove it once a rollback is no longer possible |
| A key starting with `$` in the file (`$schema`) | Warned as an unknown key, ignored | Not read, no warning | Nothing |

### Metrics

| Metric | 0.27.0 | What to do |
| ------ | ------ | ---------- |

## 4. Check before you upgrade

- **Startup warnings.** Start 0.26.x with the configuration you will upgrade (the same flags,
  variables and `publisher.config.json`) and read its startup warnings. Each one fails startup in
  0.27.0, except a deprecated name's (`… is deprecated`) and a removed setting's (`… is ignored: …
  was removed` or `… is deprecated, replaced by …`). Startup prints every failure at once, under
  `PUBLISHER_INIT_FAILED`.
