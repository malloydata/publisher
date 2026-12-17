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
| A word after a switch (`--allow-proxy-connections false`, or a typo such as `flase`) | The word was ignored and the switch turned the setting on, with a warning for `true` or `false` and none for any other word | **Breaking:** fails startup, naming the `--no-` flag | Write the switch alone to turn it on, or its `--no-` form to turn it off |
| An unknown key in `publisher.config.json` (a typo such as `adminApiEnable`), or a dotted one (`"admin.allowedHosts"`) | Warned, ignored | **Breaking:** fails startup, naming the nearest key or the nested form | Fix the key, or nest it (`{"admin": {"allowedHosts": …}}`) |
| A section of the file that holds settings but is not an object (`"mcp": "on"`) | Warned, ignored | **Breaking:** fails startup | Make it an object, or remove it |
| A launch setting in the file (`root`, `config`, `useBundledDefault`, `initializeStorage`, `watchEnvironments`), or one never read from it (`materialize.simulate`, `snowflake.applicationName`) | Warned, ignored: the value never took effect | **Breaking:** fails startup | Remove it from the file. Do not move it to a variable or flag unless you mean it to take effect now: `initializeStorage` there resets the store on the next boot. `snowflake.applicationName` is a variable only (`PUBLISHER_SNOWFLAKE_APPLICATION_NAME`) |
| A deprecated boolean name given a value it reads differently from every other boolean (`INITIALIZE_STORAGE=1`, `PUBLISHER_ALLOW_PROXY_CONNECTIONS=yes`, `DISABLE_RESPONSE_LOGGING=yes`, `"frozenConfig": "false"`) | Read the old way (the first two off, the third not disabling, the fourth frozen), with a warning | **Breaking:** fails startup | Write the value it was read as, which the 0.26.x warning names: `INITIALIZE_STORAGE=false`, `PUBLISHER_ALLOW_PROXY_CONNECTIONS=false`, `DISABLE_RESPONSE_LOGGING=false`, `"frozenConfig": true`. Do not carry the same text to the setting's derived name: it reads there the other way (`PUBLISHER_INITIALIZE_STORAGE=1` resets the store) |
| `"frozenConfig": "${VAR}"` with the variable set to anything but `true` | Frozen, since any string read as on, with a warning | **Breaking:** fails startup | To keep the server frozen, as it was, set the variable to `true`. To unfreeze it, write `"frozenConfig": false`: the variable set to `false` still fails |
| `LOG_LEVEL` an unknown level, or `mcp.includeHiddenFilesAndSources` a string in the file | The default (`debug`, `false`), with a warning | **Breaking:** fails startup | Write a level `LOG_LEVEL` names, or a JSON boolean |
| A deprecated name | Read, with a deprecation warning | Unchanged | Move to the derived name: a later release removes it |
| A removed setting's name (`retired.ts`), with a value or without one | Ignored, with a warning | Unchanged: ignored with a warning, so it can stay set while a rollback is possible. `servingApiEnabled` is unchanged too: `false` is read as `role: admin`, and a value neither true nor false fails startup, as in 0.26.x | Remove it once a rollback is no longer possible |
| A key starting with `$` in the file (`$schema`) | Warned as an unknown key, ignored | Not read, no warning | Nothing |

### Metrics

| Metric | 0.27.0 | What to do |
| ------ | ------ | ---------- |

## 4. Check before you upgrade

- **Startup warnings.** Start 0.26.x with the configuration you will upgrade (the same flags,
  variables and `publisher.config.json`) and read its startup warnings. Do it on a copy of the
  server root, or with `initializeStorage` off: it is a real start. Each warning fails startup in
  0.27.0, except a deprecated name's (`… is deprecated`), a removed setting's (`… is ignored: …
  was removed` or `… is deprecated, replaced by …`), and an unknown key that starts with `$`, which
  0.27.0 no longer reads. 0.27.0 prints every failure at once under `PUBLISHER_INIT_FAILED`, except
  that a `publisher.config.json` it cannot parse is reported alone, and the rest after it is fixed.
- **Keep what each refused value did.** Fix a refused boolean by writing the value 0.26.x read it
  as, not by moving its text to another name, and remove a key the file never read rather than
  moving it to a variable. Then check the effective freeze, storage reset and proxy settings in the
  startup line before serving traffic.
