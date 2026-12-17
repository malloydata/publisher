---
"@malloy-publisher/server": minor
---

Startup refuses what it used to warn about and ignore

**[breaking] Every mistake the server used to warn about at startup, then ignore or read its old way, now fails startup**, with `PUBLISHER_INIT_FAILED` and a message saying what to change. This is step 3 of the configuration design ([#1474](https://github.com/malloydata/publisher/pull/1474)). **Before upgrading, start the current release with your configuration and read its startup warnings:** each one is a failure in this release, except a deprecated name's and a removed setting's.

- **An unknown flag** (`Unknown flag --mcp_prot. Did you mean --mcp-port?`), named without any `=value` it was given, so a secret written as `--flag=value` never reaches the log.
- **A flag with no value after it** (`--port has no value after it.`), **a flag given an empty value** (`--watch-env "$WATCH"` with `WATCH` unset), and **a value flag followed by another flag where its value belongs**: `--root --init` used to set the server root to `--init`.
- **An argument that is neither a flag nor a flag's value** (`--root /srv stray`), which was ignored without a word. It is named by its position, not its text, which may be a secret put in the wrong place.
- **A value after a switch.** `--allow-proxy-connections false` used to turn proxy connections on and warn, and `--allow-proxy-connections flase` did so without a word. Both now fail and name `--no-allow-proxy-connections`, showing the word only when it is `true` or `false`.
- **An unknown key in `publisher.config.json`**, with the nearest key it may be a typo of; **a dotted key** (`"admin.allowedHosts"`), which the file never read as a path, with the nested form to write instead; and **a section of the file that is not an object** (`"mcp": "on"`, and `"snowflake": 1`, which was not even warned about).
- **A setting the file cannot give**: a launch setting (`root`, `config`, `useBundledDefault`, `initializeStorage`, `watchEnvironments`), which decides which file is read, and one that is never read from a file (`materialize.simulate`, `snowflake.applicationName`). The value never took effect, so remove it from the file; move it to a variable or flag only if you mean it to take effect now, since `initializeStorage` there resets the store.
- **A deprecated boolean name given a value it has always read differently from every other boolean**, so the value cannot change meaning when the name goes. Examples:
  - `INITIALIZE_STORAGE=1`, which was off;
  - `PUBLISHER_ALLOW_PROXY_CONNECTIONS=yes`, which was off;
  - `DISABLE_RESPONSE_LOGGING=yes`, which did not disable;
  - `"frozenConfig": "false"`, which froze the server;
  - `"frozenConfig": "${VAR}"` with the variable set to anything but `true`, which also froze the server, since the old reading took any string as on. It now fails closed: set the variable to `true` to stay frozen, or write `"frozenConfig": false` to unfreeze.

  Write the value it was read as, which the warning names (`INITIALIZE_STORAGE=false`, `"frozenConfig": true`). Do not carry the same text to the setting's derived name: there it reads the other way, so `PUBLISHER_INITIALIZE_STORAGE=1` resets the store.

- **A value that does not parse, on the two settings that used to fall back to their default:** `LOG_LEVEL` (an unknown level was `debug`) and `mcp.includeHiddenFilesAndSources` in the file (a string was `false`).

**What stays the same.** A deprecated name still works, with its warning and its count in `publisher_deprecated_usage_total`; a later release removes it. A removed setting's name (the list in `packages/server/src/settings/registry/retired.ts`) is still ignored with a warning, given with a value or without one, so a deployment can keep it set while it may still roll back; `servingApiEnabled` still reads `false` as `role: admin` and refuses a value neither true nor false, as before. A key in the file that starts with `$`, such as `$schema`, is left to editors.

## Upgrading

### Operators

| Situation | Before | After | What to do |
| --- | --- | --- | --- |
| An unknown flag (`--mcp_prot 4041`), or an unknown `--flag=value` | Warned, ignored | **Breaking:** fails startup (`PUBLISHER_INIT_FAILED`), naming the nearest flag; a `--flag=value` is named without its value | Fix or remove the flag |
| A flag with no value after it (`--port` last) | Warned, ignored | **Breaking:** fails startup | Give it its value, or remove it |
| A flag given an empty value (`--watch-env "$WATCH"` with `WATCH` unset, or `--port=`) | Warned as having no value, ignored | **Breaking:** fails startup, saying the value was empty | Set the variable, or leave the flag out |
| An argument that is neither a flag nor a flag's value (`--root /srv stray`) | Ignored, with no warning | **Breaking:** fails startup, naming its position, not its text | Remove it, or put its flag before it |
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

### Check before you upgrade

- **Startup warnings.** Start 0.26.x with the configuration you will upgrade (the same flags,
  variables and `publisher.config.json`) and read its startup warnings. Do it on a copy of the
  server root, or with `initializeStorage` off: it is a real start. Each warning fails startup in
  0.27.0 but three: a deprecated name's, a removed setting's (it says the setting was removed or is
  replaced), and an unknown key that starts with `$`, which 0.27.0 no longer reads. 0.27.0 prints
  every failure at once under `PUBLISHER_INIT_FAILED`, except that a `publisher.config.json` it
  cannot parse is reported alone, and the rest after it is fixed.
- **Keep what each refused value did.** Fix a refused boolean by writing the value 0.26.x read it
  as, not by moving its text to another name, and remove a key the file never read rather than
  moving it to a variable. Then check the effective freeze, storage reset and proxy settings in the
  startup line before serving traffic.
