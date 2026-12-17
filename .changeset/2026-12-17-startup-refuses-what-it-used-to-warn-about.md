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
