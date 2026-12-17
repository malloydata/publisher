---
"@malloy-publisher/sdk": patch
"@malloy-publisher/app": patch
---

Every `@malloy-publisher/sdk` entry loads through `require()`

**[fix] `require("@malloy-publisher/sdk")`, `/client`, `/builder` and `/text` load.** The package is `"type": "module"`, but its CommonJS bundles were named `*.cjs.js`, so Node read them as ES modules and every `require()` threw `exports is not defined`. They now end in `.cjs`, and the exports map points at them. The main and `/builder` entries also read their dependencies' default exports correctly under `require()`, which threw `... is not a function` once the extension was right. `import` is unchanged. **Who is affected:** anyone loading the SDK from CommonJS, such as a plain Node script, a Jest setup without ESM, or a CommonJS server; bundlers and ESM consumers, the Console among them, were not. **What to do:** upgrade; no code change. `@malloy-publisher/app` no longer declares a `main` or a JavaScript `exports` entry: it ships the Console's built pages, and those entries named files it never contained.

Covers #1775
