---
"@malloy-publisher/server": patch
---

An environment create or update can be checked without being made

**[feature] `POST /api/v0/environments` and `PATCH /api/v0/environments/{environmentName}` take `?dryRun=true`.** The request runs the checks the write runs, in the code the write runs them in, and writes nothing: no package is downloaded or installed, no row is stored and no connection is opened. It answers 200 with the environment as the write would leave it, in its public view, or the write's own refusal. It does not check `syncs`, so a body that carries them is a 400. A server from before this release ignores `dryRun` and does the real write.

**[fix] An environment `readme`, or a package `location` in a create, that is not a string answers 400.** It usually answered 500.
