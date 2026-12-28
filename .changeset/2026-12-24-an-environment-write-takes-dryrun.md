---
"@malloy-publisher/server": patch
---

An environment create or update can be checked without being made

**[feature] `POST /api/v0/environments` and `PATCH /api/v0/environments/{environmentName}` take `?dryRun=true`.** The request runs the write's checks and stores nothing: no package is downloaded or installed, no row is stored and no connection is opened. It may leave an empty private temp directory on the server. It answers 200 with the environment as the write would leave it, in its public view, or the refusal those checks make, the 409 `DESTINATION_IN_USE` included, whose message says the rest of the request was applied: a dry run applies nothing. `packages` in the answer is those the environment has now, so `[]` for a new name: the ones a create brings are checked and not listed. What only the write can find, such as a package that cannot be fetched or a value the store cannot save, is not reported. A dry run does not check `syncs`, so a body that carries them is a 400. A server from before this release ignores `dryRun` and does the real write.

A client generated from `api-doc.yaml` gains a `dryRun` argument before `options` on `createEnvironment` and `updateEnvironment`, so a caller that passes `options` by position must add `undefined` before it.

**[fix] An environment `readme`, or a package `location` in a create, that is not a string answers 400.** It usually answered 500.
