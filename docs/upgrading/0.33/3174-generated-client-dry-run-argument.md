---
section: clients
breaking: yes
situation: A client generated from `api-doc.yaml` that passes `options` to `createEnvironment` or `updateEnvironment` by position
before: `createEnvironment(environment, options)` and `updateEnvironment(environmentName, environment, options)`
after: both take `dryRun` before `options`
action: pass `undefined`, or the `dryRun` you want, before `options`
check: Search your code for calls of a generated client's `createEnvironment` and `updateEnvironment` that pass `options`.
---
