---
"@malloy-publisher/server": patch
---

A package whose build plan could not be derived says so in its warnings

When Publisher could not derive a package's build plan, the package, its dry run and its reload looked the same as for a package with nothing to materialize; only `GET …/build-plan` answered an error (409 `BUILD_PLAN_UNAVAILABLE`), which did not say why. The package's `warnings` now hold one entry that gives the cause, with `model` set to the file it failed on when the failure names one. It goes away once the plan is derived again: when a connection edit fixes the cause, on a reload, or, for a published version, when you publish a new one. A `--check` run set to fail on warnings now fails for such a package.
