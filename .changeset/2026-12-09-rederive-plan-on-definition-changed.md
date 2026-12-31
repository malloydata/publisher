---
"@malloy-publisher/server": patch
---

A run that finds a source's address moved derives the build plan again

When an upstream column changed at its origin after a package loaded, a host's run of a source failed `definition_changed`, as it should, but the build plan kept naming the old address until the package was reloaded, so every retry and scheduled run dispatched that address and failed the same way. Such a run now derives the package's build plan again before it settles, refetching the schemas its tables read as a reload does, so the next read of the plan names the new address and a run dispatched at it builds. A published version's files are untouched; only its plan, which the warehouse decides, moves. If the plan cannot be derived again (the upstream cannot be read now, say), the plan in force keeps serving and the package carries a `materialization-plan-rederive-failed` warning naming the sources and why, until a derivation succeeds. See [docs/materialization.md](docs/materialization.md).
