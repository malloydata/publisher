---
"@malloy-publisher/server": patch
---

A build plan is no longer answered without the package's extracts when they could not be planned

When a server loaded a published version while an extract's destination could not be opened, `GET …/build-plan` answered 200 with a plan that left the extracts out, with no warning, and went on doing so after the destination came back. It now answers 503 `BUILD_PLAN_REFRESHING` with `Retry-After`, as it does while the plan is still being made, and plans the extracts again in the background, so the plan is whole once the destination opens. The model read, the compile check, a dry run and a materialization run still read the plan without its extracts in that state, as in 0.32.0.
