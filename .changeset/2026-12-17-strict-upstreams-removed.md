---
"@malloy-publisher/server": minor
---

BREAKING: `buildInstructions.strictUpstreams` is removed, and a run that sends it is a 400

**`strictUpstreams` on `POST …/packages/{pkg}/materializations`, deprecated since 0.18.0 and accepted and ignored since, is removed.** A request whose `buildInstructions` carries it, with any value but `null`, is now a 400 that names it, the way `warehouseReach` already was; `null` still reads as absent. Every build is strict, as it has been since 0.18.0, so nothing about a build changes. The `strict_upstreams` counter label and its `buildInstructions options are deprecated and ignored` warning go with it, and so does the field from the API spec. **What to do:** omit it. See `docs/upgrading-to-0.27.md`.
