---
"@malloy-publisher/server": minor
---

BREAKING: "extract declarations unreadable" answers 503 `EXTRACT_DECLARATIONS_UNREADABLE`, with no `Retry-After`

**[breaking] A package-scoped route on a managed connection that is refused because the package's `#(extract)` declarations could not be read now answers 503 with `reason: EXTRACT_DECLARATIONS_UNREADABLE` and no `Retry-After`.** It answered `ADMISSION_REFUSED` with `Retry-After: 5`, which told a client or router to retry; but a retry fails the same way until the package reloads with models that load. The status is unchanged, and so is the message. MCP gives the same reason, with advice to reload rather than retry.

The other `ADMISSION_REFUSED` 503s are unchanged, including "theme storage is still initializing", which clears by itself and keeps `Retry-After`.

**Who is affected:** a client or router that retries every 503 `ADMISSION_REFUSED`, or matches its reason. **What to do:** treat `EXTRACT_DECLARATIONS_UNREADABLE` as not retryable: fix the package's models and reload it (`GET …/packages/{pkg}?reload=true`). See [docs/upgrading-to-0.24.md](https://github.com/malloydata/publisher/blob/main/docs/upgrading-to-0.24.md).
