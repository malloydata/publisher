---
"@malloy-publisher/server": minor
---

A reload that only ran out of time no longer blocks builds

**[change] A reload that ran out of time (`package-load-timeout`) refuses no build.** Its `/status` `loadErrors` stale entry stays as documented. But a standalone build of the package, or of a run that needs it, used to answer `409` with a message saying the files needed fixing. It now runs, because a reload that only timed out found nothing wrong with the files. A reload whose files fail to compile still blocks builds, and a timeout after such a reload keeps that refusal in force. **Who is affected:** a host or script that waited for the 409 to clear after a timed-out reload. **What to do:** nothing. See [docs/deployment.md](https://github.com/malloydata/publisher/blob/main/docs/deployment.md).
