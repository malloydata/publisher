---
"@malloy-publisher/server": patch
---

Publisher can run as a short-lived build worker, installing a package and its build manifest from signed https links

- **`role: build`** runs a process that only builds. It answers the routes a build host calls, plus `/health*` and `/metrics`, and refuses every other main-API route with `403 ROLE_NOT_SERVING`. It mounts neither MCP nor the Console, and it refuses to start with the admin port set. [Process roles](docs/configuration.md#process-roles) lists its routes.
- **A package `location` may be an `https://` link to a `.zip`, and a `manifestLocation` an `https://` link,** for a worker with no cloud credentials. A signed link's query is a credential, so Publisher stores, logs, traces and answers the link without its userinfo, query and fragment. A package installed from one can't be fetched again: publish it again. The download refuses link-local and cloud-metadata addresses, connects only to the address it checked, and ignores `HTTPS_PROXY`. The manifest a signed link read is kept in memory, so a reload or a memory unload binds from it without reading the link again; a restart, an archive, an eviction from the in-memory cap or a first signed bind that failed transiently leaves none, and the host binds again with a fresh link while a lazy load reads the bare URL: live when the host refuses an unsigned request, bound to what the URL serves when it does not.
- **A failed download says what to do next:**

| Case                                                                          | Status | Reason                    |
| ----------------------------------------------------------------------------- | ------ | ------------------------- |
| The location refused: an expired link, a missing object, an unresolvable host | `424`  | `PACKAGE_FETCH_FAILED`    |
| The location couldn't be reached: a 5xx, a 429, a timeout, a reset            | `502`  | `PACKAGE_FETCH_FAILED`    |
| What was served isn't a package: not a zip, corrupt, no `publisher.json`      | `400`  | `PACKAGE_ARCHIVE_INVALID` |
| Too large: past 2 GiB to download, or 8 GiB or 100,000 files to extract       | `413`  |                           |

A manifest read keeps the answers it has had since 0.23: `MANIFEST_UNAVAILABLE` with `400`, `503` or `422`. [docs/build-runner.md](docs/build-runner.md) describes the worker, and [docs/security-posture.md](docs/security-posture.md) what the download defends against.
