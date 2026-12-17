---
"@malloy-publisher/server": minor
---

A package installs from a signed https link, and a failed fetch says why, Azure Blob Storage included

An existing deployment may notice three changes. [docs/upgrading-to-0.27.md](docs/upgrading-to-0.27.md) has each in full, and a checklist to run before upgrading.

- **A package `location` may be an `https://` link to a `.zip`, and a `manifestLocation` an `https://` link,** for a worker with no cloud credentials. A signed link's query is a credential, so Publisher stores, logs, traces and answers the link without its userinfo, query and fragment. A package installed from one can't be fetched again: publish it again. An Azure Blob URL with a SAS query is such a link; one with no query is still read as the server's Azure identity, so after a restart, or a reload or restore that fetches again, a package installed from a SAS link is read through that identity (it installs when the server has one with access, and answers `424` when it does not). The download is also cut off an hour after it starts, and a few minutes without a byte, answering `502`. The download refuses link-local and cloud-metadata addresses, connects only to the address it checked, and ignores `HTTPS_PROXY`. The manifest a signed link read is kept in memory, so a reload or a memory unload binds from it without reading the link again; a restart, an archive, an eviction from the in-memory cap or a first signed bind that failed transiently leaves none, and the host binds again with a fresh link while a lazy load reads the bare URL: live when the host refuses an unsigned request, bound to what the URL serves when it does not.
- **A failed download says what to do next:**

| Case                                                                          | Status | Reason                    |
| ----------------------------------------------------------------------------- | ------ | ------------------------- |
| The location refused: an expired link, a missing object or Azure blob, an unresolvable host | `424`  | `PACKAGE_FETCH_FAILED`    |
| The location couldn't be reached: a 5xx, a 429, a timeout, a reset            | `502`  | `PACKAGE_FETCH_FAILED`    |
| What was served isn't a package: not a zip, corrupt                           | `400`  | `PACKAGE_ARCHIVE_INVALID` |
| Too large: past 2 GiB to download, or 8 GiB or 100,000 files to extract       | `413`  |                           |

A manifest read keeps the answers it has had since 0.23: `MANIFEST_UNAVAILABLE` with `400`, `503` or `422`. A missing local path answers `424` the same way, and a local tree with no `publisher.json` answers `400 PACKAGE_ARCHIVE_INVALID` on an install with no versions, where both answered a `404`; a versioned publish of such a tree answers `400 PACKAGE_VERSION_MISSING`, as before. [docs/security-posture.md](docs/security-posture.md) says what the download defends against.

- **A GitHub location with a `?` query is refused** with `400`. It used to be cloned at the default branch, with a warning. Write the branch or tag in the path, as `…/tree/<ref>`.
- **A relative `manifestLocation` on an unversioned `PATCH` is refused** with `400`. It used to be read from the server's working directory. Send an absolute path or a URI.
- **A package location's token stays out of log lines.** The log lines that start or fail a GitHub, GCS or S3 package download, the watch-mode warnings and the "Invalid package path" error printed the location as written, so a GitHub location with a token in it (`https://<token>@github.com/…`) printed the token. They now leave out the userinfo, query and fragment. **If you ran an earlier release with a token in a package location, rotate the token:** the old log lines are not rewritten.
