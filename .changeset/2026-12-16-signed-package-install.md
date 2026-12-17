---
"@malloy-publisher/server": minor
---

A package installs from a signed https link, and a failed fetch says why, Azure Blob Storage included

An existing deployment may notice these changes. [docs/upgrading-to-0.27.md](docs/upgrading-to-0.27.md) has each in full, and a checklist to run before upgrading.

- **A package `location` may be an `https://` link to a `.zip`, and a `manifestLocation` an `https://` link,** for a worker with no cloud credentials. A signed link's query is a credential, so Publisher stores, logs, traces and answers the link without its userinfo, query and fragment, and a package installed from one can't be fetched again: publish it again. An Azure Blob URL with a SAS query is such a link; one with no query is still read as the server's Azure identity.
- **After a restart, a version or package bound from a signed link must be bound again by the host with a fresh link.** The server keeps the manifest a signed link read in memory only, so a reload or a memory unload binds from it and a restart, an archive or an eviction leaves none. The bare recorded URL a lazy load reads until then is a fallback, not part of the contract, and a later release may refuse it instead. [docs/packages.md](docs/packages.md#a-signed-link-after-a-restart) is the one statement.
- **The download is guarded.** It is cut off an hour after it starts, redirects included, and a few minutes without a byte, answering `502`. It refuses link-local and cloud-metadata addresses, Azure's WireServer, and the whole local-use NAT64 prefix (`64:ff9b:1::/48`), connects only to the address it checked, always checks certificates, and ignores `HTTPS_PROXY`. A configured package's own `publisher.json` may not name an `https://` `manifestLocation`: one fetched from a remote location that does is refused with `400` (a published version and a reload never read the field).
- **A failed download says what to do next:**

| Case                                                                          | Status | Reason                    |
| ----------------------------------------------------------------------------- | ------ | ------------------------- |
| The location refused: an expired link, a missing object or Azure blob, an https download's host that does not resolve | `424`  | `PACKAGE_FETCH_FAILED`    |
| The location couldn't be reached: a 5xx, a 429, a timeout, a reset, a TLS error, a GitHub clone whose host does not resolve | `502`  | `PACKAGE_FETCH_FAILED`    |
| What was served isn't a package: not a zip, corrupt                           | `400`  | `PACKAGE_ARCHIVE_INVALID` |
| Too large: past 2 GiB to download, or 8 GiB or 100,000 files to extract       | `413`  |                           |
| A reload or a restore of a package installed from an https `.zip`: its recorded location holds no signature, so nothing is fetched (publish it again) | `424`  | `PACKAGE_RELOAD_UNAVAILABLE` |

A manifest bind's answers changed: a refused read is now `400 MANIFEST_UNAVAILABLE` and an unreachable one `503` with `Retry-After: 5`, where both answered `500`; a manifest that does not parse is `422` with a fixed detail. A missing local path answers `424` the same way, and a local tree with no `publisher.json` answers a `400` with no reason on an install with no versions, where both answered a `404`; a versioned publish of such a tree answers `400 PACKAGE_VERSION_MISSING`, as before. A GitHub clone that fails is placed by git's own text (`424` or `502`). [docs/security-posture.md](docs/security-posture.md) says what the download defends against.

- **A GitHub location with a `?` query is refused** with `400`. It used to be cloned at the default branch, with a warning. Write the branch or tag in the path, as `…/tree/<ref>`.
- **A relative `manifestLocation` on an unversioned `PATCH` is refused** with `400`. It used to be read from the server's working directory. Send an absolute path or a URI.
- **A package location's token stays out of log lines.** The log lines that start or fail a GitHub, GCS or S3 package download, the watch-mode warnings and the "Invalid package path" error printed the location as written, so a GitHub location with a token in it (`https://<token>@github.com/…`) printed the token. They now leave out the userinfo, query and fragment. **If you ran an earlier release with a token in a package location, rotate the token:** the old log lines are not rewritten.
