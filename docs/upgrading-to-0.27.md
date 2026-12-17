<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.27

0.27.0 is a breaking minor. This guide lists every change by who has to act:

1. [Package authors](#1-package-authors-models): what a model now builds, refuses or warns.
2. [API clients and hosts](#2-api-clients-and-hosts): statuses, request shapes and response fields.
3. [Operators](#3-operators): settings, startup, logs and metrics.
4. [Check before you upgrade](#4-check-before-you-upgrade): find what changes first.

The release notes on the [GitHub Release](https://github.com/malloydata/publisher/releases) carry
the full note for each change.

## 1. Package authors (models)

| Situation | 0.26.x | 0.27.0 | What to do |
| --------- | ------ | ------ | ---------- |

## 2. API clients and hosts

| Field | 0.26.x | 0.27.0 | What to do |
| ----- | ------ | ------ | ---------- |
| A package `location`, on a publish or in a configured package, that is a GitHub location with a `?` query (`https://github.com/<owner>/<repo>/tree/<ref>?…`, with no directory after the ref) | Not refused: the `?` and what follows stayed in the ref, repository or package name, so `…/tree/<ref>?…` named a ref no repository has and was cloned at the default branch with a warning (a publish answered 2xx); with a directory after the ref the publish already failed, as the package path did not exist | A publish answers `400`, `A GitHub package location takes no query`; a configured package fails to load, and only that package does. Name a branch or tag as `…/tree/<ref>`, never in a query | Write the ref in the path (#2641) |
| A `PATCH` of an unversioned package whose `manifestLocation` is a relative path | Bound when the path named a file under the server's working directory (it was read against it); otherwise refused as a manifest that does not bind. A `file:/abs` form was already refused | `400`: it must be a `gs://`, `s3://`, `https://` or `file://` URI or an absolute path, as on a version's routes | Give an absolute path (#2641) |
| A publish or a configured package whose `gs://`, `s3://`, Azure Blob Storage or https `.zip` location cannot be fetched or extracted | An empty `gs://` or `s3://` prefix answered a `404`, and so did a missing Azure blob; a failed object-store call, an Azure one included, answered a 500 carrying no reason; an archive that is no zip, is corrupt or holds a symbolic link answered a 400 or 500 with no reason; no bound on what an archive expands to | `424 PACKAGE_FETCH_FAILED` when the location says no (an empty prefix, a missing Azure blob or container, a 4xx but 408 and 429 (an Azure 403 included), a 400 for an expired signed URL, a refused redirect or address, an https download's host that does not resolve, a path of this server that holds nothing), `502 PACKAGE_FETCH_FAILED` when it could not be reached (a 408, a 429, a 5xx, a reset, a timeout, a TLS error, a GitHub clone whose host does not resolve, an Azure request that could not be sent, an https download that has not finished within an hour), and `400 PACKAGE_ARCHIVE_INVALID` for an archive it will not extract (a tree with no `publisher.json` is a `400` with no reason on an install with no versions, where it answered a `404`; a versioned publish of one answers `400 PACKAGE_VERSION_MISSING`, as before); a publish whose `location` no source claims (`http://`, a relative path, an `https://` one that is no `.zip`, Azure blob or GitHub location) answers `400`, where it fetched nothing and failed as a `500` (except a non-GitHub https location whose text held `github.com/<owner>/<repo>`, such as `wwwgithub.com/o/r`, `ww.github.com/o/r` or `evil.test/www.github.com/o/r`, which 0.26 cloned from github.com instead: write `https://github.com/<owner>/<repo>`); an `https://` location is read by its scheme and a `.zip` suffix in any case, a `gs://` or `s3://` one by its scheme, and an Azure Blob URL read as the server's identity by its `.zip` suffix; a GitHub location is `git@github.com:`, or an https one on `github.com` or `www.github.com` (a `www.github.com/…/tree/<ref>` location now clones that ref, where 0.26 served the default branch), in any case, with one trailing dot and port 443 or none (another port is an ordinary https host), and any other host is never cloned as GitHub's; a GitHub clone that fails is placed by git's own text (a repository that is not found or asks for a credential is a `424`, a network, DNS or TLS failure a `502`), and one it cannot place, this server's own disk failing included, stays a `500`, where a configured location's was a `404`; a location the URL parser rejects answers `400 INVALID_REQUEST`; an archive that expands past 8 GiB or 100,000 entries answers `413`, with no reason. The messages name the class and no upstream status, errno or server path. The `502` sends `Retry-After: 5`, as a manifest's `503` does. A manifest bind's statuses changed: see the manifest row below | A host re-signs the location and sends again on a `424`, sends again on a `502`, and treats a `400` or `413` as final; a client that branched on `PACKAGE_NOT_FOUND` or a 5xx for a failed download branches on `PACKAGE_FETCH_FAILED` (#2641) |
| A reload (`GET …/packages/{package}?reload=true`) or a restore of a package or version that was installed from an `https://` `.zip` | Not installable, so neither happened | `424 PACKAGE_RELOAD_UNAVAILABLE`: the recorded location holds no signature, so nothing is fetched. The same reason for both, since no fetch is made and re-signing the same link cannot help | Publish the package again with a fresh link; a client that treats every `424` as a fetch failure to retry should not retry this one (#2641) |
| A build manifest bind (a publish, a `PUT …/versions/{version}/manifest`, a `PATCH` with a `manifestLocation`) that cannot read its location | A refused read (a 401, 403, 404 or 410) and an unreachable one (a timeout, a reset, a 5xx) answered `500 MANIFEST_UNAVAILABLE`: only a transient database error answered `503`. A manifest that did not parse answered `422` carrying the parser's text | A refused read answers `400 MANIFEST_UNAVAILABLE`, an unreachable one `503` with `Retry-After: 5`, and a manifest that does not parse `422` with a fixed "not a JSON manifest" (the parser's text, which quotes the body, goes to the log). A server-side failure (an Azure location with no server identity, a recompile that ran out of time) is still `500`, as a `gs://` or `s3://` read with no credentials is | A host that retried a manifest `500` on a refused read now gets a final `400`: re-sign the location and send again. A host that treated the `500` as final now gets a `503` to send again after 5 seconds (#2641) |
| `location` of a package published from an `https://` URL (a signed `.zip`, an Azure Blob URL with a SAS query included), and a `manifestLocation` bound to an `https://` URL | No such package: a non-GitHub `https://` location was not installable, and a version's routes refused an `https://` `manifestLocation` | Installed and bound, and stored, logged, traced and answered without userinfo, query and fragment, since a signed URL's query is a credential. An Azure Blob URL (`https://<account>.blob.core.windows.net/<container>/<blob>`) that carries a query is a signed link, read through the same guarded download; one with no query still reads as the server's own Azure identity | A client that stored or compared the raw URL compares it with those parts stripped, and cannot re-fetch from the recorded location: publish again. A `PATCH` that echoes the redacted `location` is accepted. A `PATCH` that names a package `location` with a query (`?versionId=2`) names a different location (a `409`), since a signature cannot be told from a meaningful parameter: echo the location as answered, which has none. A request that names the recorded `https://` manifest location again (a `PATCH` on a versioned or an unversioned package, or a `PUT …/manifest`) is an echo: one bound from a signed link binds the copy the server kept and reads nothing, and any other echo whose read fails, whatever the failure, is answered unchanged (the one https manifest 0.26 read, an Azure-identity one, answered `500` or `422` for the same failed read) ([the one rule](packages.md#a-signed-link-after-a-restart)): to bind a rebuilt manifest, send a fresh signed link (or another location). **After a restart, a version or package bound from a signed link must be bound again by the host with a fresh link** ([the one statement](packages.md#a-signed-link-after-a-restart)): the server's reading of the bare recorded URL until then is a fallback, not part of the contract, and a later release may refuse it instead. An Azure SAS link's recorded location is the bare blob URL, which a reload or a restore reads through the server's own Azure identity. A configured package's own `publisher.json` may not name an `https://` `manifestLocation` (refused with `400` when fetched from a remote location; a published version and a reload never read the field). `contractLocation` still takes no `https://` URL, and no SAS query. Version rows an earlier release stored keep the `sourceLocation` they recorded, userinfo included: a restore of one reads that text as it was written, and an earlier GitHub location with a `?` query now refuses to restore, as a publish of it refuses (#2641) |

## 3. Operators

### Behavior

| Configured | 0.26.x | 0.27.0 | What to do |
| ---------- | ------ | ------ | ---------- |

### Metrics

| Metric | 0.27.0 | What to do |
| ------ | ------ | ---------- |

## 4. Check before you upgrade

1. **Find package locations that are a GitHub URL with a `?` query**, in `publisher.config.json` and in
   the publish calls of your tooling, and write the branch or tag as `…/tree/<ref>`; and find `PATCH`
   calls that send a relative `manifestLocation`, and send an absolute path or a URI
   ([section 2](#2-api-clients-and-hosts), #2641).
