<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.27.0

This guide lists every change in 0.27.0 by who has to act:

2. [API clients and hosts](#2-api-clients-and-hosts): statuses, request shapes and response fields.
3. [Operators](#3-operators): configuration and startup.
4. [Check before you upgrade](#4-check-before-you-upgrade): find what changes first.

The release notes on the [GitHub Release](https://github.com/malloydata/publisher/releases) carry
the full note for each change.

## 2. API clients and hosts

### HTTP statuses and request shapes

| Request | 0.26.x | 0.27.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| A package `location`, on a publish or in a configured package, that is a GitHub location with a `?` query (`https://github.com/<owner>/<repo>/tree/<ref>?…`, with no directory after the ref) | Not refused: the `?` and what follows stayed in the ref, repository or package name, so `…/tree/<ref>?…` named a ref no repository has and was cloned at the default branch with a warning (a publish answered 2xx); with a directory after the ref the publish already failed, as the package path did not exist | A publish answers `400`, `A GitHub package location takes no query`; a configured package fails to load, and only that package does. Name a branch or tag as `…/tree/<ref>`, never in a query | Write the ref in the path | #2641 |
| A `PATCH` of an unversioned package whose `manifestLocation` is a relative path | Bound when the path named a file under the server's working directory (it was read against it); otherwise refused as a manifest that does not bind. A `file:/abs` form was already refused | `400`: it must be a `gs://`, `s3://`, `https://` or `file://` URI or an absolute path, as on a version's routes | Give an absolute path | #2641 |

### Package-fetch reasons

| Response | 0.26.x | 0.27.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| A publish or a configured package whose `gs://`, `s3://`, Azure Blob Storage or https `.zip` location cannot be fetched or extracted | An empty `gs://` or `s3://` prefix answered a `404`, and so did a missing Azure blob; a failed object-store call, an Azure one included, answered a 500 carrying no reason; an archive that is no zip, is corrupt or holds a symbolic link answered a 400 or 500 with no reason; no bound on what an archive expands to | `424 PACKAGE_FETCH_FAILED` when the location says no (an empty prefix, a missing Azure blob or container, a 4xx but 408 and 429 (an Azure 403 included), a 400 for an expired signed URL, a refused redirect or address, an unresolvable host, a path of this server that holds nothing), `502 PACKAGE_FETCH_FAILED` when it could not be reached (a 408, a 429, a 5xx, a reset, a timeout, a TLS error, an Azure request that could not be sent, an https download that has not finished within an hour), and `400 PACKAGE_ARCHIVE_INVALID` for what is served that is no package this server loads (an archive it will not extract, or, on an install with no versions, a tree with no `publisher.json`, which answered a `404`; a versioned publish of one answers `400 PACKAGE_VERSION_MISSING`, as before); a location the URL parser rejects answers `400 INVALID_REQUEST`; an archive that expands past 8 GiB or 100,000 entries answers `413`, with no reason. The messages name the class and no upstream status, errno or server path. A manifest bind keeps its statuses: `400 MANIFEST_UNAVAILABLE` when the location says no, `503` when it cannot be reached | A host re-signs the location and sends again on a `424`, sends again on a `502`, and treats a `400` or `413` as final; a client that branched on `PACKAGE_NOT_FOUND` or a 5xx for a failed download branches on `PACKAGE_FETCH_FAILED` | #2641 |

### Locations a package is installed or bound from

| Location | 0.26.x | 0.27.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| `location` of a package published from an `https://` URL (a signed `.zip`, an Azure Blob URL with a SAS query included), and a `manifestLocation` bound to an `https://` URL | No such package: a non-GitHub `https://` location was not installable, and a version's routes refused an `https://` `manifestLocation` | Installed and bound, and stored, logged, traced and answered without userinfo, query and fragment, since a signed URL's query is a credential. An Azure Blob URL (`https://<account>.blob.core.windows.net/<container>/<blob>`) that carries a query is a signed link, read through the same guarded download; one with no query still reads as the server's own Azure identity | A client that stored or compared the raw URL compares it with those parts stripped, and cannot re-fetch from the recorded location: publish again. A `PATCH` that echoes the redacted `location` is accepted. A versioned `PATCH` echoing the bare location of a manifest bound from a signed link rebinds nothing, and an echo of an `https://` manifest whose bare URL the host refuses or answers 404 for (a signed version after a restart, an archive or an eviction from the in-memory cap) is answered unchanged, not as a `400`, while a gone `gs://`, `s3://`, Azure or `file://` manifest still answers `400`; an echo of an ordinary `https://` manifest fetches and binds the bytes there now, as `PUT` does; an unversioned one binds the manifest kept in memory for that URL, or, with none kept, reads the bare URL, which a host that needs the signature refuses: send the signed URL. A recorded Azure location has lost its SAS query, so it reads as the server's Azure identity from then on: after a restart, or a reload or restore that fetches the package again, a package installed from a SAS link is fetched through that identity if the server has one with access (and binds what it serves), and otherwise answers `424 PACKAGE_FETCH_FAILED`, where a package installed from another signed link is refused with "publish it again"; an echo of a SAS manifest's bare URL after a restart reads the same way, and answers `400` when the identity is refused. `contractLocation` still takes no `https://` URL, and no SAS query. The server keeps the manifest a signed request read in memory, so a memory unload or a reload binds from that copy and deleting the version or package drops it; after a restart, an archive, an eviction from the in-memory cap or a first signed bind that failed transiently there is none, a bind of the unsigned location is refused when the host needs the signature (`400 MANIFEST_UNAVAILABLE`) and a lazy load serves live, and one that does not binds what the bare URL serves; the host binds again with a fresh link. Version rows an earlier release stored keep the `sourceLocation` they recorded, userinfo included: a restore of one reads that text as it was written, and an earlier GitHub location with a `?` query now refuses to restore, as a publish of it refuses | #2641 |

## 3. Operators

### Configuration that is read differently

| Configured | 0.26.x | 0.27.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| `servingApiEnabled`, as a config key, `PUBLISHER_SERVING_API_ENABLED` or `--serving-api-enabled` / `--no-serving-api-enabled` | Read: `false` ran only the admin API, `true` was the default | Deprecated, still read. `false` is read as `role: admin` (the name that wins, a flag over a variable over the file, when several are set) and warns naming `role`, so no process quietly starts serving that was meant to be admin-only; `true` warns and is ignored. Beside a `role` it disagrees with (`false` with `serve` or `build`, `true` with `admin`) it fails startup (`PUBLISHER_INIT_FAILED`), naming both. | Move to `role`: replace `servingApiEnabled: false` with `role: admin` (`PUBLISHER_ROLE=admin`, `--role admin`). Delete `servingApiEnabled: true`, which the example `publisher.config.json` carried: the default role is `serve`. A later release stops reading the old name. The others warn as ignored. A build host rolled back to an image older than `role` does not read `PUBLISHER_ROLE` and serves every route: roll back only to an image that reads it. The same holds for an admin process, with a worse result: an older image ignores `role: admin` and defaults `servingApiEnabled` to true, so it starts the main API and MCP beside the admin listener while holding the catalog credential. Keep `servingApiEnabled: false` (or `PUBLISHER_SERVING_API_ENABLED=false`) beside `role: admin` until no rollback target predates 0.27, or roll an admin process back only to an image that reads `role`: an older image ignores `role` and defaults `servingApiEnabled` to true, so it would start the main API and MCP beside the admin listener while holding the catalog credential. Set together, the two start as admin with one deprecation warning. `adminApiEnabled` is unchanged ([configuration.md](configuration.md#process-roles)) | #2583 |

## 4. Check before you upgrade

1. **Find `servingApiEnabled`** in config files (`"servingApiEnabled"`), in the environment
   (`PUBLISHER_SERVING_API_ENABLED`) and in start commands and manifests (`--serving-api-enabled`,
   `--no-serving-api-enabled`). A `false` is read as `role: admin` and warns; move it to `role: admin`
   ([section 3](#configuration-that-is-read-differently), #2583).
2. **Find package locations that are a GitHub URL with a `?` query**, in `publisher.config.json` and in
   the publish calls of your tooling, and write the branch or tag as `…/tree/<ref>`; and find `PATCH`
   calls that send a relative `manifestLocation`, and send an absolute path or a URI
   ([section 2](#http-statuses-and-request-shapes), #2641).
