<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.26.0

0.26.0 is a breaking minor. What a process is becomes one setting (`role`, which replaces
`servingApiEnabled`, now deprecated), and a few requests and operations answer differently. This guide
lists every change by who has to act:

1. [API clients and hosts](#1-api-clients-and-hosts): requests that are now refused, and how a location is recorded.
2. [Operators](#2-operators): configuration that is read differently.
3. [Check before you upgrade](#3-check-before-you-upgrade): find what changes first.

Each row cites the pull request that made the change. The release notes on the
[GitHub Release](https://github.com/malloydata/publisher/releases) carry the full note for each.

## What 0.26.0 includes

Every change below has merged to `main` and ships in 0.26.0. This guide is filled in as changes
merge, so a section with no rows is not yet a statement that nothing changed there. Each row cites
the pull request that made it: #2583.

## 1. API clients and hosts

### HTTP statuses and request shapes

| Request | 0.25.x | 0.26.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| A package `location`, on a publish or in a configured package, that is a GitHub location with a `?` query (`https://github.com/<owner>/<repo>/tree/<ref>?…`, with no directory after the ref) | Not refused: the `?` and what follows stayed in the ref, repository or package name, so `…/tree/<ref>?…` named a ref no repository has and was cloned at the default branch with a warning (a publish answered 2xx); with a directory after the ref the publish already failed, as the package path did not exist | A publish answers `400`, `A GitHub package location takes no query`; a configured package fails to load, and only that package does. Name a branch or tag as `…/tree/<ref>`, never in a query | Write the ref in the path | #2583 |
| A `PATCH` of an unversioned package whose `manifestLocation` is a relative path | Bound when the path named a file under the server's working directory (it was read against it); otherwise refused as a manifest that does not bind. A `file:/abs` form was already refused | `400`: it must be a `gs://`, `s3://`, `https://` or `file://` URI or an absolute path, as on a version's routes | Give an absolute path | #2583 |
| An admin table `PUT` or load into an extract's generation table or its `<address>__head` table, where the server does not know the table is a build's: an admin-only process (`role: admin`), an environment that failed to load, or a write that arrives while environments load | Accepted: the write replaced the table, and the package then served what the caller wrote | `409 TABLE_OWNED_ELSEWHERE`: an extract build now marks the generation table it writes, and the head table it claims, with the package's ownership mark. A build also fails, not retryable, when the address's head table no longer holds its one row | Stop writing an extract's tables from outside its build: change the source and run the extract. A table an earlier release built carries no mark until a build of its address writes one (a head table at any build, a generation table at its next incremental generation), so until then the write is still accepted | #2583 |

### Response fields

| Response | 0.25.x | 0.26.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| A `404` for an environment or a package the server does not serve, on every route and in the MCP tools' error answers; a `400` from `PUT …/versions/{version}/manifest` for a malformed request | No `reason` on the `404`; `VERSION_NOT_FOUND` on a version route (and `PUT …/latest`) for a package held nowhere | `reason` is `ENVIRONMENT_NOT_FOUND` or `PACKAGE_NOT_FOUND`, and a version route or `PUT …/latest` names a package held nowhere `PACKAGE_NOT_FOUND`, not `VERSION_NOT_FOUND` (that stays for a package that exists without the version); `PACKAGE_NOT_FOUND` means only that the environment does not hold the package, and a publish whose `gs://`, `s3://` or https `.zip` location cannot be fetched answers `PACKAGE_FETCH_FAILED` (next row); `PUT …/versions/{version}/manifest` answers each of the three not-found reasons (the third is `VERSION_NOT_FOUND`) and still answers `MANIFEST_UNAVAILABLE`, never `404`, when the manifest cannot be fetched. The same route's `400` for a malformed body, `manifestLocation` or `contractLocation` now carries `reason: INVALID_REQUEST` (a version id that is not a version keeps `VERSION_ID_INVALID`). Status codes and messages are unchanged | A client that reads `VERSION_NOT_FOUND` from a version route as "the package is held" also handles `PACKAGE_NOT_FOUND`; one that does not branch on `reason` needs no change | #2583 |
| A publish or a configured package whose `gs://`, `s3://` or https `.zip` location cannot be fetched or extracted | An empty `gs://` or `s3://` prefix answered `404 ENVIRONMENT_NOT_FOUND`; a failed object-store call answered a 500 carrying no reason; an archive that is no zip, is corrupt or holds a symbolic link answered a 400 or 500 with no reason; no bound on what an archive expands to | `424 PACKAGE_FETCH_FAILED` when the location says no (an empty prefix, a 4xx but 408 and 429, a 400 for an expired signed URL, a refused redirect or address, an unresolvable host, a path of this server that holds nothing), `502 PACKAGE_FETCH_FAILED` when it could not be reached (a 408, a 429, a 5xx, a reset, a timeout, a TLS error), and `400 PACKAGE_ARCHIVE_INVALID` for what is served that is no package this server loads (an archive it will not extract, or a tree with no `publisher.json`, which answered `PACKAGE_NOT_FOUND`); a location the URL parser rejects answers `400 INVALID_REQUEST`; an archive that expands past 8 GiB or 100,000 entries answers `413`, with no reason. The messages name the class and no upstream status, errno or server path. A manifest bind keeps its statuses: `400 MANIFEST_UNAVAILABLE` when the location says no, `503` when it cannot be reached | A host re-signs the location and sends again on a `424`, sends again on a `502`, and treats a `400` or `413` as final; a client that branched on `PACKAGE_NOT_FOUND` or a 5xx for a failed download branches on `PACKAGE_FETCH_FAILED` | #2583 |

### Locations a package is installed or bound from

| Location | 0.25.x | 0.26.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| `location` of a package published from an `https://` URL (a signed `.zip`), and a `manifestLocation` bound to an `https://` URL | No such package: a non-GitHub `https://` location was not installable, and a version's routes refused an `https://` `manifestLocation` | Installed and bound, and stored, logged, traced and answered without userinfo, query and fragment, since a signed URL's query is a credential | A client that stored or compared the raw URL compares it with those parts stripped, and cannot re-fetch from the recorded location: publish again. A `PATCH` that echoes the redacted `location` is accepted. A versioned `PATCH` echoing the bound `manifestLocation` rebinds nothing, but an unversioned one binds that bare URL, which a host that needs the signature refuses: send the signed URL. `contractLocation` still takes no `https://` URL. The server keeps the manifest a signed request read in a folder of its own beside the version, so a memory unload, a reload and a restart bind from it, and deleting the version deletes it. Version rows an earlier release stored keep the `sourceLocation` they recorded, userinfo included: a restore of one reads that text as it was written, and an earlier GitHub location with a `?` query now refuses to restore, as a publish of it refuses | #2583 |

## 2. Operators

### Configuration that is read differently

| Configured | 0.25.x | 0.26.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| `servingApiEnabled`, as a config key, `PUBLISHER_SERVING_API_ENABLED` or `--serving-api-enabled` / `--no-serving-api-enabled` | Read: `false` ran only the admin API, `true` was the default | Deprecated, still read. `false` is read as `role: admin` (the name that wins, a flag over a variable over the file, when several are set) and warns naming `role`, so no process quietly starts serving that was meant to be admin-only; `true` warns and is ignored. Beside a `role` it disagrees with (`false` with `serve` or `build`, `true` with `admin`) it fails startup (`PUBLISHER_INIT_FAILED`), naming both. | Move to `role`: replace `servingApiEnabled: false` with `role: admin` (`PUBLISHER_ROLE=admin`, `--role admin`). Delete `servingApiEnabled: true`, which the example `publisher.config.json` carried: the default role is `serve`. A later release stops reading the old name. The others warn as ignored. A build host rolled back to an image older than `role` does not read `PUBLISHER_ROLE` and serves every route: roll back only to an image that reads it. `adminApiEnabled` is unchanged ([configuration.md](configuration.md#process-roles)) | #2583 |

## 3. Check before you upgrade

1. **Find `servingApiEnabled`** in config files (`"servingApiEnabled"`), in the environment
   (`PUBLISHER_SERVING_API_ENABLED`) and in start commands and manifests (`--serving-api-enabled`,
   `--no-serving-api-enabled`). A `false` is read as `role: admin` and warns; move it to `role: admin`
   ([section 2](#configuration-that-is-read-differently)).
2. **Find package locations that are a GitHub URL with a `?` query**, in `publisher.config.json` and in
   the publish calls of your tooling, and write the branch or tag as `…/tree/<ref>`; and find `PATCH`
   calls that send a relative `manifestLocation`, and send an absolute path or a URI
   ([section 1](#http-statuses-and-request-shapes)).
