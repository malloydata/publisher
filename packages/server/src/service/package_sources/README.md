# package_sources

## Purpose

How a package **location** becomes a directory on disk. A location is the
string a configured package or a publish names: a GitHub URL, a `gs://` or
`s3://` prefix or `.zip`, an Azure Blob Storage `.zip`, a signed https `.zip`,
or a local directory or `.zip`. Fetching is the first step of making a
package's content. A publish fetches into a staging folder and then installs
it as an immutable version
([`docs/package-versions.md`](../../../../../docs/package-versions.md)). A
configured package is fetched into its place under `publisher_data/`. In
[server-domain.md](../../../../../docs/design/server-domain.md#42-seams)'s
terms this is the fetch half of the installer seam (`PackageWorkspace`,
planned). The security contract for the fetch is
[`docs/security-posture.md`, "A package location's fetch"](../../../../../docs/security-posture.md#a-package-locations-fetch).

What it does not do: own any aggregate or state, decide where a fetched tree
is placed or when (the environment store, `service/environment/` and
[`service/versions/`](../versions/README.md) do), or load what it fetched.

## Interface

The module's public files (`MODULE_PUBLIC`, lint R21) are
[`index.ts`](./index.ts) and [`https_fetch.ts`](./https_fetch.ts).

- [`index.ts`](./index.ts): `PackageSources` and its two selections,
  `forConfiguredLocation` and `fetchForPublish`, plus the scheme tests
  (`isGCSURL`, `isS3URL`, `isAzureBlobURL`, `isHttpsArchiveURL`), the GitHub
  URL helpers, the zip helpers and the shared types.
- [`https_fetch.ts`](./https_fetch.ts): the server's one guarded https
  client.

Callers:

- `service/server_root/environment_store.ts` owns the one `PackageSources`
  and calls both selections. `service/server_root/environment_ports.ts`,
  `service/environment/environment.ts`, `service/versions/version_service.ts`
  and `version_store.ts`, and `controller/package.controller.ts` import its
  types (`PackageFetched`) or `https_fetch.ts` helpers.
- `service/package/package.ts` (`github_url.ts`, `https_fetch.ts`) and
  `service/package/load/package_load_pool.ts` (`types.ts`).
- The guarded fetch reaches past packages:
  `service/materialization/run/manifest_loader.ts`,
  `service/materialization/package_materialization.ts` and
  `service/inputs/contract_location.ts` read build manifests and contracts
  through `https_fetch.ts`.
- Through R21's allowlist (`MODULE_PUBLIC_ALLOWLIST` in
  `packages/server/module_public.mjs`): `azure_blob.ts` is read by
  `inputs/contract_location.ts`, `materialization/run/manifest_loader.ts`
  and `versions/manifest_location.ts`; `https_archive_source.ts` by
  `versions/version_service.ts`; `github_url.ts` and `types.ts` by the two
  `service/package/` files above.

## Domain model

**`PackageSource`** ([`types.ts`](./types.ts)) is the one interface. Its
`fetch(location, targetDir, opts)` replaces whatever `targetDir` held with the
package's files and may answer `PackageFetched` (today only `gitRef`, the
branch or tag a GitHub `/tree/<ref>` location was cloned at, recorded on the
version). There is one implementation per scheme:

| Source                      | Scheme                             | How                                                                                                  |
| --------------------------- | ---------------------------------- | ---------------------------------------------------------------------------------------------------- |
| `GitPackageSource`          | GitHub (`github_url.ts` host rule) | shallow clone, then hoist the package subdirectory; a query in the URL is refused, userinfo stripped |
| `GcsPackageSource`          | `gs://`                            | list the folder prefix, download at most 8 objects at a time, or a `.zip`                            |
| `S3PackageSource`           | `s3://`                            | the same as GCS, over the S3 client                                                                  |
| `AzureBlobPackageSource`    | Azure Blob `.zip`                  | through `azure_blob.ts`, signed in as the server's Azure identity                                    |
| `HttpsArchivePackageSource` | https `.zip`                       | through the guarded fetch                                                                            |
| `LocalPackageSource`        | absolute or relative path          | copy a directory (links kept verbatim) or extract a `.zip` straight into the target                  |

**Failure classes.** Every transport failure goes through `asFetchFailure`
([`types.ts`](./types.ts)). It becomes `PackageFetchFailedError` (424 when the
location refused, 502 when it was unreachable), and the message names the
class and never the upstream status or body, which go to the log only. A
cancel passes as its own reason. A refusal that is already ours (413, a bad
archive, an invalid URL) passes, and so does a local disk failure (by code,
without the server's path). An empty location is refused like an object
store's 404 (`nothingAt`). Every location in a log line or error is redacted
(`redaction.ts`, `loggedLocation`).

## Architecture

**Selection** ([`index.ts`](./index.ts)). `PackageSources` holds one source
of each kind, with lazily built clients, and two selections that differ on
purpose. `forConfiguredLocation` (configured packages) resolves a relative
local path, answers what the load log and the 404 name, and returns
`undefined` for a location no source claims. `fetchForPublish` (a publish)
clones only a GitHub location, reads only an absolute path as local, and
refuses anything else with 400. A publish's caller passes a staging folder,
so a long download holds no lock; nothing here takes a lock.

**Guards.** [`https_fetch.ts`](./https_fetch.ts) is the guarded downloader. It
refuses metadata and link-local addresses on the connected address, every
redirect hop included, always checks certificates, and follows at most 5
redirects within one deadline. [`zip.ts`](./zip.ts) caps an extract at 8 GiB
and 100,000 entries, against zip bombs, and refuses an entry that escapes the
root. [`local_names.ts`](./local_names.ts) probes whether the target volume
folds case or Unicode normalization and refuses an object-store folder whose
names would collide there. Cancellation is one `AbortSignal` throughout
(`unlessAborted`, `settledOrThrow`).

**Files.**

| File                                                   | Holds                                                                                                       |
| ------------------------------------------------------ | ----------------------------------------------------------------------------------------------------------- |
| [`index.ts`](./index.ts)                               | `PackageSources`: the two selections by scheme, and the directory's public exports                          |
| [`types.ts`](./types.ts)                               | `PackageSource`, `PackageFetched`, fetch options, `asFetchFailure`, the bounded concurrent download group   |
| [`git_source.ts`](./git_source.ts)                     | `GitPackageSource`: clone, hoist, `gitRef`, the GitHub-URL checks                                           |
| [`github_url.ts`](./github_url.ts)                     | The one GitHub host rule, URL parse, `/tree/<ref>`                                                          |
| [`clone_progress.ts`](./clone_progress.ts)             | Shallow clone options, the progress line, stripping git's progress noise from errors                        |
| [`gcs_source.ts`](./gcs_source.ts)                     | `GcsPackageSource`                                                                                          |
| [`s3_source.ts`](./s3_source.ts)                       | `S3PackageSource`                                                                                           |
| [`azure_source.ts`](./azure_source.ts)                 | `AzureBlobPackageSource`                                                                                    |
| [`azure_blob.ts`](./azure_blob.ts)                     | Azure Blob location forms, the client signed in as the server's identity, blob streams                      |
| [`https_archive_source.ts`](./https_archive_source.ts) | `HttpsArchivePackageSource`                                                                                 |
| [`https_fetch.ts`](./https_fetch.ts)                   | The guarded https fetch (address guard, failure classes, `httpsGet`), and which manifest locations it reads |
| [`local_source.ts`](./local_source.ts)                 | `LocalPackageSource`, `isLocalPath`, `resolvePackageLocation`                                               |
| [`local_names.ts`](./local_names.ts)                   | The volume's name rules and the object-store name-collision check                                           |
| [`zip.ts`](./zip.ts)                                   | Bounded zip extract, download-then-unzip, the root-escape check                                             |

**Depends on** `errors.ts`, `error_code.ts`, `logger.ts`, `path_safety.ts`,
`redaction.ts`, `settings/external.ts`, `service/connections/google_credentials.ts`
and `service/connections/db_utils.ts`. It imports nothing from
`environment.ts` or any aggregate.

## Where to start reading

1. [`types.ts`](./types.ts): `PackageSource` and `asFetchFailure`.
2. [`index.ts`](./index.ts): `forConfiguredLocation` and `fetchForPublish`.
3. [`https_fetch.ts`](./https_fetch.ts), then [`git_source.ts`](./git_source.ts).
