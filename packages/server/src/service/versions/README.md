# versions

## Purpose

The version rules of one environment's packages: which version a request
means, publishing a version, moving `latest`, archiving, deleting, binding a
host's manifest to a version, and loading a version's compiled copy on
demand. A published version is immutable: its folder is written once and its
content hash decides whether a second publish of the same id is the same
version. The user-facing contract is
[`docs/package-versions.md`](../../../../../docs/package-versions.md).

In the design's words, this directory holds the version slot's **record**
(row, files, owner) and the rules over it. What it does not hold:

- The slot object itself and its locks: `VersionSlot` in
  [`service/environment/version_slot.ts`](../environment/version_slot.ts).
  See [server-domain.md §1.5](../../../../../docs/design/server-domain.md#15-the-versionslots-runtime-state-and-the-binding)
  and [§1.4, Ownership](../../../../../docs/design/server-domain.md#14-ownership).
- Compiling a copy: `Package`, in [`service/package/`](../package/README.md).
- Fetching a source location: [`service/package_sources/`](../package_sources/README.md).
- Whether a stored table still serves a version's source: materialization
  ([`docs/design/bindings.md`](../../../../../docs/design/bindings.md)).
- Materialization rules: the serving-line rules are
  `materialization/domain/serving_line.ts`, the run history
  `materialization/run/`.

## Interface

**Public files:** `version_service.ts`.

The module's one public file (`MODULE_PUBLIC`, lint R21) is
[`version_service.ts`](./version_service.ts): `VersionService`, `VersionHost`
(what it needs of the environment), `VersionRegistry`, `requestedVersionId`,
`promoteOnPublish`, `LATEST_VERSION_ALIAS`. Other files are read from outside
through R21's allowlist:

- `service/environment/environment.ts` implements `VersionHost` and composes
  everything here; it also reads `version_store.ts`, `version_cache.ts`,
  `load_fault.ts` and `version_file_hashes.ts`.
- `service/server_root/environment_store.ts` and `store_rows_missing.ts` read
  `VersionStore` and the pending-placement read at startup.
- `service/environment/version_slot.ts` reads `version_owner.ts` only.
- `service/package/package.ts` and `stored_address_files.ts`,
  `service/package/load/protocol.ts` and `service/inputs/contract.ts` read
  the file manifest (`VersionFiles`, `selectFiles`, `droppedEntryWarnings`).
- `service/core/identity.ts`, `controller/package.controller.ts`,
  `controller/version.controller.ts` (which also read
  `manifest_location.ts`), `routes/route_params.ts` and
  `routes/legacy_package_name.ts` read `version_service.ts`.

## Domain model

**Version.** A row in the registry (`versions`), identified by (environment
row id, package, version id). The version id is the semver the package's own
`publisher.json` declares (`readManifestVersion`); a publish takes no version
of its own. Two spellings of one version meet at one slot (its spelling key).
A row carries `dir_name`, `contentHash`, `manifestPath` (a host's build
manifest), `archived`, the owner, and the package's `latest`. The registry is
the authority on which versions exist.

**Files** ([`version_store.ts`](./version_store.ts), `VersionStore`). Under
the environment directory: `<pkg>/<dir>/` holds one version, never changed;
`.staging/` holds a download until it is placed; `.legacy/` holds an
unversioned tree a first versioned publish moved aside;
`.staging/.placing/<pkg>/<dir>` is the marker of a placement not yet settled
(`placing`, then `committing` just before the row's transaction), which
startup reads to tell an uncommitted folder from one that may have
committed. The store knows nothing of rows or loading: callers decide what to
place, restore and clean up, and hold the locks.

**Content** ([`package_content_hash.ts`](./package_content_hash.ts),
[`normalize_package_tree.ts`](./normalize_package_tree.ts),
[`version_file_hashes.ts`](./version_file_hashes.ts)). `hashPackageTree` is
the content hash: sorted, framed entries, symlinks hashed as their target
text, `.git` skipped. After the hash, `normalizePackageTree` makes a staged
tree plain: a link inside the package becomes a copy of its target; a link
out, a dangling link, a loop and any special file are removed; the copies are
bounded. The version's file manifest (`VersionFiles`) is computed in the same
read as the hash and kept with the version, so no load reads the files again.

**Owner** ([`version_owner.ts`](./version_owner.ts)). `standalone` or
`host:<id>`, stored in `versions.owner` (`encodeOwner`/`decodeOwner`; a
missing code reads `standalone`, and `host_owned` is written but not read). `ownerPolicy(owner)` is
the one answer to every host-or-standalone question: which binding sources a
version accepts (a host's excludes `run_store`), what a clear serves, whether
auto runs build it, who captures its contract and who reclaims. On `/api/v0`
a host's bind or instructed run adopts a standalone version as `host:legacy`
(the implicit adopt, written by `Environment.transitionOwner`); declared
owners and the other transitions are v1's and planned.

**Manifest location** ([`manifest_location.ts`](./manifest_location.ts)).
Whether a `manifestLocation` names a build manifest this server can read
(gs://, s3://, https://, file://, an absolute path), and the request a
version's manifest is read with.

**Loaded copy** ([`version_cache.ts`](./version_cache.ts), `VersionCache<P>`).
The compiled copies (`Package`) keyed by (package, version), served with no
lock since a version's files never change. Loads are single-flight per
version, started from `locks.detach` under a deadline of their own, so a
caller's cancel never stops another's wait and the load holds none of its
first caller's locks (§2.3 rule 3). A generation per key, bumped by every
evict, lets a load tell it was overtaken. A copy stays until archive, delete,
a failed rebind or the memory governor (`leastRecentlyUsed`) evicts it; being
superseded as `latest` does not. `detach` keeps an evicted copy alive for a
build that holds it; `replaceIfGeneration` swaps a reload's copy beside the
served one.

**Phase.** The cache moves the version slot's `VersionPhase` (`registered` /
`loading` / `serving`) through `VersionSlot.apply`, whose `LEGAL_FROM` table
names the legal moves, and keeps the not-loaded cause `/status` reports
(`load_failed`, `memory_unloaded`, `bind_failed`). `isVersionFault`
([`load_fault.ts`](./load_fault.ts)) decides which failures say something
about the version (a refusal, a compile error) and which may pass on their
own (a 503, a transient database error, a timeout), and are not reported.

## Architecture

**Rules** ([`version_service.ts`](./version_service.ts), `VersionService<P>`).
One per environment. `resolve` maps a request's `versionId` (absent, `""` and
`latest` mean the package's `latest`; a non-semver is a 400,
`requestedVersionId`) to a row and its loaded copy. `publish` stages, hashes,
refuses a scope change (`PACKAGE_SCOPE_CONFLICT`) and a watch-mounted
package, places the folder, commits the row, and promotes `latest`
(`promoteOnPublish`). `setLatest`, `setArchived`, `deleteVersion`,
`setManifest` (a host's manifest bind, with its binding record and contract
location) and `reloadBeside` are the other writes. Reads are answered from
`records`, a per-package memo of the registry that every write forgets. A
missing folder is restored lazily from the version's source location
(`restoreIfMissing`). `rebindRow` keeps the object when the environment's row
id changes, forgetting only what it read from the old row.

**Locks.** The rules take, through `VersionHost`: `package` (SD-L2,
`withPackageLock`) for `latest` and an unversioned read; `versionSlot`
(SD-L3) for a version's rows and copy; `versionSlotFiles` (SD-L3′) for its
folder; `packagePlacement` for a new folder's placement. The version locks
are fields of the `VersionSlot` on the package's `PackageNode`, never a map
here. A slot is made when first needed and let go when no lock is held or
awaited and it holds no state, so it is not yet one object for the version's
whole life as §1.2 plans. Long work runs outside the locks where it can
(§2.3 rule 3): a lazy restore fetches with no lock and takes
`versionSlotFiles` only to place (`restoreIfMissing`), and a manifest bind
prefetches and, where it may, loads ahead of `versionSlot`
(`loadBeforeBind`), re-checking the version's write count under the lock; a
bind naming a binding record or a contract location still loads under it.

**Persistence.** Version rows through `storage/` (`DatabaseInterface`); the
version folders and placement markers on disk.

**Imports:** `environment/version_slot.ts` (phase types and events), `locks`
(`locks.detach`), `core/` (`package_load_deadline.ts`, `package_manifest.ts`,
`durable_file.ts`, `simulation.ts`), `package_sources/` (fetching a source
location), `inputs/binding_record`, `materialization` and
`materialization/domain/types`, `extracts/glob_re`, `address/digest`,
`storage/` (the registry's types and catalog health), `config`, `errors`.

**Rules:** import-direction rule R17 (SD-R15): `materialization/**` never
imports `versions/**`. `version_owner.ts` stays pure, so the slot can import
it.

**Planned, not built:** declared owners on v1's publish and `PATCH`
(SD-H3, SD-H4); `VersionHost`'s split into required ports (SD-P7); the
VersionSlot owning the binding (SD-K-D3).

## Where to start reading

1. [`version_service.ts`](./version_service.ts): `VersionHost`, then
   `resolve` and `publish`.
2. [`version_cache.ts`](./version_cache.ts).
3. [`version_store.ts`](./version_store.ts).
4. [`version_owner.ts`](./version_owner.ts).
