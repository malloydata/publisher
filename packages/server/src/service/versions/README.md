# Versions

The version rules of one environment's packages: which version a request
means, publishing a version, moving `latest`, archiving, deleting, binding a
host's manifest to a version, and loading a version's compiled copy on
demand. A published version is immutable: its folder is written once and its
content hash decides whether a second publish of the same id is the same
version. In the design's words, this directory holds the version slot's
**record** (row, files, owner) and the rules over it; the slot object itself
is `service/environment/version_slot.ts`, beside this directory. See
[server-domain.md §1.5, the VersionSlot's runtime state](../../../../../docs/design/server-domain.md#15-the-versionslots-runtime-state-and-the-binding)
and [§1.4, Ownership](../../../../../docs/design/server-domain.md#14-ownership);
the user-facing contract is [`docs/package-versions.md`](../../../../../docs/package-versions.md).

## The model

**Version.** A row in the registry (`versions`), identified by
(environment row id, package, version id). The version id is the semver the
package's own `publisher.json` declares (`readManifestVersion`); a publish
takes no version of its own. Two spellings of one version meet at one slot
(its spelling key). A row carries `dir_name`, `contentHash`, `manifestPath`
(a host's build manifest), `archived`, the owner, and the package's
`latest`. The registry is the authority on which versions exist.

**Files** (`version_store.ts`, `VersionStore`). Under the environment
directory: `<pkg>/<dir>/` holds one version, never changed; `.staging/` holds
a download until it is placed; `.legacy/` holds an unversioned tree a first
versioned publish moved aside; `.staging/.placing/<pkg>/<dir>` is the marker
of a placement not yet settled (`placing`, then `committing` just before the
row's transaction), which startup reads to tell an uncommitted folder from
one that may have committed. The store knows nothing of rows or loading:
callers decide what to place, restore and clean up, and hold the locks.
`hashPackageTree` (`package_content_hash.ts`) is the content hash: sorted,
framed entries, symlinks hashed as their target, `.git` skipped.

**Owner** (`version_owner.ts`). `standalone` or `host:<id>`, stored in
`versions.owner` (`encodeOwner`/`decodeOwner`; a missing code reads from the
older `host_owned` flag). `ownerPolicy(owner)` is the one answer to every
host-or-standalone question: which binding sources a version accepts (a host's
excludes `run_store`), what a clear serves, whether auto runs build it, who
captures its contract and who reclaims. On `/api/v0` a host's bind or
instructed run adopts a standalone version as `host:legacy` (the implicit
adopt, written by `Environment.transitionOwner`); declared owners and the
other transitions are v1's and planned.

**Loaded copy** (`version_cache.ts`, `VersionCache<P>`). The compiled copies
(`Package`) keyed by (package, version), served with no lock since a
version's files never change. Loads are single-flight per version, started
from `locks.detach` under a deadline of their own, so a caller's cancel never
stops another's wait and the load holds none of its first caller's locks
(§2.3 rule 3). A generation per key, bumped by every evict, lets a load tell
it was overtaken. A copy stays until archive, delete, a failed rebind or the
memory governor (`leastRecentlyUsed`) evicts it; being superseded as `latest`
does not. `detach` keeps an evicted copy alive for a build that holds it;
`replaceIfGeneration` swaps a reload's copy beside the served one.

**Phase.** The cache moves the version slot's `VersionPhase`
(`registered` / `loading` / `serving`) through `VersionSlot.apply`, whose
`LEGAL_FROM` table names the legal moves, and keeps the not-loaded cause
`/status` reports (`load_failed`, `memory_unloaded`, `bind_failed`).
`isVersionFault` (`load_fault.ts`) decides which failures say something about
the version (a refusal, a compile error) and which may pass on their own (a
503, a transient database error, a timeout), and are not reported.

**Rules** (`version_service.ts`, `VersionService<P>`). One per environment.
`resolve` maps a request's `versionId` (absent, `""` and `latest` mean the
package's `latest`; a non-semver is a 400, `requestedVersionId`) to a row and
its loaded copy. `publish` stages, hashes, refuses a scope change
(`PACKAGE_SCOPE_CONFLICT`) and a watch-mounted package, places the folder,
commits the row, and promotes `latest` (`promoteOnPublish`). `setLatest`,
`setArchived`, `deleteVersion`, `setManifest` (a host's manifest bind, with
its binding record and contract location) and `reloadBeside` are the other
writes. Reads are answered from `records`, a per-package memo of the
registry that every write forgets. A missing folder is restored lazily from
the version's source location (`restoreIfMissing`). `rebindRow` keeps the
object when the environment's row id changes, forgetting only what it read
from the old row.

**Locks.** The rules take, through `VersionHost`: `package` (SD-L2,
`withPackageLock`) for `latest` and an unversioned read; `versionSlot`
(SD-L3) for a version's rows and copy; `versionSlotFiles` (SD-L3′) for its
folder; `packagePlacement` for a new folder's placement. The version locks
are fields of the `VersionSlot` on the package's `PackageNode`
(`versionSlotLock`), never a map here. A slot is made when first needed and
let go when no lock is held or awaited and it holds no state, so it is not
yet one object for the version's whole life as §1.2 plans. Long work runs
outside the locks where it can (§2.3 rule 3): a lazy restore fetches with no
lock and takes `versionSlotFiles` only to place (`restoreIfMissing`), and a
manifest bind prefetches and, where it may, loads ahead of `versionSlot`
(`loadBeforeBind`), re-checking the version's write count under the lock;
a bind naming a binding record or a contract location still loads under it.

**Planned, not built:** declared owners on v1's publish and `PATCH`
(SD-H3, SD-H4); `VersionHost`'s split into required ports (SD-P7); the
VersionSlot owning the binding (SD-K-D3).

## Map

| File                      | Holds                                                                                                                                              |
| ------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------- |
| `version_service.ts`      | `VersionService`: the version rules; `VersionHost` (what it needs of the environment), `VersionRegistry`, `requestedVersionId`, `promoteOnPublish` |
| `version_cache.ts`        | `VersionCache`: loaded copies, single-flight loads, evict/detach/replace, the phase moves                                                          |
| `version_store.ts`        | `VersionStore`: version folders, staging, legacy trees, placement markers; `readManifestVersion`                                                   |
| `version_owner.ts`        | `VersionOwner`, `OwnerPolicy`, `ownerPolicy`, the owner codec. Pure, imports nothing                                                               |
| `load_fault.ts`           | `isVersionFault`: which load failures `/status` reports as the version's                                                                           |
| `package_content_hash.ts` | `hashPackageTree`: the content hash a publish compares                                                                                             |

## Seams

- **Imports:** `version_slot.ts` (phase types and events), `locks`
  (`locks.detach`), `package_load_deadline.ts`, `package_manifest.ts`,
  `package_sources/` (fetching a source location), `inputs/binding_record`
  (a manifest bind's binding record), `materialization/domain/types`,
  `storage/` (the registry's types and catalog health), `config`, `errors`.
- **Imported by:** `environment.ts` (it implements `VersionHost` and composes
  everything here), `environment_store.ts` and `store_rows_missing.ts`
  (`VersionStore` and the pending-placement read at startup), `identity.ts`,
  `version_slot.ts` (`version_owner.ts` only), and, outside `service/`,
  `controller/package.controller.ts`, `controller/version.controller.ts`,
  `route_params.ts` and `legacy_package_name.ts`.
- **Rules:** import-direction rule R17 (SD-R15): `materialization/**` never
  imports `versions/**`; the serving-line rules live in
  `materialization/domain/serving_line.ts`. `version_owner.ts` stays pure, so
  the slot can import it.
