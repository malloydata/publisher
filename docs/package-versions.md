<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Package versions

A package published from a location is a series of immutable versions, each numbered by the `version` in its own `publisher.json`. Every published version keeps serving the content it was published with until it is deleted; a deleted version's id can be published again, with other content (see [Delete a version](#delete-a-version)). A request names the version it wants with `versionId`, and a request that names none is served from the package's `latest`. Publishing a version, moving `latest` back to roll back, and archiving a version nobody uses any more are all API calls. None of them edits a version's files.

A package registered from a directory without a location, or installed by an earlier release with versioning turned off, has no versions. It keeps serving as the single slot it has always been, and a reload of one installed from a location still fetches that location again, but it no longer takes new content from a new location in place: a `PATCH …/packages/{pkg}` naming a `location` it was not installed from answers 409 with `reason` `PACKAGE_NOT_VERSIONED`. Publish that location as a version instead (see [Publish a version](#publish-a-version)); the first publish replaces the unversioned package. Nothing else on this page applies to it.

A package in `publisher.config.json` is published from its location as the version its `publisher.json` declares, exactly as `POST …/packages` with that location publishes it. The config is read on the server's first start and on every `--init`, so that is when it is published; a later start restores what was published. A configured package whose `publisher.json` declares no version, or that a publish would refuse, fails to load (its error is in `/status`), and the others still load. A local one is published again on its next read, compile or materialization run, so a failure that clears on its own (a warehouse table created after boot, a fixed model file) recovers without a restart: requests that arrive together share one attempt, a failed attempt waits 2 seconds before the next, doubling up to a minute (a request in between answers the last error), and a change to the package's model files or `publisher.json` retries at once. Only a request for the default version retries. A remote one is fetched at boot only, so its reads answer that boot error until the next `--init`, unless the publish failed on a transient database error (the database out of sessions, say): then it is published again in the background from the copy boot fetched, within the same five-minute window a first load gets (see [connections.md](connections.md), on transient errors), and after that on its next read, as a local one is, never fetching the location again. A retry that fails for another reason refuses it until the next `--init`. Under `explicit` promotion a configured package's publish does not move `latest` either, so the server starts with no `latest` for it: a request that names no version answers 404 until `PUT …/latest`. A watched environment (`--watch-env`) loads its packages in place, with no versions.

## Versions are always on

A publish from a location always publishes a version: there is no setting that turns versioning off. `PUBLISHER_PACKAGE_VERSIONING`, the transition setting earlier releases read ([#1381](https://github.com/malloydata/publisher/issues/1381)), was removed; a server that still sets it, in its environment or as `packageVersioning` in `publisher.config.json`, starts and logs a warning that it is ignored, and `GET /api/v0/status` no longer reports `packageVersioning`. Give every package's `publisher.json` a semantic `version`, and bump it for every release.

A package an earlier release installed in place with versioning off keeps serving as the unversioned slot it was. Its first publish from a location publishes a version (see below), which is now the only way to give it new content from a location: a `PATCH` naming a new `location` is refused (409 `PACKAGE_NOT_VERSIONED`). To start it over, delete the package and publish it again.

## Publish a version

`POST /api/v0/environments/{env}/packages` with a `location` publishes the version the package's `publisher.json` declares. The request takes no version: the version is that field, the way `npm publish` reads `package.json`, so bumping it is the release.

```bash
curl -s -X POST http://localhost:4000/api/v0/environments/examples/packages \
  -H 'content-type: application/json' \
  -d '{"name": "sales", "location": "/srv/packages/sales"}'
```

| What you publish                                                                         | Answer                                                                                                                                                                                         |
| ---------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| A new version                                                                            | 200. It is recorded, loaded and checked like any publish. A version that fails the checks is refused with 400, and the versions already published keep serving. The load is strict: a model that does not compile refuses it (424, every such file a `findings` entry). See [Refused parts](#refused-parts). |
| A version already published, with the same content                                       | 200, and nothing is written: `latest` stays where it is. Placing a version onto a server that already holds it is safe to retry. A `manifestLocation` on that request binds the version to it. |
| A version already published, with different content                                      | 409 `VERSION_CONFLICT`. Bump the version.                                                                                                                                                      |
| A version that differs from a published one only by letter case                          | 409 `VERSION_CONFLICT`: a case-insensitive filesystem cannot keep the two apart.                                                                                                               |
| A version that differs from a published one only by leading zeros (`01.0.0` and `1.0.0`) | 409 `VERSION_CONFLICT`: the two compare equal, so they are one version written two ways.                                                                                                       |
| No `version`                                                                             | 400 `MANIFEST_VERSION_MISSING`. Nothing is written.                                                                                                                                            |
| A `version` that is not a semantic version                                               | 400 `MANIFEST_VERSION_INVALID`. Nothing is written.                                                                                                                                            |
| An archived version, again                                                               | 410 `VERSION_ARCHIVED`. Unarchive it instead.                                                                                                                                                  |
| Into a package watch mode mounts in place                                                | 400. A watch mount is your source directory, which is never immutable.                                                                                                                         |
| A `manifestLocation` that is a relative path, or another scheme                          | 400. A `gs://` or `s3://` URI, a `file://` URL and an absolute path (a mounted volume) are read.                                                                                               |

"The same content" is a hash of the package tree: every file's path and bytes, and every symlink's target text, with `.git` skipped.

A version is a semantic version: `1.2.0`, `1.2.0-rc.1` and `1.2.0+build.7` are all valid, and so is `01.2.0`, since numeric identifiers may carry leading zeros (strict SemVer 2.0 refuses them; this pattern matches what systems publishing to Publisher commonly validate with). On disk it lives at `publisher_data/<env>/<package>/<version>/`, with `+` written as `_`. The publish downloads into a staging folder, places the tree, compiles and checks it there, and records it in one database transaction; a failure removes what it placed.

The first versioned publish of a package that had an unversioned tree (one an earlier release installed while versioning was off, say) moves that tree aside, and puts it back if the publish fails. After that the package is versioned: a model or report write, registering a directory under its name, and installing over it answer 409 `PACKAGE_IS_VERSIONED`, and `?reload=true` (or the MCP `reload_package` tool) never takes new content: a version's files never change. A reload of a version with [refused parts](#refused-parts) re-checks them against its databases, so what it serves can change; a reload of one with none returns it unchanged.

## Which version a request gets

Every route that reaches into a package takes `versionId`: the package itself, models, queries, compile, reports, databases, data apps, events, the package's own connections, static files, materializations, and its skills and workflows. A workflow's `source` pin carries the `versionId` it was read from, so the same definition can be fetched again after `latest` moves. An omitted or empty `versionId`, or `versionId=latest`, means `latest`; empty is what a proxy forwarding a page's query string may send. A named version is always that version, whatever `latest` is. Which version a request gets is decided from the package's registry rows, which the server reads once and keeps in memory; every publish, `latest` move, archive, unarchive, manifest binding and description change drops the kept copy, so the next request reads them again. A request costs no registry read.

| Request                                                       | Answer                                                                                   |
| ------------------------------------------------------------- | ---------------------------------------------------------------------------------------- |
| A published version                                           | That version.                                                                            |
| Nothing, an empty value, or `latest`                          | `latest`.                                                                                |
| A value that is not a semantic version                        | 400 `VERSION_ID_INVALID`.                                                                |
| A version the package does not have                           | 404 `VERSION_NOT_FOUND`.                                                                 |
| An archived version                                           | 410 `VERSION_ARCHIVED`.                                                                  |
| A versioned package with no `latest` yet, naming nothing      | 404 `VERSION_NOT_FOUND`.                                                                 |
| Any version, of a package with no versions                    | 404 `VERSION_NOT_FOUND`. Its one tree never answers as if it were the version asked for. |
| A version whose files are missing and cannot be fetched again | 424. When its location now holds other content, 424 until it is published again.          |

A query takes `versionId` in its body; one in the URL's query string is read too, and when both name a version they must agree (400 `VERSION_ID_INVALID` otherwise). Build metadata must be percent-encoded in a URL: `1.2.0+build.5` is sent as `1.2.0%2Bbuild.5`, since a bare `+` decodes to a space. The SDK does this for you.

The package resource says which version answered: `versionId` is the version described, and `latestVersion` is the package's `latest`. A package listing names every package once, as its `latest`, and refuses a `versionId` other than empty or `latest` with 400.

`GET /api/v0/status` lists every version each package holds, loaded or not, each with its `versionId`, `archiveStatus` and whether it is loaded, so a reconcile never mistakes a version that is not in memory for one that is missing. A publish counts as a load from its download until it settles, so each of the package's entries reports `loading` meanwhile, and `GET /api/v0/status?includeLoading=true` lists a version new to the package as its own `loading` entry once its tree has named it. It also reports `versionPromotion`.

`GET …/packages/{pkg}/versions` lists the versions, highest first, each with its `latest` flag, `archiveStatus`, content hash, location, description, manifest binding and the times it was promoted to and demoted from `latest`. `GET …/versions/{version}` reads one.

### Static files and data apps

A data app's page is opened at `…/packages/{pkg}/index.html?versionId=1.2.0`, and its links carry the version the list was read from. The bundled runtime pins the page's queries to that version.

Only the URL pins a version. The page's own relative requests (`./app.js`, a stylesheet's `url()`) carry no query string, so they are served from `latest`. A page that must stay on one version end to end puts `?versionId=` on those URLs itself.

A `versionId` on a static file pins only a version the package has; anything else serves `latest` rather than 404. A proxy that resolves versions itself may forward a page's query string unchanged, with a `versionId` of its own, and refusing it would break every page it serves. A pinned version that is archived answers 410.

### A version named in the package name (transition)

An orchestrator that predates versions names a version by a combined package name, `<package>___<version>`, and sends no `versionId`. Such a request is read as `<package>` at `<version>`, so an orchestrator still running while it and its servers roll one after the other keeps working. The split is at the last `___`, and only when what follows is a semantic version; a request that also names a version must name the same one, or `latest`, or nothing. A data-app static file takes its version from the name whatever `versionId` a forwarded query string carries, since a proxy may pass a page's query string on unchanged.

| Combined-name request                                | Read as                                                                                                                                                                                                                                      |
| ---------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Any read, query, build or static file                | The same route for `<package>` at `<version>`.                                                                                                                                                                                               |
| `POST …/packages` with `name: <package>___<version>` | A publish of `<package>`; the version still comes from its publisher.json.                                                                                                                                                                   |
| `DELETE …/packages/<package>___<version>`            | `DELETE …/packages/<package>/versions/<version>`: that version only.                                                                                                                                                                         |
| `PATCH …/packages/<package>___<version>`             | `PUT …/packages/<package>/versions/<version>/manifest`, reading only `manifestLocation` from the old package-update body: it must be present (a string binds, `null` clears), any other field is ignored, and a body without it answers 400. |

The legacy `/projects/{project}/packages/...` aliases read it the same way; their `DELETE` and `PATCH` reach the version routes under `/environments/{project}`. Each one logs a warning, once per name. This reading will be removed once callers name `versionId`.

It is meant for `explicit` promotion, where no version is `latest`. A combined-name request inherits the version routes' refusals, so under `on-publish` promotion, where combined-name publishes of one package share it and its highest version is `latest`, a combined-name `DELETE` of that version is refused with 409 `VERSION_IS_LATEST` while an older one remains.

A combined-name publish is listed in `/status` and the package listing in its plain shape, `{name: <package>, versionId: <version>}`. A caller that matches packages on the combined name alone reads such a package as unknown, so move it to that shape.

A server that already published combined names as package names holds them as packages literally named `<package>___<version>`, which these requests no longer reach. Publish them again.

## Latest

`latest` is a single pointer per package, moved by compare-and-swap. A version that stops being `latest` stays loaded. Archiving it or deleting the package unloads it, and so does a rebind after a build that it cannot take (see [Materializations](#materializations)): it then loads again from the store on its next read.

`versionPromotion` decides what a publish does to it. It is set in `publisher.config.json`, or with `PUBLISHER_VERSION_PROMOTION`, which wins; a value other than these two fails startup.

- **`on-publish` (the default).** A publish moves `latest` to the new version unless a higher version already is `latest`. A version that differs from `latest` only by build metadata (`1.2.0+b2` after `1.2.0+b1`) takes it, because it is the later build. A re-publish of identical content is a placement and leaves `latest` where it is, so a retried publish never undoes a rollback; it sets `latest` only for a package that has none.
- **`explicit`.** A publish never moves `latest`. A version is servable by name as soon as it is published, and a request that names none gets 404 until something sets `latest`. This is the mode for an orchestrator that decides when a version is ready.

`PUT …/packages/{pkg}/latest` with `{"version": "1.1.0"}` sets it, in either mode. The version must exist (404) and must not be archived (410), and it is loaded before the pointer moves, so a version that cannot load never becomes `latest`. Pointing `latest` at an earlier version is a rollback; under `on-publish`, the next publish of a higher version moves it forward again.

**`latest` belongs to each server.** The pointer, and so a rollback, is recorded in that server's `publisher.db`. A server that receives `1.0.0` and then `2.0.0` for the first time records both as new versions and, under `on-publish`, moves to `2.0.0`, whatever the other servers were rolled back to. Across several servers, let the orchestrator own `latest`: run them under `explicit`, or reissue `PUT …/latest` after placing versions on a new server.

## Bind a version to a build manifest

`PUT …/versions/{version}/manifest` with `{"manifestLocation": "gs://…/manifest.json"}` binds that one version's persist references to an externally computed build manifest, and `null` clears the binding so the version serves live. Leaving the field out, an empty body `{}`, clears it too: a PUT replaces the binding, and many generated clients drop a null field from the JSON they send, so `{}` is how they say null. `manifestLocation` is the body's only field, so any other field (a typo such as `manifestUri`) answers 400 naming it rather than clearing anything. Because a missing field clears, a client that drops a field it meant to send (a `manifestLocation` left `undefined`, which serializes to nothing) clears the binding rather than failing; check the value before sending. The body must be sent as `application/json`: any other content type answers 400, since its body would otherwise read as `{}` and clear. The deprecated `PATCH …/packages/<pkg>___<version>` reaches this route too, with the old package-update body: it reads only `manifestLocation` from that body, which must be present, string or null, and ignores the other fields. The location is what the manifest loader reads: a `gs://` or `s3://` URI, a `file://` URL, or an absolute path on a mounted volume. A relative path answers 400, since it would resolve against the server's working directory. The binding is recorded with the version and survives an unload or a restart. An archived version is refused before anything is written. A manifest that cannot be fetched or bound is refused with the cause in the message: 400 with `reason` `MANIFEST_NOT_FOUND` when nothing is at the location (no such file, or an object store's no such object or bucket), 422 with `reason` `MANIFEST_INVALID` when what is there does not parse, is not a JSON object, or has an `entries` that is not an object, 503 with `reason` `MANIFEST_BIND_FAILED` when it failed on a transient database error (the database had no session to read the tables it binds, say), which sending it again may clear, and 500 with `reason` `MANIFEST_BIND_FAILED` otherwise (a timeout, a network failure, credentials the store refused, or a bind that threw). The first two are the caller's to fix and fail the same way until the location or the file changes. Whichever it is, nothing of it is applied: the version keeps its previous `manifestLocation` and serves what it served before, the manifest it had bound or, with none, live (or what this server's own runs built for it, for a version no host has bound). A publish that names a `manifestLocation` still reports a failed bind as `manifestBindingStatus` `bind_failed` instead.

A version a host has bound or built is the host's from then on: a manifest it named, by this route or by a publish, has bound (a manifest whose fetch fails marks nothing), or a run it instructed (`buildInstructions`) has run, even one whose commit failed. The version's record says so, and keeps saying so across an unload and a restart; nothing clears it. Clearing such a version's binding serves it live at once, and never the tables this server's own runs built for it: a host that clears a binding is saying "stop serving stored tables", usually just before it drops them. A reload or a restart keeps it live until the host binds a manifest again. Its status reads as a version with nothing bound (`manifestBindingStatus` `unbound`, `manifestEntryCount` 0, `boundManifestUri` null), and a local run of it without `buildInstructions` answers 409, since nothing it built would be served. A version no host has bound, which a standalone server or one orchestrating its own runs publishes, serves what its own runs built for it when its binding is cleared, and live when they built nothing, as it does when it loads. A server upgrading from a release before this rule marks a stored version as the host's when it names a manifest or has a run with `buildInstructions` recorded on this server; any other version keeps binding its own store until a host binds it. The response is the version's package resource; the outcome is in `manifestBindingStatus` and `boundManifestUri` on the version's entry in `GET /api/v0/status` (an older server, and this one while `PUBLISHER_PACKAGE_INLINE_FIELDS` is `on`, also carries them on the response).

### Confirm that a bind landed

The location alone does not say which manifest is bound: a host that writes every build of a version to one location, rewriting it in place, sees the same `boundManifestUri` for two builds. Each binding therefore also reports `boundManifestDigest`, the sha256 (lowercase hex) of the manifest bytes this server fetched and bound, null whenever `boundManifestUri` is. It is on the version's entry in `GET /api/v0/status`, on `GET …/packages/{pkg}/status`, and on the package resource while `PUBLISHER_PACKAGE_INLINE_FIELDS` is on.

To confirm a bind whose response it did not get (a timed-out `PUT …/manifest`, say), a host checks both:

- `manifestBindingStatus` is `bound`, and
- `boundManifestDigest` equals the sha256 of the bytes it wrote.

Either alone can mislead. The binding is reported only once queries serve from it. A refused bind keeps reporting the binding from before it, and the package reads `loading` until that bind and its undo have settled. That undo restores the manifest the version had bound from what it kept in memory, never by fetching the location again, which may hold the refused build by then. So a refused bind never reads as `bound` with the new bytes' digest. When nothing is in memory to restore from (a version that was not loaded when the PUT arrived, which loads to apply it, or a copy that never bound that manifest itself), the undo does not fetch the location either: the version serves what this server's own runs built for it, or live, and reports `manifestBindingStatus` `bind_failed`, so naming the manifest again binds it.

The digest covers the object's bytes as stored, a leading byte-order mark included. That assumes the object has no `Content-Encoding`: GCS decompresses an object stored with `Content-Encoding: gzip` as it downloads it, so for one the digest covers the decompressed bytes. A manifest whose bytes are not UTF-8 is refused (`MANIFEST_INVALID`) rather than bound under a digest the host could not match. A rebind of a manifest whose entries did not change (a new `builtAt`, say) skips the work but still moves the digest to the new bytes.

### The deprecated PATCH, on a versioned package

`PATCH …/packages/{pkg}` is deprecated, and kept working so that callers which predate versions do not break. Every response carries `Deprecation: true` and a `Link` here, every request is counted in `publisher_deprecated_usage_total` (`feature` `package_patch`), and the server logs a warning, once per package per run, naming the route that replaces it. A caller should move to `PUT …/versions/{version}/manifest` to rebind a version, and publish a new version to change content. On a versioned package it keeps working for the changes that are not content, for clients that rebind through it:

- A `manifestLocation` URI binds the package's `latest` version, as `PUT …/versions/{latest}/manifest` would, and is refused the same way (400 `MANIFEST_NOT_FOUND`, 422 `MANIFEST_INVALID`, or 503 or 500 `MANIFEST_BIND_FAILED`) when it cannot be fetched or bound. A null or empty one is unset, like any other field sent back unset, so it leaves the binding as it is; to serve `latest` live, clear its binding with `PUT …/versions/{latest}/manifest`.
- `description` sets the package's own description. It reads back on the package and in listings; with none set, a package reads as its `latest` version's description, and a description that only echoes what the package reads as now sets nothing. A package that was unversioned gives up the description its old tree had at its first versioned publish. Each version keeps its own.

Clients send whole objects, so a body that echoes the package back is accepted: read-only fields are ignored, a field sent as null or left out is unset, and a field that carries what `latest` has now is not a change. An object is compared on the fields it names, so a client generated from an older spec is not refused for leaving one out. At the top level an empty list counts as unset, since generated clients send one for every list they were never given; an empty object, or an emptied field inside one, means empty and echoes only a field `latest` has nothing in. A field that would change `latest`'s content is refused with 409 `PACKAGE_IS_VERSIONED`: publish a new version instead.

## Archive and unarchive

`PATCH …/versions/{version}` with `{"archiveStatus": "archive"}` takes a version out of service. Reads that name it answer 410 `VERSION_ARCHIVED`, and it is unloaded. `"unarchive"` puts it back; it loads on its next read, and serves live until it is built again. Sending the state a version is already in changes nothing.

An archive is refused with 409 when:

- the version is the package's `latest` (`VERSION_IS_LATEST`). Move `latest` first;
- it is the package's last version in service (`VERSION_IS_LAST_ACTIVE`). To take the whole package out of service, delete it, or delete the version (see [Delete a version](#delete-a-version)). Either reclaims the version's own `scope: "version"` tables (see [Disk growth](#disk-growth));
- a materialization of that version is running (`VERSION_BUILDING`), since the archive would reclaim the tables it is writing. A run starts under the version's lock, so either the run is refused (410) or the archive is.

**The version's files stay on disk**, so it can be unarchived without being published again. To remove them, delete the version. See [Disk growth](#disk-growth).

## Delete a version

`DELETE …/versions/{version}` removes one version for good, where an archive only takes it out of service. The version is unloaded, and its row and its folder are deleted; the other versions are untouched, and the response is the version as it was. Then, in the background, its own auto-runs still running are stopped and the tables its own auto-runs built under `scope: "version"` are reclaimed with their runs, as an archive reclaims them. Nothing is dropped before the delete has committed, so a refused delete changes nothing.

- **It frees the version id.** A later publish of the same version is a new version, with whatever content it carries, where before the delete different content under that id was 409 `VERSION_CONFLICT`. A publish of the id that arrives during the delete waits for it. If the delete's background cleanup has not run by then, the publish does that version's part first: it reclaims the tables the deleted version alone owes before the new version loads. A build of the deleted version still running (an orchestrated one, which a delete leaves running) keeps its record and finishes. Anything that names a version by its id (a page opened with `?versionId=`, a link to `/<env>/<pkg>/<version>/…`, a cache keyed by version) follows the id to the new content, so do not publish other content under an id something still names.
- **An archived version can be deleted**, which is how its files are reclaimed.
- **Deleting the package's only version deletes the package** with it: its row, its run records and its ledger, so no package is left with no version. While a publish of another version of the package is running, the package is left to that publish: deleted when it ends without a version, kept when it commits. If removing the package itself fails after the version's row is gone (the delete answers 500, and a retry 404), the package is left with no version and reports a load error in `/status`; publish a version of it again, or delete the package.
- **Deleting the package** cleans up each of its versions the same way, once the package is gone.
- **What is kept**, as an archive keeps it: a table another run of the package still references, an orchestrated run (its tables, and a build of it still running, which the caller that instructed it owns), and everything under `scope: "package"`. Each table is tried once: one that could not be dropped is named in a warning and left. No delete of a version or a package, and no publish of a freed id, removes the record of a version's run that is still going: the run records its outcome there and holds its build slot until it settles.

A delete is refused with 409 when:

- the version is the package's `latest` and other versions remain (`VERSION_IS_LATEST`). Move `latest` first;
- it is the package's last version in service and archived versions remain (`VERSION_IS_LAST_ACTIVE`). Delete the archived versions first, or delete the package.

An unknown version is 404 `VERSION_NOT_FOUND`, and a malformed one 400 `VERSION_ID_INVALID`.

There is no error state: a version that cannot load is simply refused as a `latest` target, and an orchestrator that tracks failures keeps its own.

## Materializations

A materialization of a versioned package builds one version: the one `versionId` names (in the create body, or in its URL, which must agree with the body when both name one: 400 `VERSION_ID_INVALID` otherwise), or `latest`. The run records it, in `metadata.versionId`, with the package's materialization scope in `metadata.scope`. The list, get, stop and delete routes take `versionId` too:

- A list holds one version's runs (or `latest`'s), together with the runs from before the package's first versioned publish. A versioned package with no `latest` yet lists every run.
- A run's id is unique, so get, stop and delete find a run whichever version built it. Naming a version also requires the run to be that version's, or one from before any version.

Who owns the tables a run builds is the package's materialization scope (`"materialization": { "scope": … }` in `publisher.json`).

**`scope: "version"`.** Each version builds into tables of its own: a self-assigned name is its [readable name](materialization.md#readable-table-names) with the version's numbers in it and a hash over the environment, the package, the model, the source and the version (`sales__orders__order_summary__v1_2_0__p<8 hex>`; a `name=` takes the place of `<package>__<file>__<source>`, its schema included, so `name="analytics.summary_t"` builds `analytics.summary_t__v1_2_0__p<8 hex>`), so two packages at the same version never share a table and archiving one never drops the other's, skip-if-unchanged reuses only that version's earlier runs, and each version serves from its own tables, including after a restart. A long name is cut to fit the warehouse's identifier limit (50 characters on Postgres, which truncates at 63), and the hash is never cut, so a dialect that truncates identifiers never folds two versions into one table.

Archiving the version reclaims the tables its auto-runs built, in the background, keeping any table another run still references, and deletes those runs; deleting the version does the same once its row is gone. Each table is tried once: one that could not be dropped (an unreachable warehouse, say) is named in a warning and left, and its run is deleted all the same, so nothing is retried. A reclaim that never ran, because the server stopped first, is finished at the next start. A version's package-local `duckdb` is in memory, so its tables went with the unload and there is nothing to drop there. The hash keeps these tables apart within a server; two servers whose environments and packages have the same names must not point those packages at the same schema, where they would build, and reclaim, the same tables.

**`scope: "package"` (the default).** The versions share the package's tables, under the names an unversioned package's auto-run gives them: a source with no `name=` takes its [readable name](materialization.md#readable-table-names), and a `name=` is used as written, checked and marked as this package's before each build ([materialization.md](materialization.md#whose-table-it-is)).

- An auto-run builds `latest`. An auto-run of another version is refused with 400 `VERSION_NOT_LATEST`, because it would rebuild the table `latest` serves. To build another version, pass `buildInstructions` with table names of your own.
- While the package has no `latest` (under `explicit` promotion, before the first `PUT …/latest`), there is no table `latest` serves, so an auto-run of any named version builds, and each such run rebuilds the shared tables. A request that names no version is 404 `VERSION_NOT_FOUND` until a version is made `latest`.
- A version binds a stored table only when its own definition built it: same source and same content address. A version whose source is defined differently serves that source live, never another version's rows.
- Before a run rebuilds a table, it marks every other run's entry for that table that another definition built as superseded (`metadata.supersededTables`); `latest`'s auto-run then rebinds every other loaded version. From then on no version binds that table from those entries, whatever happens to this run: it may fail half-way, be stopped, or have its record deleted. An entry from the same definition stays: the table holds that definition's rows either way. After the run commits, the other versions are rebound to it. A version binds only what the package's newest run built from its own definition, so after `latest` moves back to an older version (a rollback), that version serves live every source the newest run did not build, even a table it built earlier that is still intact, until its next auto-run builds them again. The rows are right either way; the cost is the scans. A version that cannot be rebound is unloaded and binds from the store when it next loads; a busy compile (503) is retried first, and a version with a build of its own running is unloaded once that build settles.

**Active runs.** An auto-run under `scope: "package"` writes the shared tables, so one runs per package. A run under `scope: "version"`, or one with `buildInstructions`, holds its own version's slot, so versions build side by side. Two runs never write one table at once: a run with instructions names its tables when it starts, an auto-run claims its tables before it builds (a `scope: "version"` run's own as well as the shared ones), and a run with instructions that would write a table another active run writes answers 409; an auto-run learns its tables only when it starts building, so one that would write such a table fails then. A run with instructions may not name the tables the versions share, either. The tables of a run with instructions are the caller's: the publisher never reclaims them, and another version never reads that run.

**Schedules.** A `materialization.schedule` is legal only under `scope: "version"`, so each version is scheduled on its own. The standalone scheduler (`PUBLISHER_MATERIALIZATION_SCHEDULER_ENABLED`) sweeps every version in service, reading its schedule from its `publisher.json` without loading it, and loads a version (through the memory governor, like any load) only when its cron comes due. Archiving a version takes it out of the sweep; unarchiving it arms it again. Deleting it takes it out for good. A version bound to a build manifest is left to whoever built that manifest.

## Disk growth

Archive takes a version out of memory and reclaims its `scope: version` tables, but its files stay, so an archived version can be unarchived without being published again. Two things remove version trees. Deleting a version removes its tree, with its row and its own tables (see [Delete a version](#delete-a-version)). Deleting the package removes all of them, with its version rows and materialization records, and reclaims each version's own `scope: "version"` tables as deleting that version does. It does not drop `scope: "package"` tables, as deleting an unversioned package never has: once the records are gone nothing names them, so note their names from the runs' manifests and drop them yourself through their connection, before or after deleting the package (a materialization delete is record-only).

So unless versions are deleted, a package's disk use grows by one tree per version published:

> disk per package ≈ (size of one version's tree) × (versions published since the package was created)

For one package on one server:

| Tree size                    | Publishes | After 30 days | After a year |
| ---------------------------- | --------- | ------------- | ------------ |
| 2 MB (models only)           | 5 a day   | 300 MB        | 3.7 GB       |
| 20 MB (models and some data) | 5 a day   | 3 GB          | 37 GB        |
| 200 MB (bundled data files)  | 1 a day   | 6 GB          | 73 GB        |

An orchestrator that archives versions after a period (30 days, say) bounds memory and materialized tables, not disk: a server that has held a package for a year holds every version published in that year. To bound disk too, delete the versions it no longer needs, archived ones included. A server whose `publisher_data/` does not survive a restart starts empty each time and fetches versions again as they are named.

Size the volume under `publisher_data/` for the retention you need, and keep large data out of package trees: a connection to a warehouse, or a DuckLake destination, holds data once, while a bundled file is copied into every version. Delete and re-publish a package to start its history over.

## Limits worth knowing

- **Loaded versions.** A version is loaded when it is published, on its first read after a restart, or by the standalone scheduler when its schedule comes due, and stays loaded until it is archived or deleted, its package is deleted, or a rebind it cannot take unloads it, whether or not it is `latest` and whether or not anyone reads it. Nothing evicts one that is rarely read ([#1396](https://github.com/malloydata/publisher/issues/1396)). The only limit is the memory governor (see [configuration.md](configuration.md)), and it is not a per-version one: when it trips, it answers 503 to queries against every version, `latest` included, until memory is reclaimed.
- **Each version keeps its own governance.** A version serves its own files, so its own `#(authorize)` gates, row filters and `index.malloy` curation. A gate or a hidden source added in a new version does not reach the older ones: a request that names an older version with `versionId` is answered under that version's rules until it is archived, and moving `latest` back rolls the rules back too. The MCP tools serve `latest` only. Archive a version whose rules must no longer apply.
- **Symlinks in a published tree.** The content hash records a symlink's target text, not what it points at. A tree copied from a local directory has its relative symlinks rewritten as absolute ones pointing back into that directory, so content behind a link can change after publish without changing the hash. Do not publish trees that rely on symlinks.
- **Legacy `/projects` routes** take `versionId` where they always declared it (a package, its models, a model, a query, notebooks and databases) and read it as the `/environments` routes do. Their connection, compile and materialization routes never declared it. Use the `/environments` routes, which take it everywhere.
- **One process per store.** The checks that keep two runs from writing one table, and a run from overlapping an archive, are held in the server's memory. Run one publisher per `publisher.db`.

## Refused parts

A published version depends on databases it does not control: a column can be dropped or renamed, a table dropped, a type changed or a grant revoked without anyone publishing anything. Publishing a new version is strict, and a version already published degrades:

- **A publish is strict.** Any finding rejects it: a model file that does not compile refuses the publish with 424, and the response's `findings` lists every such file. The `strictPublish` setting (`PUBLISHER_STRICT_PUBLISH`, on by default) governs it, and a publish request's `strict` query parameter overrides the setting for that request. A configured package's first load on a fresh server root is a publish.
- **A version that has loaded once loads tolerantly** on every later load (a restart, a cache miss, a manifest bind), with `refuseOnDrift` on (`PUBLISHER_REFUSE_ON_DRIFT`, the default). What no longer compiles is refused, and the rest serves:
  - a source whose table or column is gone, or whose column changed Malloy type since the publish (recorded then), is refused, with every source that extends, joins or queries it; a source whose gate compares a column that changed type, or on Postgres changed collation, is refused too. A database type change within one Malloy type (`INT` to `BIGINT`) is no change, and nor is a collation change on a column no gate compares;
  - a model file whose error refusal cannot narrow to its statements (an import that fails, say) is refused whole, with every file that imports it;
  - an export of a refused source is dropped from `index.malloy`'s list (never the whole list), and a version whose `index.malloy` is refused, or that has nothing left it may serve, does not load: it is absent (404), and `/status` names it under `loadErrors` with its finding (`load-curation-refused`, `load-nothing-servable`).
- A query that reaches a refused part answers 409: `MODEL_UNAVAILABLE` for a refused file, `SOURCE_UNAVAILABLE` for a refused source or named query, its body's `finding` saying why in model names. The query boundary and curation answer first, so a hidden source still answers 404.
- Every refusal is a finding: on the load response's `findings` (with operator `detail`: the physical table and connection, the compiler's code), on `GET /api/v0/status` under `degraded` (one entry per version serving with refused parts, and per version other than `latest` refused whole, until it loads again or is deleted), and in MCP `get_status`.
- A gate's comparison is resolved through the compiled source to the columns it compares (through dimensions, renames and joins). When that is not certain (a source over `.sql()` or a query, a `where:` reading a given beside the gate), every column the gated source reads counts as compared, so a collation change on any of them refuses it. A finding's `id` is stable across loads, restarts and replicas.
- A finding's `cause` is `model_text` only on the load of a publish (text that has not compiled here yet). Every later load of a version (a restart, a cache miss, a bind, a reload) reports `origin`, or `connection` for a table its connection may not read or a connection that cannot be opened, even for a version published with `strictPublish` off whose text never compiled: a load cannot tell which.
- A finding's `id` is the first 16 hex characters of the SHA-256 of the JSON array `[environment, package, versionId, scope, code, subject, location.file, location.line, location.character, location.column, connection]`, serialized with no whitespace and non-ASCII written as itself, an absent value `null`. For example `["prod","sales","1.4.0","source","load-compile-failed","orders","orders.malloy",8,0,null,null]` gives `3f8966d3fcfcbad3`.
- Under a query boundary (an `index.malloy`, or `explores`), a refused name curation does not export answers 404 like any name that is not there; only a refused export answers 409. A version left with nothing servable answers 404 with its own finding only, without `detail`; every finding, with its detail, is on `/status`.
- **Recovery.** A reload of a version with refused parts (`?reload=true`, `reload_package`) compiles it again from its own files, reading its tables afresh, and serves the new copy: a part whose cause is gone serves again.
- With `refuseOnDrift` off, a load of a published version that does not compile fails, and a manifest bind keeps a file that stopped compiling serving its last compiled model (`stale`), as before. A package that is not a published version (a watch-mode mount, a registered directory) keeps that behaviour either way.

## Restart

Versions, `latest`, archive state, manifest bindings and the package's own description are recorded in the publisher's database, and read back before anything loads. At startup the publisher removes a version folder no row owns (a publish that never committed, or a delete whose folder removal failed), removes a package folder a new package's first publish placed and never committed (only version folders, with no package row and no `publisher.json` of its own), and restores an unversioned tree a first versioned publish had moved aside. A version whose tree has gone missing is fetched again from the location it was published from, and served only if it hashes to what was published. If the fetch fails, the version answers 424 and the fetch is retried at most once a minute. If the location answers with other content, that is recorded on the version and it answers 424 without fetching again, across restarts, until the same content is published again under that version.

## What this does not do yet

- **Migrations.** The `versions` table and the two new columns are added in place, the way every other table is created; there is no migration runner to step through.
- **A compiled-model cache keyed by version.** Each loaded version is compiled once, in memory, when it loads; a restart compiles it again.
