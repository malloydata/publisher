<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.26.0

0.26.0 is a breaking minor. This guide lists every change by who has to act:

1. [Package authors](#1-package-authors-models): what a model now builds, refuses or warns.
2. [API clients and hosts](#2-api-clients-and-hosts): statuses, request shapes and response fields.
3. [Operators](#3-operators): configuration, startup and metrics.

The release notes on the [GitHub Release](https://github.com/malloydata/publisher/releases) carry
the full note for each change.

## 1. Package authors (models)

Nothing yet.

## 2. API clients and hosts

### Input contracts

| Situation | 0.25.x | 0.26.0 | What to do |
| --- | --- | --- | --- |
| A placement (publish), manifest bind, reload or dry run naming a `contractLocation` that holds a contract in a later format (`formatVersion` above this release's) | `400 CONTRACT_UNREADABLE`; nothing placed | Placed, compiled live and unchecked, with the warning `load-contract-unreadable`; the location is recorded | Nothing to unblock; alert on `load-contract-unreadable` in `/status` `inputFindings` to catch a contract a worker cannot read |
| The same, when only some inputs cannot be decoded (a field or kind from a later release, a malformed entry, an input named twice) | `400 CONTRACT_UNREADABLE` | Those inputs compile live and unchecked; every other input is held to the contract. One `load-contract-unreadable` warning whose detail names each input left out | As above |
| A stored contract (standalone `publisher.db`) with an input this release cannot decode | The whole version compiled live, unchecked, and a capture load captured it again | Only that input compiles live; the rest are checked, and a capture load answers it as stored | Nothing |
| A contract `formatVersion` below this release's | Unreadable unless exactly `1` | Read (only format 1 exists today) | Nothing |
| A `contractLocation` with nothing there, over the size limit, not UTF-8 JSON, JSON that is not a contract (a build manifest, `{}`), or a declared type the check cannot declare | `400 CONTRACT_UNREADABLE` | Unchanged | Nothing |
| A binding-record push (`PUT …/versions/{v}/inputs`) of the record already applied, at its generation (a retry) | `409 INPUTS_GENERATION_STALE` | `200`, nothing applied again. The same generation with another record, or a lower one, is still a 409 | Treat the 200 as the retry's answer |
| A load that newer binding records superseded while it compiled, three times in a row | `409` with no `reason` | `409 COMPILE_SUPERSEDED` | Retry on that reason |
| A `contractLocation` outside the package storage and every `contractLocationRoots` root, or with a `.`/`..` segment, percent-encoding or a control character | `400` with no `reason` | `400 CONTRACT_LOCATION_NOT_ALLOWED` | Branch on the reason; name a location under an allowed root |
| A version whose recorded `contractLocation` the roots no longer admit (after a `contractLocationRoots` change) | Compiled live, `load-contract-unreadable` saying only that the location could not be read | The same, its detail saying the roots no longer admit it | Restore the root, or name a location under one |
| A cold placement (a new version on this worker) that names a `manifestLocation` and no `contractLocation` | Captured a contract of its own on that worker, kept it in that worker's `publisher.db` and checked against it, so replicas could each hold a different baseline | Compiles live and unchecked, captures and keeps nothing, as a host-owned version with no contract always did, and every load of it reports the warning `load-contract-absent` (`no_location`) | Run the capture load once and send `contractLocation` on every placement |
| A host-owned version (or one placed naming a `manifestLocation`) with a contract this server captured and stored, as 0.25.x did on a cold placement | Checked against that capture, each replica its own | Not read: compiles live, unchecked, with the warning `load-contract-absent` (`capture_set_aside`), until its host names a `contractLocation` | Run the capture load and send `contractLocation`; a version you relied on being checked is unchecked until then |
| A placement or manifest bind with a `bindingRecord`, for a version with no contract | A placement used its own capture; a bind of a host-owned version with none answered 400 | Passed over, its generation not applied, with the warning `load-binding-record-passed-over` on `/status` `inputFindings`, reported again on each later load until a record applies; the placement or bind goes on | Send `contractLocation` beside the record |
| A `contractLocation` read that times out, loses its connection, or meets an object store's 408, 429 or 5xx (a placement, bind, reload or dry run) | `500` at once | Tried again with backoff (up to 3 tries within the read's 30 s); `500` only if every try fails | Keep a host retry for the 500, which is now rarer |
| A stored table whose column reads now as a synonym of its recorded type (`INT8` for `BIGINT`) or a lossless widening of it (not an integer read as a float), or, off Postgres, its collation in another case | `incompatible` (`column_retyped` or `collation_changed`): withdrawn, answered live or refused `load-table-withdrawn`, and rebuilt | Holds as built and keeps serving; a widening is reported as the warning `load-type-field-widened` on `/status` | Nothing |

## 3. Operators

Nothing yet.
