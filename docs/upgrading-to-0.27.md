<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.27

This guide lists every change by who has to act:

3. [API clients and hosts](#3-api-clients-and-hosts): manifest binds.
4. [Check before you upgrade](#4-check-before-you-upgrade).

The release notes on the [GitHub Release](https://github.com/malloydata/publisher/releases) carry
the full note for each change.

## 3. API clients and hosts

| Situation | 0.26.x | 0.27.0 | What to do |
| --- | --- | --- | --- |
| A manifest bind (`PUT …/versions/{v}/manifest`) naming a `manifestLocation` and no `contractLocation`, on a version whose copy is held to a contract this server captured (published standalone, then bound) | Bound in place and still checked against the capture until the version's next load (a reload, an eviction, a restart), which reported `load-contract-absent` (`capture_set_aside`); until then `GET …/contract` answered 404 while the copy was checked against the capture, and replicas could differ | The bind loads the version again, live, and serves that copy: `/status` reports `load-contract-absent` (`capture_set_aside`) when the bind answers, a retyped column reads as it is now, and every replica agrees. The stored capture is kept. A load that fails (`503` for memory, a model that no longer compiles) leaves the copy bound in place, as in 0.26.x, logged with its `code`; the bind answers as before, never a new refusal | Send `contractLocation` on the bind to keep the version checked |

## 4. Check before you upgrade

1. If a host binds a manifest to a version published standalone without naming a
   `contractLocation`, expect `load-contract-absent` (`capture_set_aside`) on `/status` as the bind
   answers; send `contractLocation` to keep it checked.
