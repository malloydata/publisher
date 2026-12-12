<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.25.0

0.25.0 is a breaking minor. This guide lists every change by who has to act:

1. [Package authors](#1-package-authors-models): what a model now builds, refuses, warns or reports differently.
2. [API clients and hosts](#2-api-clients-and-hosts): statuses, request parameters and response fields.
3. [Operators](#3-operators): configuration, defaults, probes and process behavior.
4. [Check before you upgrade](#4-check-before-you-upgrade): find what changes first.

Each row cites the pull request that made the change. The release notes on the
[GitHub Release](https://github.com/malloydata/publisher/releases) carry the full note for each.

## What 0.25.0 includes

Every change below has merged to `main` and ships in 0.25.0. Each row cites the pull request that
made it: #2459.

## 1. Package authors (models)

Nothing that loads on 0.24.x fails the load on 0.25.0.

### Reported differently

| Written | 0.24.x | 0.25.0 | What to do | PR |
| --- | --- | --- | --- | --- |

## 2. API clients and hosts

### HTTP statuses and request shapes

| Request | 0.24.x | 0.25.0 | PR |
| --- | --- | --- | --- |
| An admin API request (`PUBLISHER_ADMIN_PORT`) whose `Host` is not `localhost`, an address in `127.0.0.0/8`, `[::1]` or a name in `admin.allowedHosts` (an empty `Host` and `0.0.0.0` included) | Answered | `403 HOST_NOT_ALLOWED`. One exception: a request to `/health*` (or `/metrics` on an admin-only process) with neither `Origin` nor `Sec-Fetch-Site` is answered when its `Host` is an IP literal, `0.0.0.0` included, as a probe or scrape by pod IP sends | #2459 |
| An admin API request carrying an `Origin` other than the listener's own, or a `Sec-Fetch-Site` other than `same-origin` or `none` (a browser page from another origin, such as a dev server on `localhost:3000`, or a browser behind a TLS-terminating proxy) | Answered | `403 CROSS_ORIGIN_REFUSED`. A request with neither header, as `curl`, a script or a control plane sends, passes this check, but the `Host` check in the row above still applies to it | #2459 |
| An admin table `PUT` that replaces a table, or a load into one, when a materialization build marked the table as its own | Wrote the table, and the package then served what was written | `409 TABLE_OWNED_ELSEWHERE`, nothing written; the message names the package that built it. Write another table, or drop the build's table through the package's drop route on the serving API, which refuses `409 TABLE_IN_USE` while a committed run or the newest run the package serves from names it: replace that run first, and keep the record of the run that built the table, or the drop answers `404 TABLE_NOT_FOUND` | #2459 |

### Response fields

| Field | 0.24.x | 0.25.0 | What to do | PR |
| --- | --- | --- | --- | --- |

## 3. Operators

### Configuration that fails at load

| Configured | 0.24.x | 0.25.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| An `admin.allowedHosts` entry that is not a hostname, an IPv4 address or a bracketed IPv6 address (a scheme, port or path, or a leading `.` or `*`) | — (new setting) | Startup fails | Write each entry as a bare name or address | #2459 |

### The admin listener

| Configured | 0.24.x | 0.25.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| Callers reach the admin port by a name other than loopback (a Kubernetes service name, `host.docker.internal`) | Answered | Refused, `403 HOST_NOT_ALLOWED`; startup warns when `PUBLISHER_ADMIN_HOST` is off loopback and `admin.allowedHosts` is empty | Set `admin.allowedHosts` (`PUBLISHER_ADMIN_ALLOWED_HOSTS`, `--admin-allowed-hosts`, comma-separated) to every name your callers use. A proxy that rewrites `Host` owns the host check; there is no setting to allow it, or a browser behind a TLS-terminating proxy ([ducklake.md](ducklake.md#managing-ducklake-catalogs-the-admin-api)) | #2459 |

## 4. Check before you upgrade

1. **Find every name your callers use to reach the admin port** (`PUBLISHER_ADMIN_PORT`) other than
   `localhost` or a loopback address, and list them in `admin.allowedHosts`
   ([section 3](#the-admin-listener)).
2. **Update clients** for the values in [section 2](#2-api-clients-and-hosts).
