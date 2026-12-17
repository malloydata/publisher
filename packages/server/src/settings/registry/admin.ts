// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { setting } from "../setting";
import { integer, list, oneOf, string } from "../types";

/** The configuration design's `admin` table: the admin API's settings. */
export const admin = [
   setting({
      key: "admin.port",
      type: integer({ min: 0, max: 65535 }),
      description: "Port of the admin API; unset turns the listener off.",
      notes: "Port for the admin API (`admin-api-doc.yaml`): the operator's surface: the DuckLake catalogs in `PUBLISHER_ADMIN_CATALOG_DATABASE` as resources (create a catalog, load a file into a table, list and drop tables, reclaim old snapshots' storage), and watch mode as one resource, `GET`/`PUT`/`DELETE /watch-mode` (the main API's `/watch-mode/status`, `start` and `stop` are deprecated). Off unless set. Unauthenticated, like the main API. See [ducklake.md](ducklake.md#managing-ducklake-catalogs-the-admin-api).",
      defaultText: "_unset_ (off)",
      aliases: {
         env: ["PUBLISHER_ADMIN_PORT"],
         flags: ["--admin_port"],
      },
   }),
   setting({
      key: "admin.host",
      type: string(),
      // Not host: moving the main API onto every interface must not expose
      // the admin operations with it.
      default: "127.0.0.1",
      description: "Host the admin API binds to; {host} does not move it.",
      notes: "Host binding for the admin API. Deliberately not moved by `PUBLISHER_HOST`: putting the main API on every interface does not expose the admin operations. Widen it only inside the network the orchestrator calls from, never behind a public ingress. A widened listener answers the loopback names plus the Host names in `PUBLISHER_ADMIN_ALLOWED_HOSTS`, so list the names its callers use.",
      aliases: { env: ["PUBLISHER_ADMIN_HOST"], flags: ["--admin_host"] },
   }),
   setting({
      key: "admin.allowedHosts",
      type: list({ ordered: false }),
      default: [],
      description:
         "Host names, besides loopback, the admin API answers; any other Host is refused 403.",
      notes: "Comma-separated Host names the admin API answers besides `localhost`, any address in `127.0.0.0/8` and `[::1]`, compared by name alone (no port), without regard to case and ignoring one trailing dot on the request's `Host`. A request for any other name, an empty `Host` or `0.0.0.0` is refused `403 HOST_NOT_ALLOWED` (HTTP/1.1 with no `Host` at all gets `400` from the HTTP parser), so a page reaching the listener by a DNS name it controls (DNS rebinding) is refused. The one exception is a probe: a request to `/health*`, or to `/metrics` on an admin-only process, with no `Origin` or `Sec-Fetch-Site` is answered on an IP-address `Host`, so probes and scrapes reach it by pod IP. Name what callers use to reach a widened listener, such as the Kubernetes service name or `host.docker.internal`. An entry is a hostname, an IPv4 address or a bracketed IPv6 address, with no scheme, port or path and no leading `.` or `*`; anything else fails startup. Startup logs a warning when `PUBLISHER_ADMIN_HOST` is off loopback and this is empty. A request with an `Origin` other than its own, or a `Sec-Fetch-Site` other than `same-origin` or `none`, is refused `403 CROSS_ORIGIN_REFUSED` whatever this lists. A proxy that rewrites `Host` owns this check.",
   }),
   setting({
      key: "admin.requestTimeoutMs",
      type: integer({ min: 1 }),
      default: 600_000,
      description:
         "Ms the admin API keeps a request, its headers and an idle keep-alive open.",
      defaultText: "`600000` (10 min)",
      notes: "How long the admin listener lets a request run before closing its connection. A table PUT or a load answers only when the table is written, so a large table needs longer than the main API's ten minutes; raise this for the caller's largest write, and keep the caller's own timeout above it. Applies to the admin listener alone: the main API and MCP listeners keep ten minutes.",
   }),
   setting({
      key: "admin.loadSlots",
      type: integer({ min: 1 }),
      default: 1,
      description:
         "How many admin table loads, table copies and compactions this process runs at once; each is a DuckDB session capped at admin.memoryLimit.",
      notes: "How many admin table loads, table copies (`PUT` of a `source`) and compactions this process runs at once. Each is its own DuckDB session capped at `PUBLISHER_ADMIN_MEMORY_LIMIT` and `PUBLISHER_ADMIN_MAX_TEMP_DIRECTORY_SIZE`, so size the pod for this many of them together. One that finds every slot busy waits up to 60 seconds for one, then answers `503 LOAD_BUSY` with `detail.cause` `slot`.",
   }),
   // Strings because DuckDB parses them; assertDuckDBResourceConfig checks them at boot.
   setting({
      key: "admin.memoryLimit",
      type: string(),
      default: "1.5GB",
      description:
         "Most memory one admin table load or table PUT session may use, as a DuckDB size (1.5GB).",
      notes: "The `memory_limit` of the DuckDB session an admin table load or table PUT runs in, as a flat DuckDB size (`1.5GB`, `512MB`). The session uses the lower of this and `PUBLISHER_DUCKDB_MEMORY_LIMIT`, so a pod whose general limit is smaller is never raised by the default: to give a load more than 1.5GB, raise both. A keyed load and a keyless replace both size their comparison passes to half of the session's effective limit. Validated at startup.",
   }),
   setting({
      key: "admin.maxTempDirectorySize",
      type: string(),
      default: "6GiB",
      description:
         "Most spill one admin table load or table PUT session may write, as a DuckDB size (6GiB).",
      notes: "The `max_temp_directory_size` of the DuckDB session an admin table load or table PUT runs in, as a flat DuckDB size (`6GiB`, `20GB`). Keep it under the pod's ephemeral storage. A load or table PUT that outgrows it (or the memory limit) answers `422 LOAD_TOO_LARGE`; a full disk is a `500`. Validated at startup.",
   }),
   setting({
      key: "admin.catalogDatabase",
      type: string(),
      secret: true,
      description:
         "libpq connection string of the database the admin API finds DuckLake catalogs in.",
      notes: "A libpq connection string (keyword or `postgres://` form) for the Postgres database holding the catalogs the admin API manages. Unset, the admin API's catalog routes answer `503 CATALOG_DATABASE_NOT_CONFIGURED`. The string also opens the connection that holds a table load's advisory lock, so it must name one host (no `service`, `hostaddr` or list of hosts, and no `PGSERVICE` or `PGHOSTADDR` in the environment; either fails startup). It also refuses what the lock connection cannot honor: `channel_binding=require`, `gssencmode=require`, any `require_auth`, `sslcrl`, `sslcrldir`, an `ssl_min_protocol_version` of `TLSv1.3` (from the string or the matching `PG*` variable), a missing or unreadable `sslrootcert`, `sslcert` or `sslkey` file, and `sslmode=verify-ca` with no `sslrootcert` while `NODE_EXTRA_CA_CERTS` is unset. It must reach Postgres directly or through a session-mode pooler, not a transaction-mode one such as PgBouncer.",
      aliases: { env: ["PUBLISHER_ADMIN_CATALOG_DATABASE"] },
   }),
   setting({
      key: "admin.storage.provider",
      type: oneOf([
         "s3",
         "s3_credential_chain",
         "gcs",
         "azure_credential_chain",
      ]),
      description:
         "Object store the catalogs' data paths are read and written with.",
      notes: "The credential the admin API reads and writes catalogs' data paths with: `s3` (with `PUBLISHER_ADMIN_STORAGE_KEY_ID`, `PUBLISHER_ADMIN_STORAGE_SECRET`, and optionally `PUBLISHER_ADMIN_STORAGE_REGION` and `PUBLISHER_ADMIN_STORAGE_ENDPOINT`), `s3_credential_chain` (the host's identity; optional region), `gcs` (an HMAC key pair in the key id and secret variables), or `azure_credential_chain` (Azure Blob Storage through the host's own Azure identity, an AKS pod's workload identity; needs `admin.storage.accountName`, and catalogs' data paths written `abfss://<container>@<account>.dfs.core.windows.net/<path>`). An unknown value or missing key fails startup.",
      defaultText: "_unset_ (local paths)",
      aliases: { env: ["PUBLISHER_ADMIN_STORAGE_PROVIDER"] },
   }),
   setting({
      key: "admin.storage.keyId",
      type: string(),
      description: "Access key id (s3) or HMAC key id (gcs).",
      // Not a secret (the design gives it a flag), but kept out of the log.
      masked: true,
      aliases: { env: ["PUBLISHER_ADMIN_STORAGE_KEY_ID"] },
   }),
   setting({
      key: "admin.storage.secret",
      type: string(),
      secret: true,
      description: "Secret access key (s3) or HMAC secret (gcs).",
      aliases: { env: ["PUBLISHER_ADMIN_STORAGE_SECRET"] },
   }),
   setting({
      key: "admin.storage.region",
      type: string(),
      description: "Region of the s3 bucket.",
      aliases: { env: ["PUBLISHER_ADMIN_STORAGE_REGION"] },
   }),
   setting({
      key: "admin.storage.endpoint",
      type: string(),
      description: "Endpoint of an s3-compatible store.",
      aliases: { env: ["PUBLISHER_ADMIN_STORAGE_ENDPOINT"] },
   }),
   setting({
      key: "admin.storage.accountName",
      type: string(),
      description:
         "Azure storage account of the catalogs' data paths (azure_credential_chain).",
   }),
];
