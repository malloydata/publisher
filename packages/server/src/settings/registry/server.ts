// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DEFAULT_CALLER_HEADER } from "../../constants";
import { setting } from "../setting";
import { boolean, integer, list, oneOf, string, structured } from "../types";

/** The configuration design's "Server (top level)" table. */
export const server = [
   setting({
      key: "frozenConfig",
      type: boolean(),
      default: false,
      description:
         "Refuse changes to environments, packages and the theme through the API.",
      aliases: { file: ["frozenConfig"], today: { file: "truthy" } },
   }),
   setting({
      key: "role",
      type: oneOf(["serve", "build", "admin"]),
      default: "serve",
      description:
         "What this process is: serve (the main API, MCP and the Console), build (a build host that serves no queries) or admin (only the admin API: catalogs, tables, loads; no serving, MCP or Console, and it grants nothing over serve).",
      notes: "`serve` runs the main API, MCP and the Console, and the environments they serve. `build` runs the main API with only the routes a host drives, listed under [Process roles](#process-roles), and answers every other main-API route `403` with `reason: ROLE_NOT_SERVING`; it mounts neither MCP nor the Console, and it refuses `PUBLISHER_ADMIN_CATALOG_DATABASE` and the admin API's port beside it. `admin` runs only the admin API (catalogs, tables, loads): it requires `PUBLISHER_ADMIN_PORT`, loads no environments (so watch mode is absent), and refuses to start if the config declares environments. It names the API the process serves, not a privilege: it grants nothing over `serve`, and a local or sandbox process never sets it, since `serve` already runs the admin API on its own port once `PUBLISHER_ADMIN_PORT` is set. `adminApiEnabled` is separate and applies to every role. Replaces `servingApiEnabled`, which still works but is deprecated: `servingApiEnabled: false` is read as `role: admin` with a warning, `true` only warns, and a `servingApiEnabled` that disagrees with a `role` that is set fails startup. Keep `servingApiEnabled: false` (or `PUBLISHER_SERVING_API_ENABLED=false`) beside `role: admin` until no rollback target predates 0.26.3, or roll an admin process back only to an image that reads `role`: an older image ignores `role` and defaults `servingApiEnabled` to true, so it would start the main API and MCP beside the admin listener while holding the catalog credential. Set together, the two start as admin with one deprecation warning.",
   }),
   setting({
      key: "adminApiEnabled",
      type: boolean(),
      default: true,
      description: "Allow the admin API; off refuses an admin setting.",
      notes: "The top-level `adminApiEnabled` setting ([below](#server-settings-top-level-of-publisherconfigjson)); overrides the config file.",
      aliases: {
         env: ["PUBLISHER_ADMIN_API_ENABLED"],
         flags: ["--admin-api-enabled", "--no-admin-api-enabled"],
         file: ["adminApiEnabled"],
         today: { file: "boolean-or-reference" },
      },
   }),
   setting({
      key: "port",
      type: integer({ min: 0, max: 65535 }),
      default: 4000,
      description: "Port of the REST API and the web app.",
      notes: "REST + static-app HTTP port.",
      aliases: {
         env: ["PUBLISHER_PORT"],
         flags: ["--port"],
      },
   }),
   setting({
      key: "host",
      type: string(),
      default: "0.0.0.0",
      description:
         "Host the REST API binds to, and MCP too unless {mcp.host} is given.",
      notes: "Host binding for the REST server, and the fallback for the MCP server. Set `127.0.0.1` to keep both loopback-only.",
      aliases: { env: ["PUBLISHER_HOST"], flags: ["--host"] },
   }),
   setting({
      key: "rateLimit",
      type: integer({ min: 0 }),
      default: 0,
      description: "Requests per minute per client; 0 is unlimited.",
      notes: "Maximum requests per minute one client may make to the REST server; over it, requests get `429`, `reason: RATE_LIMITED`, with `RateLimit-*` headers until the minute rolls over. Unset or `0` means no limit; any other value must be a non-negative integer or startup fails. `/health*`, `/metrics` and `/api/v0/status` are never limited. Clients are told apart by the connection's peer address, so behind a reverse proxy every client shares one bucket: rate-limit at the proxy there, or leave this unset. The MCP port is not covered.",
      defaultText: "`0` (no limit)",
      aliases: { env: ["PUBLISHER_RATE_LIMIT"] },
   }),
   setting({
      key: "refuseOnDrift",
      type: boolean(),
      default: true,
      description:
         "Refuse the sources of a published version whose inputs fail their binding check.",
      notes: "A published version compiles against its stored input contract and holds each table it reads to it in a check that queries and builds of it start (docs/inputs.md). On, an input whose check fails is bound to the refusal provider: the sources that read it, and everything that depends on them, answer 409 `SOURCE_REFUSED`, and the rest of the version serves; the source answers again, with no reload, once the check passes. Off reports drift (`/status` `inputFindings`) and refuses only a source with an access rule, one whose connection became another kind of database, and one whose table name the settings of a connection now send to another table. A package still compiles from its input contract, so until a new version is published or the setting is turned on, a source over a column whose type changed answers with the old type, and a gate that compares that column uses the old type.",
   }),
   setting({
      key: "inputs.policy",
      type: oneOf(["standalone", "host", "require"]),
      default: "standalone",
      description:
         "Who names a version's input contract, and what a break or a missing contract refuses: standalone, host or require.",
      notes: "`standalone`: the server judges each version by the contract it has, and an input that breaks it refuses the sources that read it. `host`, for a server behind a host that names each version's contract (docs/inputs.md): a break refuses only where the host has named the contract; one that this server captured itself is a candidate, and a break against it is only reported. `require`: as `host` where the host has named the contract, and a query, report tile or value search on a version of the host's without one answers 424 `CONTRACT_REQUIRED`; a version that no host owns needs this server's own whole capture. Under every value, a source with an access rule is refused on a break, and one whose connection became another kind of database, or whose table name now leads to another table, is refused until the version is published again or the connection is set back, also with `refuseOnDrift` off. An older release ignores the variable, and does not start with the flag or the file key.",
   }),
   setting({
      key: "inputs.checkIntervalSeconds",
      type: integer({ min: 0 }),
      default: 900,
      description:
         "How old the last check of an input may be, in seconds, before a query starts another; 0 is off.",
      notes: "Publisher checks the tables that a published version reads while they are used, and on no timer. A query on a table that was last checked longer ago than this starts a check beside itself; one on a table last checked over an hour ago waits for the check first, for at most 5 seconds. Where reading a schema keeps a warehouse running (Databricks, MotherDuck), a connection that nothing but checks uses is checked at most once an hour. Age starts no check on a kind of database where the cost of one has not been measured; there a check runs after a load or an edit of the connection. `0` turns off the checks that age starts: one still runs before a build and on `POST …/checks`. The origins of a version's extracts are described again beside a query by the same interval (docs/extracts.md). Must be a non-negative integer, or startup fails.",
   }),
   setting({
      key: "strictPublish",
      type: boolean(),
      default: true,
      description:
         "Refuse a publish whose load finds an error, with every finding; a warning never refuses.",
      notes: "A strict load (docs/inputs.md, §4) refuses only on a finding with severity `error`: a publish whose package text is wrong answers 400, and one whose inputs fail their binding check answers 424, each with every finding. A warning (`load-type-field-precision`, `load-contract-large`, and the package warnings a load reports) is returned with the answer and never refuses. A publish request's `strict` query parameter overrides this for that request. A publish request that carries a `contractLocation` places a version its host already accepted, and is not strict unless it says `strict=true`.",
   }),
   setting({
      key: "contractLargeColumns",
      type: integer({ min: 1 }),
      default: 5000,
      description:
         "Columns above which a version's inferred input contract warns `load-contract-large`.",
      notes: "A published version's inferred input contract (docs/inputs.md) covers every column of every source it exports, and the columns everything else in it reads. Above this many columns, summed over every table it reads, each load that checks the contract reports the warning `load-contract-large`, naming the column and table counts. It never refuses anything, and there is no cap. Narrow the package's exported sources with `accept:` and `except:` to shrink the contract. Must be a positive integer, or startup fails.",
   }),
   setting({
      key: "contractLocationRoots",
      type: list({
         ordered: false,
         item: {
            // A gs:// or s3:// bucket, an Azure account's container, or any
            // other https:// host, with a `/` after it (the whole bucket is `gs://bucket/`,
            // written so) and a key of non-empty segments, an absolute path
            // other than `/`, or a Windows drive path other than the drive
            // alone (`C:\contracts`, either separator); no `..` or `.`
            // segment, no empty one, no percent-encoding, `?`, `#` or control
            // character, and a backslash only in a drive path.
            pattern:
               // eslint-disable-next-line no-control-regex
               /^(?![\s\S]*(?:^|[/\\])\.{1,2}(?:[/\\]|$))(?![\s\S]*[%?#\u0000-\u001f\u007f])(?:(?:(?:gs|s3):\/\/[a-z0-9][a-z0-9._-]*|https:\/\/[a-z0-9]{3,24}\.blob\.core\.windows\.net\/[a-z0-9][a-z0-9-]{1,61}[a-z0-9]|https:\/\/(?![^/]*\.blob\.core\.windows\.net\/)[a-z0-9][a-z0-9.-]*)\/(?:[^/\\]+(?:\/[^/\\]+)*\/?)?|\/[^/\\]+(?:\/[^/\\]+)*\/?|[A-Za-z]:[/\\][^/\\]+(?:[/\\][^/\\]+)*[/\\]?)$/,
            expected:
               "gs://bucket/prefix, s3://bucket/prefix, Azure Blob Storage (https://<account>.blob.core.windows.net/<container>/prefix), https://host/prefix or absolute-path roots (a whole bucket written gs://bucket/; on Windows, C:\\path)",
         },
      }),
      default: [],
      description:
         "Where a version's `contractLocation` may be, besides the environment's package storage.",
      notes: "A host keeps each published version's input contract (docs/inputs.md, section 2) and names it as `contractLocation` on a placement, bind or reload. A `contractLocation` must be under the environment's package storage or under one of these roots: a `gs://bucket/prefix`, an `s3://bucket/prefix`, an Azure Blob Storage `https://<account>.blob.core.windows.net/<container>/prefix`, an `https://host/prefix`, or an absolute local path. A signed link is read only under an `https://` root, and only when the request names a `contractHash` with it. An `https://` root of another host than Azure Blob Storage is new in 0.31.0: an older release does not start with it. A root matches by whole path segments of the same scheme and bucket: `gs://bucket/prefix` admits `gs://bucket/prefix/v1/contract.json`, never `gs://bucket-other/...` or `gs://bucket/prefix2/...`; a whole bucket is written `gs://bucket/`. A location with a `..` or `.` segment is refused, as is an object-store one with an empty segment, percent-encoding or a backslash; a local one is a path as the server's platform reads it (on Windows, `C:\\contracts\\v1.json` or a `file://` URL of one), resolved through its symlinks first and read at the resolved path. A local root is one only where the server's platform reads it as absolute: a drive path such as `C:\\contracts` is accepted everywhere but is a root only on a Windows server, and is ignored elsewhere. Nothing a request names (its `manifestLocation` included) widens this. Empty by default: package storage only. A relative path, `/` or a drive alone, another scheme, a bucket with no `/` after it, an empty segment, a backslash outside a Windows drive path, or a `?`, `#` or control character fails startup.",
   }),
   setting({
      key: "frameAncestors",
      type: string(),
      default: "'self'",
      description:
         "The Content-Security-Policy frame-ancestors source list: who may embed the app.",
      notes: "`Content-Security-Policy: frame-ancestors` value sent on **every** document this server returns -- the Console and in-package `public/` files alike -- controlling which origins may embed a page in an iframe. Defaults to same-origin only; set it to the origins that embed you (`https://app.example.com`), or to `*` to restore the previous any-origin behaviour.",
      aliases: { env: ["PUBLISHER_FRAME_ANCESTORS"] },
   }),
   setting({
      key: "callerHeader",
      type: string(),
      default: DEFAULT_CALLER_HEADER,
      description:
         "Request header the access record copies as the caller: the identity the gateway in front of Publisher asserts.",
      notes: "The request header whose value the per-query access record copies as `caller`: the identity the gateway in front of Publisher asserts. Opaque to Publisher; see [access-record.md](access-record.md).",
      aliases: { env: ["PUBLISHER_CALLER_HEADER"] },
   }),
   setting({
      key: "versionPromotion",
      type: oneOf(["on-publish", "explicit"]),
      default: "on-publish",
      description:
         "on-publish moves a package's latest to a newly published higher version; explicit leaves it to PUT …/latest.",
      notes: "`on-publish` or `explicit`: what publishing a package version does to its `latest`. `on-publish` moves `latest` to the new version unless a higher one already is; `explicit` never moves it, so only `PUT .../packages/{package}/latest` does, for an orchestrator that decides when a version is ready. Also settable as `versionPromotion` in `publisher.config.json`; the variable wins. Any other value fails startup. See [package-versions.md](package-versions.md).",
      aliases: {
         env: ["PUBLISHER_VERSION_PROMOTION"],
         file: ["versionPromotion"],
      },
   }),
   setting({
      key: "modelPage",
      type: oneOf(["explorer", "viewer"]),
      default: "explorer",
      description:
         "The page the Console shows for a model, reported on /status as modelPage: explorer, or viewer, which builds no query and takes the Explorer out of the legacy notebook too.",
      notes: "`explorer` or `viewer`: the page the Console shows for a model, reported on `/status` as `modelPage`. `explorer` is the [Explorer](explorer.md), which builds queries; the server's restricted mode and `#(authorize)` bound what those queries can read. `viewer` shows the model viewer, which builds no query, and also takes the Explorer's \"Data sources\" dialog out of the legacy notebook; there a given's option list also quotes every name. The Console keeps both pages, and shows the viewer if `/status` cannot be read. Any other value fails startup.",
      // The design gives modelPage no flag.
      noFlag: true,
      aliases: { env: ["PUBLISHER_MODEL_PAGE"] },
   }),
   setting({
      key: "rest.includeHiddenFilesAndSources",
      type: boolean(),
      default: false,
      description:
         "Accept includeHiddenFilesAndSources on the REST API, for an editor or authoring tool reading what a package hides.",
      notes: "Whether the REST API accepts `includeHiddenFilesAndSources=true` on `GET …/models`, `GET …/models/{path}`, `GET …/entities` and `POST …/models/{path}/query`. With it a caller lists, reads and queries the files and sources a package's `index.malloy` hides, so turn it on only for an authoring server (a scaffolded workspace's `npm start` passes `--rest-include-hidden-files-and-sources`) or where a gateway in front lets just the package's editors send it. Off (the default), a request that sends `true` answers 400 naming this setting; `false` or no value passes. `/status` reports it as `includeHiddenFilesAndSources`, and the Console offers a hidden file's Code view only when it is on. MCP has its own switch, {mcp.includeHiddenFilesAndSources}.",
   }),
   setting({
      key: "theme",
      type: structured(),
      kind: "structured",
      description: "The instance-wide default theme of the app.",
      aliases: { file: ["theme"] },
   }),
   setting({
      key: "environments",
      type: structured(),
      kind: "structured",
      description:
         "The environments to serve, with their packages and connections.",
      aliases: { file: ["environments", "projects"] },
   }),
];
