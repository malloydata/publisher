// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DEFAULT_CALLER_HEADER } from "../../constants";
import { setting } from "../setting";
import { boolean, integer, oneOf, string, structured } from "../types";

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
      key: "servingApiEnabled",
      type: boolean(),
      default: true,
      description:
         "Run the main API and MCP, and the environments they serve; off runs only the admin API.",
      notes: "The top-level `servingApiEnabled` setting ([below](#server-settings-top-level-of-publisherconfigjson)); overrides the config file.",
      aliases: {
         env: ["PUBLISHER_SERVING_API_ENABLED"],
         flags: ["--serving-api-enabled", "--no-serving-api-enabled"],
         file: ["servingApiEnabled"],
         today: { file: "boolean-or-reference" },
      },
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
      notes: "Maximum requests per minute one client may make to the REST server; over it, requests get `429` with `RateLimit-*` headers until the minute rolls over. Unset or `0` means no limit; any other value must be a non-negative integer or startup fails. `/health*` and `/metrics` are never limited. Clients are told apart by the connection's peer address, so behind a reverse proxy every client shares one bucket: rate-limit at the proxy there, or leave this unset. The MCP port is not covered.",
      defaultText: "`0` (no limit)",
      aliases: { env: ["PUBLISHER_RATE_LIMIT"] },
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
      key: "strictPublish",
      type: boolean(),
      default: true,
      description:
         "Load a newly published package version strictly: any file that does not compile, or any other load finding, rejects the publish.",
      notes: "On (the default), a version published through `POST …/packages`, and a configured package's first load on a fresh server root, load strictly: any finding (a model that does not compile, a table it reads that is gone) rejects the publish, with every finding in the response. A version that has loaded once loads tolerantly on every later load (a restart, a reload, a cache miss), refusing only its broken parts (`refuseOnDrift`). Off, a publish loads tolerantly too, and a version whose text does not compile is published with those parts refused. A publish request's `strict` parameter overrides it for that request. See [package-versions.md](package-versions.md#refused-parts).",
   }),
   setting({
      key: "refuseOnDrift",
      type: boolean(),
      default: true,
      description:
         "Serve an already-published version whose database changed under it by refusing only its broken parts; off fails or keeps it as before.",
      notes: "On (the default), a published version that loads again after its database changed (a column or table dropped, a grant revoked) refuses only the sources and model files that no longer compile, each a finding on the load response, on `/status` `degraded` and in `get_status`; queries reaching them answer 409 `MODEL_UNAVAILABLE` or `SOURCE_UNAVAILABLE`, and every other query keeps working. A reload re-checks a version with refused parts. Off keeps the earlier behaviour: such a load fails, and a manifest bind keeps a file that stopped compiling serving from its last compiled model (`stale`). See [package-versions.md](package-versions.md#refused-parts).",
   }),
   setting({
      key: "packageInlineFields",
      type: oneOf(["off", "on"]),
      default: "on",
      description:
         "on keeps the fields that moved off Package (buildPlan, secureGivens, embeddingIndex, the manifest-binding and serving fields) inline in a package response, marked deprecated; off leaves each where it now lives. A transition setting a later release turns off, then removes.",
      notes: "`on` or `off`: whether a package response carries the deprecated fields `api-doc.yaml` marks on `Package`, and a `GET /status` entry the whole package response. Off, each is read only at its own route: the serving and manifest-binding fields (`status`, `loaded`, `archiveStatus`, `servedRevision`, `sourceContentSha`, `manifestBindingStatus`, `manifestEntryCount`, `boundManifestUri`) at `GET …/packages/{pkg}/status`, `buildPlan` at `…/build-plan`, `embeddingIndex` at `…/embedding-index`, `classification` at `…/classification`, and `secureGivens` as each model's `givens[].secure` at `…/entities`. `warnings` and `exploresWarnings` stay on the package either way. A transition flag: a later release turns it off by default and the one after removes it with the fields, so move readers to the new locations now. Any other value fails startup.",
      // A transition setting, which the design gives no flag.
      noFlag: true,
      aliases: { env: ["PUBLISHER_PACKAGE_INLINE_FIELDS"] },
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
