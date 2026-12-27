<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# routes

## Purpose

The HTTP edge: the Express apps for the main API, the admin API and MCP, the `/api/v0` route table,
and each listener's guards. The main API sets the framing policy, rate-limits every route but the
health probes, `/metrics` and `/api/v0/status`, and under `role: build` answers only its route
allowlist; the admin API checks Host and Origin and refuses framing; MCP sets its CORS origins and
has none of the others. Routes translate HTTP into controller and use-case calls; they hold no
domain logic.
The API itself is [`docs/api-overview.md`](../../../../docs/api-overview.md).

## Interface

**Public files:** `admin.ts`, `app_services.ts`, `main_app.ts` and `mcp.ts`.

- [`main_app.ts`](./main_app.ts): `createMainApp`, every middleware and route table in serving order.
- [`admin.ts`](./admin.ts): `createAdminApp`, the admin listener's catalog API.
- [`mcp.ts`](./mcp.ts): `createMcpApp`, the `/mcp` endpoint and the one-package MCP URL.
- [`app_services.ts`](./app_services.ts): `AppServices` and `McpServices`, the controllers and
  use cases `boot/main_server.ts` builds once and hands to every adapter.

## Domain model

None of its own. Route parameters (environment, package, version, model path) are parsed into the
identifiers of `service/core/identity.ts`; errors map to status codes through `errors.ts`.

## Architecture

- [`api.ts`](./api.ts) is the `/api/v0` table; every JSON route goes through `apiRoute`
  ([`json_route.ts`](./json_route.ts)), which maps a thrown error and logs it once.
  [`versions.ts`](./versions.ts), [`data_apps.ts`](./data_apps.ts) and
  [`report_write.ts`](./report_write.ts) add their routes to it.
- Guards: [`host_origin_guard.ts`](./host_origin_guard.ts), [`frame_ancestors.ts`](./frame_ancestors.ts),
  [`rate_limit.ts`](./rate_limit.ts), [`role_guard.ts`](./role_guard.ts),
  [`starting_guard.ts`](./starting_guard.ts),
  [`authorize_bypass_header.ts`](./authorize_bypass_header.ts).
- Legacy surfaces: [`server-old.ts`](./server-old.ts) (`/projects` aliases) and
  [`legacy_package_name.ts`](./legacy_package_name.ts).
- The Console: [`spa.ts`](./spa.ts) and [`spa_fallback.ts`](./spa_fallback.ts), registered last.
- An adapter (R16): it reaches the environment through `service/server_root/environment_ports.ts`;
  R13 keeps it out of `storage/` but its mappers.

## Where to start reading

1. [`main_app.ts`](./main_app.ts)
2. [`api.ts`](./api.ts) and [`json_route.ts`](./json_route.ts)
3. [`mcp.ts`](./mcp.ts)
