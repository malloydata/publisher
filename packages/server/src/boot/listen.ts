// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type * as http from "http";
import { logger } from "../logger";
import { resolveBoundPort } from "./mcp_config";

const LONG_REQUEST_MS = 600_000;

/**
 * A query, a package load or a catalog file load can run for minutes, so every
 * listener keeps a request, its headers and an idle keep-alive open that long:
 * ten minutes, or `timeoutMs` where a listener's requests can run longer (the
 * admin listener's table copies, `admin.requestTimeoutMs`).
 */
export function longTimeouts<T extends http.Server>(
   server: T,
   timeoutMs: number = LONG_REQUEST_MS,
   options: { requestTimeoutMs?: number } = {},
): T {
   // The socket's inactivity timeout, which ends a request still running:
   // a listener whose requests may ask for longer passes that bound.
   server.timeout = options.requestTimeoutMs ?? timeoutMs;
   server.keepAliveTimeout = timeoutMs;
   server.headersTimeout = timeoutMs;
   return server;
}

/** What a query socket outlasts a query's own timeout by, so the query's own 504 is answered first. */
export const QUERY_SOCKET_MARGIN_MS = 30_000;

/**
 * The socket timeout of a listener that runs queries: long enough for the
 * longest timeout a request may ask for (`query.maxTimeoutMs`) and a margin,
 * never under `base` (ten minutes); `0` (no timeout) when `query.maxTimeoutMs`
 * sets no cap, since a request may then ask for any timeout.
 */
export function querySocketTimeoutMs(
   maxTimeoutMs: number,
   base: number = LONG_REQUEST_MS,
   margin: number = QUERY_SOCKET_MARGIN_MS,
): number {
   if (maxTimeoutMs === 0) return 0;
   return Math.min(2_147_483_647, Math.max(base, maxTimeoutMs + margin));
}

/**
 * Log `<label> listening at http://<host>:<port>` with the address really
 * bound, which is how a reader catches a mistyped host falling back to
 * 0.0.0.0, and the port read back, so port 0 reports the ephemeral one.
 * Returns that port.
 */
export function logListening(
   label: string,
   server: Pick<http.Server, "address">,
   requestedHost: string,
   requestedPort: number,
): number {
   const bound = server.address();
   const host =
      typeof bound === "object" && bound ? bound.address : requestedHost;
   const port = resolveBoundPort(bound, requestedPort);
   logger.info(
      `${label} listening at http://${host.includes(":") ? `[${host}]` : host}:${port}`,
   );
   return port;
}
