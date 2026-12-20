// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { Request, RequestHandler } from "express";
import rateLimit from "express-rate-limit";
import type { ErrorReason, ErrorRetry, ErrorScope } from "../errors";

/**
 * Probes, metrics and the server status are never limited: they answer the
 * orchestrator and the control plane, which must not be throttled by user
 * traffic sharing their bucket (behind a gateway, every client does).
 */
function isOperationalPath(req: Request): boolean {
   // Express routes the status path with any case and a trailing slash.
   const status = req.path.toLowerCase();
   return (
      req.path === "/metrics" ||
      req.path.startsWith("/health") ||
      status === "/api/v0/status" ||
      status === "/api/v0/status/"
   );
}

/**
 * Per-client request rate limiting for the REST app: `perMinute` requests per
 * client per minute (the `rateLimit` setting, `PUBLISHER_RATE_LIMIT`), and `0`,
 * its default, is no limit. The middleware is mounted either way so the limit
 * can be turned on with configuration alone.
 *
 * Clients are keyed by the socket's peer address. Behind a reverse proxy
 * every request arrives from the proxy, so all clients share one bucket:
 * rate-limit at the proxy in that deployment, or leave this off.
 */
export function rateLimitMiddleware(perMinute: number): RequestHandler {
   const enabled = perMinute > 0;
   return rateLimit({
      windowMs: 60_000,
      limit: enabled ? perMinute : Number.MAX_SAFE_INTEGER,
      standardHeaders: "draft-7",
      legacyHeaders: false,
      skip: (req) => !enabled || isOperationalPath(req),
      message: {
         code: 429,
         reason: "RATE_LIMITED" satisfies ErrorReason,
         // This server's own per-client bucket: retry once the minute rolls over.
         retry: "same_target" satisfies ErrorRetry,
         scope: "copy" satisfies ErrorScope,
         message: `Too many requests: this client exceeded ${perMinute} requests per minute.`,
      },
   });
}
