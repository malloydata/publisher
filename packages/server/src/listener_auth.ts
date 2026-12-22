// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Opt-in bearer-token authentication on every listener (REST, MCP, admin).
 *
 * With `auth.bearerTokens` (`PUBLISHER_AUTH_BEARER_TOKENS`) set, a request must
 * carry one of the configured tokens, as `Authorization: Bearer <token>` or as
 * `X-Publisher-Auth: <token>` (either one valid passes), or it is answered 401
 * with `reason: UNAUTHENTICATED`. The probes (`/health`, `/health/liveness`,
 * `/health/readiness`), CORS preflights (not on admin) and, with
 * `auth.metricsOpen`, `GET /metrics` are exempt; strict readiness names what
 * failed to load only to a request with a valid token (health.ts). The main API's
 * `GET /api/v0/status` answers a request with no credential at all (neither
 * header sent) with only `operationalState` and `redacted: true`; a request
 * that sends either header must match, or it is a 401 like any other route,
 * and with a match it gets the whole body.
 * An `X-Publisher-Auth` sent twice reaches here comma-joined and never
 * matches: it fails closed. Node keeps only the first of two `Authorization`
 * headers, so that one is checked. Unset, nothing changes.
 *
 * The token authenticates the caller in front of Publisher (a gateway, a
 * control plane, an agent's MCP client), not an end user: it is one shared
 * secret, or a short list of them while one rotates.
 */

import { timingSafeEqual } from "node:crypto";
import type { Request, RequestHandler, Response } from "express";
import type { ErrorReason } from "./errors";
import { logger } from "./logger";
import { sha256Bytes } from "./service/address/digest";
import { settings } from "./settings";

const PROBE_PATHS = new Set([
   "/health",
   "/health/liveness",
   "/health/readiness",
]);
export const STATUS_PATH = "/api/v0/status";

/**
 * The header a caller may carry the token in instead of `Authorization`, for
 * a gateway that already puts the end user's own credential there. Lowercase,
 * as Node delivers header names.
 */
export const LISTENER_AUTH_HEADER = "x-publisher-auth";

/** The headers that may carry the token, lowercase. */
const TOKEN_HEADERS = new Set(["authorization", LISTENER_AUTH_HEADER]);

/** The tokens `auth.bearerTokens` holds; empty when it is unset. */
export function configuredBearerTokens(): string[] {
   return parseBearerTokens(settings.get("auth.bearerTokens"));
}

/** Whether `/metrics` stays open while tokens are set (`auth.metricsOpen`). */
export function metricsOpen(): boolean {
   return settings.get("auth.metricsOpen");
}

/**
 * Say at startup that the check is on, with the token count, for every
 * process that mounts it, and warn when `callerHeader` names a header that
 * carries the token: the access record would hold the token as the caller.
 * Never logs a token. (A blank variable or file value reads as unset; the
 * settings warn of it: `blankWarning`.)
 */
export function logListenerAuthState(
   tokens: readonly string[],
   listeners: string,
): void {
   if (tokens.length > 0) {
      logger.info(
         `Token authentication is on (auth.bearerTokens, ${tokens.length} token(s)): every request to ${listeners} but the probes (and CORS preflights on the REST and MCP ports) must carry one of them, as Authorization: Bearer <token> or X-Publisher-Auth: <token>; GET /api/v0/status without either header answers only operationalState.`,
      );
      const callerHeader = settings.get("callerHeader");
      if (TOKEN_HEADERS.has(callerHeader.toLowerCase())) {
         logger.warn(
            `callerHeader is ${callerHeader}, a header that carries the listener token (auth.bearerTokens): each access record would hold the credential in that header (the token, or the end user's own) as its caller. Set callerHeader to the header your gateway puts the caller's identity in.`,
         );
      }
   }
}

export function parseBearerTokens(raw: string | undefined): string[] {
   if (!raw) return [];
   return raw
      .split(",")
      .map((token) => token.trim())
      .filter((token) => token.length > 0);
}

const digest = (value: string): Buffer => sha256Bytes(value);

/**
 * The token an `Authorization` header carries, or undefined. The scheme is
 * case-insensitive (RFC 7235); the token is taken exactly, untrimmed inside.
 */
export function presentedBearerToken(
   header: string | string[] | undefined,
): string | undefined {
   if (typeof header !== "string") return undefined;
   const match = /^Bearer +([^\s]+) *$/i.exec(header);
   return match?.[1];
}

/**
 * Whether `presented` is one of `tokens`. Every configured token is compared,
 * each as a fixed-width digest with `timingSafeEqual`, so neither a common
 * prefix, a length nor which token matched shows in the time taken.
 */
export function bearerTokenMatches(
   presented: string | undefined,
   tokenDigests: readonly Buffer[],
): boolean {
   // An absent token is compared too, against a value no token can be, so a
   // request without one takes the same path.
   const candidate = digest(presented ?? "\u0000");
   let matched = false;
   for (const expected of tokenDigests) {
      if (timingSafeEqual(candidate, expected) && presented !== undefined) {
         matched = true;
      }
   }
   return matched;
}

/**
 * Whether a request carries one of `tokens`, in either header. Both are always
 * compared, so the time taken does not say which matched. An `Authorization`
 * value that is not a listener token (the end user's own credential) refuses
 * nothing.
 */
export function tokenCheck(
   tokens: readonly string[],
): (req: Request) => boolean {
   const tokenDigests = tokens.map(digest);
   return (req) => {
      const viaBearer = bearerTokenMatches(
         presentedBearerToken(req.headers.authorization),
         tokenDigests,
      );
      const own = req.headers[LISTENER_AUTH_HEADER];
      const viaHeader = bearerTokenMatches(
         typeof own === "string" ? own : undefined,
         tokenDigests,
      );
      return viaBearer || viaHeader;
   };
}

/** A CORS preflight: it carries no credential by design and reads nothing. */
function isPreflight(req: Request): boolean {
   return (
      req.method === "OPTIONS" &&
      req.headers.origin !== undefined &&
      req.headers["access-control-request-method"] !== undefined
   );
}

/** Where the middleware marks a status request that sent no credential. */
const STATUS_REDACTED = "publisherStatusRedacted";

/**
 * Whether `GET /api/v0/status` must answer with the reduced body: tokens are
 * set and the request sent neither credential header.
 */
export function isStatusRedacted(res: Response): boolean {
   return res.locals[STATUS_REDACTED] === true;
}

/**
 * Whether a request sends a credential, valid or not: any `Authorization` or
 * `X-Publisher-Auth` header at all. One that does must match; it is never
 * answered the reduced status body, which a caller could misread.
 */
function sendsCredential(req: Request): boolean {
   return (
      req.headers.authorization !== undefined ||
      req.headers[LISTENER_AUTH_HEADER] !== undefined
   );
}

export interface ListenerAuthOptions {
   /**
    * Answer `GET /api/v0/status` without a token, reduced (the main API
    * only): see {@link isStatusRedacted}.
    */
   exemptStatus?: boolean;
   /** Also exempt `GET /metrics` (`auth.metricsOpen`). */
   exemptMetrics?: boolean;
   /** Exempt CORS preflights; off for a listener that serves no CORS (admin). */
   exemptPreflight?: boolean;
   /**
    * Log each 401 at `warn` (method and path, never the header). For a
    * listener whose own request log does not see the refusal.
    */
   logRefusals?: boolean;
}

/**
 * Whether a request may pass without a token. Paths match exactly. The status
 * path, which passes only without a credential, is decided in the middleware.
 */
export function isExemptRequest(
   req: Request,
   { exemptPreflight = true, exemptMetrics = false }: ListenerAuthOptions = {},
): boolean {
   if (exemptPreflight && isPreflight(req)) return true;
   if (req.method !== "GET" && req.method !== "HEAD") return false;
   return (
      PROBE_PATHS.has(req.path) || (exemptMetrics && req.path === "/metrics")
   );
}

function isStatusRequest(req: Request): boolean {
   return (
      (req.method === "GET" || req.method === "HEAD") &&
      req.path === STATUS_PATH
   );
}

export const UNAUTHENTICATED_MESSAGE =
   "This server requires a token: send it in the Authorization header, scheme Bearer, or in X-Publisher-Auth.";

/**
 * The middleware, mounted first on each listener's app. With no tokens it is
 * a pass-through, so it can be mounted unconditionally.
 */
export function listenerAuthMiddleware(
   tokens: readonly string[],
   options: ListenerAuthOptions = {},
): RequestHandler {
   if (tokens.length === 0) {
      return function listenerAuth(_req, _res, next) {
         next();
      };
   }
   const carriesToken = tokenCheck(tokens);
   return function listenerAuth(req, res, next) {
      if (options.exemptStatus && isStatusRequest(req)) {
         // The body depends on the credential sent, so no cache may keep
         // either form and hand it to another caller.
         res.setHeader("Cache-Control", "no-store");
         // No credential: the reduced body. Any credential is checked below.
         if (!sendsCredential(req)) {
            res.locals[STATUS_REDACTED] = true;
            return next();
         }
      } else if (isExemptRequest(req, options)) {
         return next();
      }
      if (carriesToken(req)) return next();
      if (options.logRefusals) {
         logger.warn("Request refused: no valid token", {
            method: req.method,
            path: req.path,
            status: 401,
         });
      }
      res.setHeader("WWW-Authenticate", 'Bearer realm="publisher"');
      res.status(401).json({
         code: 401,
         reason: "UNAUTHENTICATED" satisfies ErrorReason,
         message: UNAUTHENTICATED_MESSAGE,
      });
   };
}
