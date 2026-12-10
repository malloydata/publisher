// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { NextFunction, Request, RequestHandler, Response } from "express";

export type Refusal = "HOST_NOT_ALLOWED" | "CROSS_ORIGIN_REFUSED";

const LOOPBACK_HOSTS = ["localhost", "127.0.0.1", "[::1]"];

// A hostname (labels of letters, digits, `-`, `_`; no trailing dot) or a bracketed IPv6 literal: no scheme, port, path, or leading `.` or `*`.
const ENTRY = /^(?:[A-Za-z0-9_-]+(?:\.[A-Za-z0-9_-]+)*|\[[0-9A-Fa-f:.]+\])$/;

const HOST_ECHO_LIMIT = 100;

/** The hostname the URL parser reads from `host` (`name[:port]`), or null when `host` is anything more. */
function hostnameOf(host: string): string | null {
   // The URL parser strips tabs and newlines and would read them as part of a name.
   if (/\s/.test(host)) return null;
   try {
      const url = new URL(`http://${host}`);
      const bare =
         !url.username &&
         !url.password &&
         url.pathname === "/" &&
         !url.search &&
         !url.hash;
      return bare && url.hostname ? url.hostname : null;
   } catch {
      return null;
   }
}

function originOf(url: string): string | null {
   try {
      return new URL(url).origin;
   } catch {
      return null;
   }
}

/** An `admin.allowedHosts` entry in the form a request's Host is compared in; throws on one outside the grammar. */
export function normalizeAllowedHost(entry: string): string {
   const hostname = ENTRY.test(entry) ? hostnameOf(entry) : null;
   if (hostname === null) {
      throw new Error(
         `admin.allowedHosts: '${entry}' is not a hostname, IPv4 address or bracketed IPv6 address; give no scheme, port or path, and no leading '.' or '*'.`,
      );
   }
   return hostname;
}

/**
 * Answers only a Host that is loopback or in `allowedHosts` (port and case
 * ignored), and only a browser that is same-origin, through `refuse`, so a
 * DNS-rebinding or cross-origin page cannot reach what is behind it. A request
 * with no `Origin` and no `Sec-Fetch-Site` is not a browser's and passes.
 */
export function hostOriginGuard(
   allowedHosts: readonly string[],
   refuse: (
      req: Request,
      res: Response,
      reason: Refusal,
      message: string,
   ) => void,
): RequestHandler {
   const allowed = new Set([
      ...LOOPBACK_HOSTS,
      ...allowedHosts.map(normalizeAllowedHost),
   ]);
   return (req: Request, res: Response, next: NextFunction) => {
      // The raw header: X-Forwarded-Host is the caller's to set.
      const host = req.headers.host;
      const hostname = host === undefined ? null : hostnameOf(host);
      if (hostname === null || !allowed.has(hostname)) {
         refuse(
            req,
            res,
            "HOST_NOT_ALLOWED",
            `Host '${(host ?? "").slice(0, HOST_ECHO_LIMIT)}' is not allowed on this listener. Name it in admin.allowedHosts (PUBLISHER_ADMIN_ALLOWED_HOSTS).`,
         );
         return;
      }
      const origin = req.headers.origin;
      const siteMode = req.headers["sec-fetch-site"];
      if (
         (origin !== undefined &&
            originOf(origin) !== originOf(`${req.protocol}://${host}`)) ||
         (siteMode !== undefined &&
            siteMode !== "same-origin" &&
            siteMode !== "none")
      ) {
         refuse(
            req,
            res,
            "CROSS_ORIGIN_REFUSED",
            "This listener answers only same-origin browsers; a request from another origin is refused.",
         );
         return;
      }
      next();
   };
}
