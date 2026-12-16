// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { NextFunction, Request, RequestHandler, Response } from "express";
import type { TLSSocket } from "tls";

export const REFUSAL_REASONS = [
   "HOST_NOT_ALLOWED",
   "CROSS_ORIGIN_REFUSED",
] as const;
export type Refusal = (typeof REFUSAL_REASONS)[number];

const LOOPBACK_NAMES: readonly string[] = ["localhost", "[::1]"];

/** `localhost`, `[::1]` or any address in 127.0.0.0/8, as the URL parser spells a hostname. */
const isLoopbackName = (name: string): boolean =>
   LOOPBACK_NAMES.includes(name) || /^127\.\d+\.\d+\.\d+$/.test(name);

// A hostname (labels of letters, digits, `-`, `_`; no trailing dot) or a bracketed IPv6 literal: no scheme, port, path, or leading `.` or `*`.
const ENTRY = /^(?:[A-Za-z0-9_-]+(?:\.[A-Za-z0-9_-]+)*|\[[0-9A-Fa-f:.]+\])$/;

/** The hostname the URL parser reads from `host` (`name[:port]`), or null when it adds userinfo, a path beyond `/`, or query or fragment text. */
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

/** Whether a bind address (no port; bare IPv6 allowed) is one the guard answers without a list. */
export function isLoopbackHost(host: string): boolean {
   const name = hostnameOf(
      host.includes(":") && !host.startsWith("[") ? `[${host}]` : host,
   );
   return name !== null && isLoopbackName(name);
}

/** Whether a request's `Host` names an IPv4 address or a bracketed IPv6 one: a DNS-rebinding page's Host is a name it controls, never a literal. */
export function isIpLiteralHost(host: string | undefined): boolean {
   const name = host === undefined ? null : hostnameOf(host);
   return (
      name !== null &&
      (name.startsWith("[") || /^\d+\.\d+\.\d+\.\d+$/.test(name))
   );
}

/** A `setting` entry in the form a request's Host is compared in; throws on one outside the grammar. */
export function normalizeAllowedHost(entry: string, setting: string): string {
   const hostname = ENTRY.test(entry) ? hostnameOf(entry) : null;
   // The URL parser reads `10.0.5` as 10.0.0.5 and `0` as 0.0.0.0, so a name it rewrites is refused, not allowed as another address.
   const rewritten = !entry.startsWith("[") && hostname !== entry.toLowerCase();
   if (hostname === null || rewritten) {
      throw new Error(
         `${setting}: '${entry}' is not a hostname, IPv4 address or bracketed IPv6 address; give no scheme, port or path, and no leading '.' or '*'.`,
      );
   }
   return hostname;
}

/**
 * `allowedHosts` are already through {@link normalizeAllowedHost}. A request with neither `Origin` nor `Sec-Fetch-Site` is not a browser's, so scripts and the control plane pass.
 * A refusal's message is fixed text: the request's `Host` is the caller's to write.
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
   const allowed = new Set(allowedHosts);
   return (req: Request, res: Response, next: NextFunction) => {
      // The raw header: X-Forwarded-Host is the caller's to set.
      const host = req.headers.host;
      const parsed = host === undefined ? null : hostnameOf(host);
      // The absolute form of a name ends in a dot; configured entries never do.
      const hostname = parsed?.endsWith(".") ? parsed.slice(0, -1) : parsed;
      if (
         hostname === null ||
         !(isLoopbackName(hostname) || allowed.has(hostname))
      ) {
         refuse(
            req,
            res,
            "HOST_NOT_ALLOWED",
            "The Host header is not allowed on this listener.",
         );
         return;
      }
      // Not `req.protocol`: a later trust-proxy setting would let X-Forwarded-Proto count.
      const scheme = (req.socket as Partial<TLSSocket>).encrypted
         ? "https"
         : "http";
      const origin = req.headers.origin;
      const siteMode = req.headers["sec-fetch-site"];
      if (
         (origin !== undefined &&
            originOf(origin) !== originOf(`${scheme}://${host}`)) ||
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
