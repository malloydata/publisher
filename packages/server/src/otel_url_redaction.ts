// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { redactLocation } from "./redaction";

/** What the outgoing-request instrumentations override: the URL, without userinfo, query and fragment. */
export type RedactedUrlAttributes = {
   "url.full": string;
   "url.query": string;
};

/** Undici's `startSpanHook`: a download's URL can be a signed one, and the built-in `url.full` and `url.query` carry its query. */
export function undiciSpanAttributes(request: {
   origin?: string | URL;
   path?: string;
}): RedactedUrlAttributes {
   const full = new URL(request.path ?? "/", request.origin).toString();
   return { "url.full": redactLocation(full), "url.query": "" };
}

/** The http instrumentation's `startOutgoingSpanHook`, for the same reason (a download made with `https.request`). */
export function httpSpanAttributes(request: {
   protocol?: string | null;
   hostname?: string | null;
   host?: string | null;
   port?: string | number | null;
   path?: string | null;
}): RedactedUrlAttributes {
   const host = request.hostname ?? request.host ?? "localhost";
   const bracketed =
      host.includes(":") && !host.startsWith("[") ? `[${host}]` : host;
   const port = request.port ? `:${request.port}` : "";
   const full = `${request.protocol ?? "http:"}//${bracketed}${port}${request.path ?? "/"}`;
   return { "url.full": redactLocation(full), "url.query": "" };
}
