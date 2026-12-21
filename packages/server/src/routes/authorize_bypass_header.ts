// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { recordAuthorizeBypassPreviousSecret } from "../service/governance/authorize_metrics";
import { settings } from "../settings";
import { timingSafeEqual } from "node:crypto";
import { sha256Bytes } from "../service/address/digest";

/**
 * Request header carrying an authorize bypass, for trusted data-management
 * callers.
 *
 * A header rather than a `QueryRequest` field because a deployment fronting this
 * API generally reuses the same generated request schema for its own inbound
 * body, so a body field able to reach the worker would also be settable by that
 * deployment's external callers. Set on the client at construction, it never
 * passes through body conversion, so no caller body value can reach it.
 *
 * Lowercase because Node lowercases inbound header names.
 */
export const BYPASS_AUTHORIZE_HEADER = "x-publisher-bypass-authorize";

/**
 * Env var holding the shared secret a bypass request must present in
 * {@link BYPASS_AUTHORIZE_HEADER}. Unset means the bypass is unavailable.
 */
export const BYPASS_AUTHORIZE_SECRET_ENV = "PUBLISHER_AUTHORIZE_BYPASS_SECRET";

/**
 * Env var holding a second secret the header is also accepted with while
 * {@link BYPASS_AUTHORIZE_SECRET_ENV} rotates. Ignored while that is unset.
 */
export const BYPASS_AUTHORIZE_PREVIOUS_SECRET_ENV =
   "PUBLISHER_AUTHORIZE_BYPASS_SECRET_PREVIOUS";

/**
 * Minimal structural type the reader needs from an HTTP request. Narrower than
 * `express.Request` so tests can pass a bare object.
 */
export interface HeaderCarrier {
   headers: Record<string, string | string[] | undefined>;
}

/**
 * Compare two secrets without leaking their common prefix through timing.
 *
 * `timingSafeEqual` throws on a length mismatch, which would itself be an
 * oracle for the secret's length, so both sides are hashed to a fixed-width
 * digest first and the digests are compared.
 */
const secretsMatch = (presented: string, configured: string): boolean => {
   const digest = (value: string): Buffer => sha256Bytes(value);
   return timingSafeEqual(digest(presented), digest(configured));
};

/**
 * Read the authorize bypass off the request headers, returning `true` only when
 * the request presents the configured shared secret, or during a rotation the
 * previous one ({@link BYPASS_AUTHORIZE_PREVIOUS_SECRET_ENV}), and `undefined`
 * otherwise.
 *
 * FAIL-CLOSED: with {@link BYPASS_AUTHORIZE_SECRET_ENV} unset or blank there is
 * no value a caller could present, so every bypass request is refused. Header
 * presence alone must never suffice: anything that could reach this port could
 * then disable the author's `#(authorize)` gates.
 *
 * A non-`string` header also denies, which covers a duplicated header without a
 * special case: for a custom header Node joins duplicates into one
 * comma-separated string, not an array (the `string[]` arm of
 * {@link HeaderCarrier} is reachable only for `set-cookie`), and a joined value
 * cannot equal the secret.
 *
 * Deliberately does NOT consult the request body: a `bypassAuthorize` body field
 * is inert, which is what keeps the public request schema from becoming a
 * gate-disabling control.
 */
export const readBypassAuthorize = (req: HeaderCarrier): true | undefined => {
   const configured = settings.get("authorize.bypassSecret");
   if (!configured) {
      return undefined;
   }
   const raw = req.headers[BYPASS_AUTHORIZE_HEADER];
   if (typeof raw !== "string") {
      return undefined;
   }
   // Untrimmed: a secret is an exact value, and trimming would let a padded
   // variant authenticate. Both comparisons always run, so the time taken does
   // not say which secret a request matched.
   const current = secretsMatch(raw, configured);
   const previous = settings.get("authorize.bypassSecretPrevious");
   const matchesPrevious = previous ? secretsMatch(raw, previous) : false;
   if (current) return true;
   if (matchesPrevious) {
      recordAuthorizeBypassPreviousSecret();
      return true;
   }
   return undefined;
};
