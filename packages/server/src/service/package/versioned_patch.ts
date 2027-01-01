// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a PATCH of a package with published versions may carry. The route is
 * deprecated: a version's content is immutable, so only the changes that are
 * not content are kept (see PackageController.updateVersionedPackage). Clients
 * send whole objects, though, so a body that merely says what `latest`
 * already is must not be read as a change.
 *
 * What a field reads as when unset (the spec defaults, isUnset, isEmpty) is
 * shared with the PATCH of a package installed from a location
 * (service/package/package_patch.ts). How a sent value is compared differs, and
 * package_patch.ts's sameValue says why.
 */

import { redactLocation } from "../../redaction";
import { PACKAGE_FIELD_DEFAULTS, isEmpty, isUnset } from "./package_patch";

/** The fields a PATCH of a versioned package applies, rather than checks. */
const APPLIED_TO_A_VERSIONED_PACKAGE = new Set([
   "resource",
   "manifestLocation",
   "description",
]);

/**
 * The Package fields the spec declares read-only: ignored when a request
 * sends them back. They include a `?reload=true` response's receipt and the
 * fields 0.27.0 removed from a package response, which a client of an older
 * server may still echo, so a client that echoes either back changes nothing.
 */
const READ_ONLY_PACKAGE_FIELDS = new Set([
   "versionId",
   "latestVersion",
   "loaded",
   "archived",
   "exploresWarnings",
   "warnings",
   "accessRuleWarnings",
   "manifestBindingStatus",
   "manifestEntryCount",
   "boundManifestUri",
   "status",
   "buildPlan",
   "embeddingIndex",
   "boundManifestDigest",
   "classification",
   "secureGivens",
   "servedRevision",
   "sourceContentSha",
   "contentHash",
   "materializationSummary",
   "reloadMode",
]);

/**
 * Whether `sent` says only what `current` already is. An object is compared
 * on the fields it names, since a client generated from an older spec leaves
 * out the fields it does not know; below the top level an empty list or
 * object, and a null, mean empty, so they echo only an empty value.
 */
export function echoes(sent: unknown, current: unknown): boolean {
   if (isEmpty(sent)) return isEmpty(current);
   if (Array.isArray(sent)) {
      return (
         Array.isArray(current) &&
         current.length === sent.length &&
         sent.every((item, i) => echoes(item, current[i]))
      );
   }
   if (typeof sent === "object") {
      if (!current || typeof current !== "object" || Array.isArray(current)) {
         return false;
      }
      return Object.entries(sent as Record<string, unknown>).every(([k, v]) =>
         echoes(v, (current as Record<string, unknown>)[k]),
      );
   }
   return sent === current;
}

/**
 * Whether a PATCH's `location` names `recorded`, the location stored without its
 * userinfo, query and fragment. Compared redacted, so the echo of an answer is
 * the same; but an https location that carries a query is never the same
 * one: its signature cannot be told from a meaningful parameter (`?versionId=2`),
 * so a PATCH naming it is a different location, not a no-op. A `gs://`, `s3://`
 * or local location is recorded as written, a `?` in it included, so its exact
 * echo is the same.
 */
export function sameLocation(
   sent: string,
   recorded: string | null | undefined,
): boolean {
   if (sent === recorded) return true;
   const scope = { recorded: true };
   // The parser drops tabs and newlines and trims the ends, so a `?` or a scheme behind one is still read.
   const parsed = sent.replace(/[\t\n\r]/g, "").trim();
   if (/^https:/i.test(parsed) && parsed.includes("?")) return false;
   return redactLocation(sent, scope) === redactLocation(recorded ?? "", scope);
}

/**
 * The fields of a PATCH body that would change the package's `latest`
 * version, described now as `current`. Ignored: the fields the PATCH applies,
 * read-only fields, and a field left unset (see isUnset). `name` must be the
 * package's, and
 * `location` the one `latest` was published from. Any other field must echo
 * `latest`'s value (see echoes), or the spec's default for a field `latest`
 * leaves unset.
 */
export function changedFields(
   body: Record<string, unknown>,
   current: Record<string, unknown>,
   packageName: string,
   publishedFrom: string | null,
): string[] {
   return Object.entries(body)
      .filter(([key, value]) => {
         if (APPLIED_TO_A_VERSIONED_PACKAGE.has(key)) return false;
         if (READ_ONLY_PACKAGE_FIELDS.has(key)) return false;
         if (isUnset(value)) return false;
         if (key === "name") return value !== packageName;
         if (key === "location") {
            return (
               typeof value !== "string" || !sameLocation(value, publishedFrom)
            );
         }
         if (echoes(value, current[key])) return false;
         return !(
            isUnset(current[key]) && value === PACKAGE_FIELD_DEFAULTS[key]
         );
      })
      .map(([key]) => key);
}
