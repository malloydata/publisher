// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Express-facing wrappers around `query_param_utils` (which must stay
 * import-free), shared so the modern and legacy route sets cannot drift.
 */

import type { Request } from "express";
import { BadRequestError, PackageVersionError } from "../errors";
import {
   invalidBooleanMessage,
   invalidIntegerMessage,
   invalidLimitMessage,
   parseBooleanParam,
   parseIntegerParam,
   parseLimitParam,
} from "../query_param_utils";
import { VersionRef } from "../service/core/identity";
import { isLegacyManifestPatch } from "./legacy_package_name";
import { LATEST_VERSION_ALIAS } from "../service/core/version_id";

/**
 * Read a boolean query param, keeping absent distinct from `false`, and throw
 * a {@link BadRequestError} for an unusable value. Only for params that need
 * the distinction; otherwise use {@link booleanParam}.
 */
export function optionalBooleanParam(
   req: Pick<Request, "query" | "path" | "method">,
   name: string,
): boolean | undefined {
   const raw = req.query[name];
   const parsed = parseBooleanParam(raw);
   if (!parsed.ok) {
      throw new BadRequestError(
         invalidBooleanMessage(name, raw, req.method, req.path),
      );
   }
   return raw === undefined ? undefined : parsed.value;
}

/**
 * A list route's `limit`, or undefined when none was asked for. A value the
 * API spec does not allow (an integer of at least 1) is a 400, never an
 * unbounded list (`?limit=abc`) or an empty one (`?limit=0`).
 */
export function limitParam(
   req: Pick<Request, "query" | "path" | "method">,
): number | undefined {
   const parsed = parseLimitParam(req.query.limit);
   if (!parsed.ok) {
      throw new BadRequestError(
         invalidLimitMessage(req.query.limit, req.method, req.path),
      );
   }
   return parsed.value;
}

/**
 * A list route's `offset`, or undefined when none was asked for. A value that
 * is not a whole number of 0 or more is a 400 quoting it, never the first page.
 */
export function offsetParam(
   req: Pick<Request, "query" | "path" | "method">,
): number | undefined {
   const parsed = parseIntegerParam(req.query.offset);
   if (!parsed.ok) {
      throw new BadRequestError(
         invalidIntegerMessage(
            "offset",
            req.query.offset,
            req.method,
            req.path,
         ),
      );
   }
   return parsed.value;
}

/** Read a boolean query param (absent is `false`); throw a 400 for an unusable value. */
export function booleanParam(
   req: Pick<Request, "query" | "path" | "method">,
   name: string,
): boolean {
   return optionalBooleanParam(req, name) ?? false;
}

/**
 * `includeHiddenFilesAndSources`, which lists, reads and runs what a package's
 * `index.malloy` hides. `allowed` is the `rest.includeHiddenFilesAndSources`
 * setting: off, a `true` is a 400 naming it rather than silently dropped, so a
 * caller expecting the hidden files learns why it would not get them. `false`
 * and no value always pass.
 */
export function includeHiddenParam(
   req: Pick<Request, "query" | "path" | "method">,
   allowed: boolean,
): boolean {
   const name = "includeHiddenFilesAndSources";
   const value = optionalBooleanParam(req, name) ?? false;
   if (value && !allowed) {
      throw new BadRequestError(
         `${name}=true is refused on ${req.method} ${req.path}: this server ` +
            `does not accept it. It shows what a package's index.malloy hides, ` +
            `so it is off unless the server runs with ` +
            `rest.includeHiddenFilesAndSources ` +
            `(PUBLISHER_REST_INCLUDE_HIDDEN_FILES_AND_SOURCES=true). ` +
            `Omit the parameter to read the package's published surface.`,
      );
   }
   return value;
}

/**
 * Refuse `reload` (any value) on a collection route, naming the
 * single-resource route that honors it. Ignoring it would answer 200 with the
 * list, which reads as a reload that worked.
 */
export function assertNoCollectionReload(
   req: Pick<Request, "query">,
   perResourceRoute: string,
): void {
   if (req.query.reload === undefined) return;
   throw new BadRequestError(
      `Reload recompiles one named resource, and this endpoint lists them. ` +
         `Use GET ${perResourceRoute}?reload=true instead.`,
   );
}

/**
 * Refuse `reload` on one environment, any value but `false`: 0.27.0 removed
 * the environment reload, which re-read the config file's environment block.
 * `reload=false` asks for nothing and is accepted, as the SDK sends it.
 */
export function assertNoEnvironmentReload(req: Pick<Request, "query">): void {
   if (req.query.reload === undefined || req.query.reload === "false") return;
   throw new BadRequestError(
      "Environment reload was removed in 0.27.0. To pick up a package's " +
         "changed files, reload the package: GET " +
         "/api/v0/environments/{environmentName}/packages/{packageName}?reload=true. " +
         "A changed publisher.config.json is read when the server starts.",
   );
}

/** Refuse `dryRun` on a write that has no dry run: ignoring it would do the real write. `dryRun=false` asks for nothing and is accepted, and a read ignores it. */
export function assertNoDryRun(req: Request): void {
   if (req.method === "GET" || req.method === "HEAD") return;
   if (req.query.dryRun === undefined || req.query.dryRun === "false") return;
   // What the caller sent: a combined package name's request was rewritten.
   const method = isLegacyManifestPatch(req) ? "PATCH" : req.method;
   throw new BadRequestError(
      `dryRun is not supported on ${method} ${req.originalUrl.split("?")[0]}: ` +
         "only POST /api/v0/environments, " +
         "PATCH /api/v0/environments/{environmentName} and " +
         "POST /api/v0/environments/{environmentName}/packages take it.",
   );
}

/**
 * Refuse `dropTables` on a materialization delete, in any value. A delete is
 * record-only: it never drops a table, and the caller drops the tables it
 * wants gone through the connection. `true` gets its own message, since
 * ignoring it would answer 204 to a caller who believes its tables went with
 * the record. Any other value, `false` included (removed in 0.27.0), is
 * refused with a fix that omits the parameter: the malformed-boolean message
 * would suggest `dropTables=true`, which is refused too, and a client
 * following it would loop.
 */
export function assertNoDropTables(
   req: Pick<Request, "query" | "path" | "method">,
): void {
   const raw = req.query.dropTables;
   if (raw === undefined) return;
   const parsed = parseBooleanParam(raw);
   if (parsed.ok && parsed.value) {
      throw new BadRequestError(
         "dropTables=true is no longer supported: deleting a materialization " +
            "is record-only and never drops a table. Delete without dropTables, " +
            "and drop any table you want gone yourself through its connection, " +
            "after checking that no remaining run, of any version, names a table " +
            "with that name in any place.",
      );
   }
   if (parsed.ok) {
      throw new BadRequestError(
         `dropTables=false was removed in 0.27.0: a materialization delete is ` +
            `record-only and takes no dropTables. Fix: ${req.method} ${req.path} ` +
            `(omit dropTables).`,
      );
   }
   throw new BadRequestError(
      `Invalid dropTables value ${JSON.stringify(raw)}: a materialization ` +
         `delete is record-only and takes no dropTables. Fix: ` +
         `${req.method} ${req.path} (omit dropTables).`,
   );
}

/**
 * The version a package route names in its query string (`?versionId=`),
 * parsed once here; absent means `latest`. Never throws: a malformed value is
 * refused only where versions are consulted (see {@link VersionRef}).
 */
export function versionRefOf(req: Pick<Request, "query">): VersionRef {
   return VersionRef.parse(req.query.versionId);
}

/**
 * Refuse a version on a package listing. Listing is not package-scoped and
 * takes no version. An empty one is what a proxy forwarding a page's query
 * string may send: no version. `latest` is what the listing answers with
 * anyway.
 *
 * Takes the raw value, not a {@link VersionRef}: a malformed versionId is
 * refused here too, which parsing would defer.
 */
export function assertListingTakesNoVersionId(versionId: unknown): void {
   if (versionId && versionId !== LATEST_VERSION_ALIAS) {
      throw new BadRequestError(
         "A package listing takes no versionId: it lists every package, each as its latest version. Read one version with GET .../packages/{packageName}?versionId=.",
      );
   }
}

/**
 * The version a request names in its body or its URL (`?versionId=`): the
 * body's when it names one, else the URL's, else undefined. Both may be given
 * only if they agree; an empty value names none.
 */
function bodyOrUrlVersionId(req: Pick<Request, "body" | "query">): unknown {
   const fromBody = req.body?.versionId;
   const fromUrl = req.query.versionId;
   const named = (value: unknown) =>
      value !== undefined && value !== null && value !== "";
   if (named(fromBody) && named(fromUrl) && fromBody !== fromUrl) {
      throw new PackageVersionError(
         "VERSION_ID_INVALID",
         "The body and the URL name different versions; name one, or the same one.",
      );
   }
   if (named(fromBody)) return fromBody;
   return named(fromUrl) ? fromUrl : undefined;
}

/**
 * The version a model query names: in the body, or in the URL as on every
 * other package route. Both may be given only if they agree.
 */
export function queryVersionRefOf(
   req: Pick<Request, "body" | "query">,
): VersionRef {
   return VersionRef.parse(bodyOrUrlVersionId(req));
}

/**
 * A materialization create's body, carrying the version its URL names when
 * the body names none. Both may be given only if they agree, as on a model
 * query; the controller checks the value itself.
 */
export function createBodyWithVersionId(
   req: Pick<Request, "body" | "query">,
): Record<string, unknown> {
   const body = (req.body || {}) as Record<string, unknown>;
   const versionId = bodyOrUrlVersionId(req);
   return versionId === undefined ? body : { ...body, versionId };
}

/**
 * Read a list-valued `include` query param (`include=a,b`): each part must be
 * one of `allowed`, and the param must appear at most once. Anything else is
 * a {@link BadRequestError} quoting the value, so a misspelled part never
 * reads as an empty include. Absent is the empty set.
 */
export function includeParam<T extends string>(
   req: Pick<Request, "query" | "path" | "method">,
   allowed: readonly T[],
   name = "include",
): ReadonlySet<T> {
   const raw = req.query[name];
   if (raw === undefined) return new Set();
   if (typeof raw !== "string") {
      throw new BadRequestError(
         `${req.method} ${req.path}: '${name}' may be given once, as a comma-separated list of ${allowed.join(", ")}.`,
      );
   }
   const parts = raw.split(",").map((part) => part.trim());
   const unknown = parts.filter(
      (part) => !(allowed as readonly string[]).includes(part),
   );
   if (unknown.length > 0) {
      throw new BadRequestError(
         `${req.method} ${req.path}: '${name}=${raw}' names ${unknown.map((u) => `'${u}'`).join(", ")}; it takes ${allowed.join(", ")}.`,
      );
   }
   return new Set(parts as T[]);
}
