// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The `publisher` connection type's registry entry: a connection to another
 * Publisher's connection, whose dialect and attributes are resolved at
 * runtime, so it has no static attributes.
 */

import type { Connection } from "@malloydata/malloy";
import { isAxiosError } from "axios";
import { settings } from "../../settings";
import type {
   ApiConnection,
   ApiSchema,
   ApiTable,
   ApiTableStats,
   ForwardedCollations,
   ConnectionDialect,
   CoreConnectionEntry,
   NamedConnection,
} from "./types";
import { COLLATION_READS, RELATION_KINDS, RELAYED_COLUMNS_CUT } from "./types";

export const PUBLISHER: ConnectionDialect<"publisher"> = Object.freeze({
   type: "publisher",
   attributes: undefined,
   validateShape: validatePublisherShape,
   coreEntry: buildPublisherEntry,
   introspector: Object.freeze({
      forwardsTableReads: true,
      schemas: getSchemasForPublisher,
      tables: (
         connection: ApiConnection,
         schemaName: string,
         _malloyConnection: Connection,
         tableNames?: string[],
      ) => listTablesForPublisher(connection, schemaName, tableNames),
      tableStats: tableStatsForPublisher,
      tableCollations: tableCollationsForPublisher,
   }),
});

function validatePublisherShape(connection: ApiConnection): void {
   // SSRF gate (default-deny, fail-closed). A `publisher` connection makes
   // THIS server issue outbound HTTP to a tenant-controlled `connectionUri`
   // (the query path in db-publisher and the introspection path in db_utils).
   // Intended for local `--watch-env` authoring, but an SSRF surface in a
   // hosted multi-tenant deployment, so it needs an explicit opt-in. Every
   // connection passes validateConnectionShape before it can be assembled,
   // queried, or introspected, so denying here shuts off all three.
   if (!settings.get("allow.proxyConnections")) {
      throw new Error(
         `Publisher proxy connection '${connection.name}' is disabled in this deployment. ` +
            `'publisher' connections make the server issue outbound requests to a configured connectionUri, ` +
            `which is only appropriate for local --watch-env authoring. ` +
            `Fix: set the environment variable PUBLISHER_ALLOW_PROXY_CONNECTIONS=true to enable them.`,
      );
   }
   const publisher = connection.publisherConnection;
   if (!publisher?.connectionUri) {
      throw new Error(
         `Invalid publisher connection '${connection.name}': missing connectionUri. ` +
            `Fix: { "name": "${connection.name}", "type": "publisher", ` +
            `"publisherConnection": { "connectionUri": "https://…/connections/${connection.name}", "accessToken": "<jwt>" } }`,
      );
   }
   // Reject a malformed connectionUri at config load: deep in the request
   // path the error can echo the raw value, leaking embedded credentials
   // (`redactUrlCredentials` returns an unparseable URI unchanged). Never
   // include the raw connectionUri in these messages; the scheme is safe.
   let parsedUri: URL;
   try {
      parsedUri = new URL(publisher.connectionUri);
   } catch {
      throw new Error(
         `Invalid publisher connection '${connection.name}': connectionUri is not a valid URL. ` +
            `Fix: set connectionUri to an absolute https URL like "https://…/connections/${connection.name}".`,
      );
   }
   if (parsedUri.protocol !== "http:" && parsedUri.protocol !== "https:") {
      throw new Error(
         `Invalid publisher connection '${connection.name}': connectionUri must use http or https (got '${parsedUri.protocol}'). ` +
            `Fix: set connectionUri to an absolute https URL like "https://…/connections/${connection.name}".`,
      );
   }
}

function buildPublisherEntry(connection: NamedConnection): CoreConnectionEntry {
   // connectionUri presence is validated by validateConnectionShape. The
   // proxied dataplane owns auth and read-only enforcement; PublisherConnection
   // itself does not reject writes. The dialect is the remote connection's,
   // resolved at runtime, so getStaticConnectionAttributes returns undefined.
   const publisher = connection.publisherConnection!;
   return {
      is: "publisher",
      connectionUri: publisher.connectionUri,
      accessToken: publisher.accessToken,
   };
}

/** What a running `cred dev` does with a new sign-in, and what to do without one. */
const CRED_RELOGIN =
   "a running `cred dev` hands this server the new token within a minute, otherwise restart `cred dev`";

/**
 * The error to raise in place of `error` when opening proxy connection `name`
 * failed because the remote Publisher answered 401 or 403, or undefined for
 * any other failure. The remote's answer arrives as an AxiosError whose
 * message is only "Request failed with status code 401", which names neither
 * the connection nor the fix. Neither the token nor the connectionUri is
 * quoted: the URI can embed credentials.
 */
export function refusedProxyCredentials(
   name: string,
   error: unknown,
): Error | undefined {
   const status = isAxiosError(error) ? error.response?.status : undefined;
   if (status === 401) {
      return new Error(
         `Connection "${name}": the remote Publisher refused this connection's access token (HTTP 401). ` +
            `For a Credible connection, your Credible sign-in has expired. ` +
            `Fix: run \`cred login\`; ${CRED_RELOGIN}.`,
         { cause: error },
      );
   }
   if (status === 403) {
      return new Error(
         `Connection "${name}": the remote Publisher does not allow this connection's access token to use it (HTTP 403). ` +
            `For a Credible connection, the account you signed in with has no access to this connection. ` +
            `Fix: get access to it, or run \`cred login\` as an account that has it; ${CRED_RELOGIN}.`,
         { cause: error },
      );
   }
   return undefined;
}

/** Abort introspection requests that hang instead of holding the slot open. */
const PUBLISHER_INTROSPECTION_TIMEOUT_MS = 60_000;

/**
 * Strip userinfo (`user:pass@`) from a URL before it reaches a log or error
 * message. `connectionUri` comes from config and may embed credentials; the
 * bearer token travels only in the header.
 */
function redactUrlCredentials(url: string): string {
   try {
      const parsed = new URL(url);
      parsed.username = "";
      parsed.password = "";
      return parsed.toString();
   } catch {
      // Unparseable: nothing to redact.
      return url;
   }
}

/**
 * Publisher proxy connections introspect against the remote dataplane, which
 * serves the same connection API, so discovery is a GET passthrough returning
 * the same Schema/Table shapes verbatim.
 *
 * `connectionUri` must point at the connection resource itself
 * (`.../connections/<name>`). This path appends `pathSuffix` to it verbatim,
 * while db-publisher's `PublisherConnection` rebuilds it through its generated
 * client, so the remote must serve both forms for the same connection.
 */
async function fetchFromPublisherDataplane<T>(
   connection: ApiConnection,
   pathSuffix: string,
   /** Most bytes of the answer read; absent, the whole answer. */
   maxBytes?: number,
   /** The caller's abort, besides the introspection timeout. */
   signal?: AbortSignal,
): Promise<T> {
   const publisher = connection.publisherConnection;
   // Type-narrowing guard only; the user-facing validation is
   // validateConnectionShape, which every connection passes first.
   if (!publisher?.connectionUri) {
      throw new Error(
         `Publisher connection "${connection.name}" is missing connectionUri`,
      );
   }
   const url = `${publisher.connectionUri.replace(/\/+$/, "")}${pathSuffix}`;
   const headers: Record<string, string> = {};
   if (publisher.accessToken) {
      headers["Authorization"] = `Bearer ${publisher.accessToken}`;
   }

   let response: Response;
   try {
      response = await fetch(url, {
         headers,
         signal: signal
            ? AbortSignal.any([
                 signal,
                 AbortSignal.timeout(PUBLISHER_INTROSPECTION_TIMEOUT_MS),
              ])
            : AbortSignal.timeout(PUBLISHER_INTROSPECTION_TIMEOUT_MS),
      });
   } catch (error) {
      // Network-level failure (no HTTP status). Never echo the token-bearing
      // header.
      const reason =
         (error as Error)?.name === "TimeoutError"
            ? `timed out after ${PUBLISHER_INTROSPECTION_TIMEOUT_MS}ms`
            : (error as Error).message;
      throw new Error(
         `Publisher dataplane request to ${redactUrlCredentials(url)} failed ` +
            `for connection "${connection.name}": ${reason}`,
         // Keeps fetch's socket code reachable, so a dataplane that refused
         // the connection answers 502 CONNECTION_FAILED rather than 500.
         { cause: error },
      );
   }

   if (!response.ok) {
      // Bounded: only its first bytes are read, for the message and the
      // not-served check; a longer body is cut, never read whole.
      const body = await boundedBody(response, ERROR_BODY_MAX_BYTES)
         .then((b) => b.text)
         .catch(() => "");
      throw new PublisherDataplaneError(
         `Publisher dataplane request to ${redactUrlCredentials(url)} failed ` +
            `(${response.status}): ${body.slice(0, 200)}`,
         response.status,
         body,
      );
   }
   return (
      maxBytes === undefined
         ? await response.json()
         : await boundedJson(response, maxBytes)
   ) as T;
}

/** A dataplane request the remote answered with an error status. */
class PublisherDataplaneError extends Error {
   constructor(
      message: string,
      readonly status: number,
      readonly body: string,
   ) {
      super(message);
   }
}

/** Most bytes of a remote's metadata answer read; a longer one is refused. */
const METADATA_MAX_BYTES = 1_000_000;

/** Most columns, and most characters of any string, a relayed answer keeps. */
const METADATA_MAX_COLUMNS = 10_000;
const METADATA_MAX_STRING = 1_000;

/** The statuses a relayed answer may carry. */
const STATUSES = new Set(["answered", "unsupported"]);

/** `value` if it is a string, cut to {@link METADATA_MAX_STRING}; else undefined. */
function boundedString(value: unknown): string | undefined {
   return typeof value === "string"
      ? value.slice(0, METADATA_MAX_STRING)
      : undefined;
}

/** `value` if it is a finite, non-negative integer; else undefined. */
function count(value: unknown): number | undefined {
   return typeof value === "number" && Number.isSafeInteger(value) && value >= 0
      ? value
      : undefined;
}

/** `value` as an ISO instant, or undefined when it is not one. */
function instant(value: unknown): string | undefined {
   const s = boundedString(value);
   return s !== undefined && !Number.isNaN(Date.parse(s)) ? s : undefined;
}

/** A relayed column, its documented fields type-checked, or undefined. */
function relayedColumn(value: unknown): Record<string, unknown> | undefined {
   if (value === null || typeof value !== "object" || Array.isArray(value)) {
      return undefined;
   }
   const c = value as Record<string, unknown>;
   const name = boundedString(c.name);
   const nativeType = boundedString(c.nativeType);
   if (name === undefined || nativeType === undefined) return undefined;
   const collation = c.collation === null ? null : boundedString(c.collation);
   return {
      name,
      nativeType,
      ...(collation !== undefined ? { collation } : {}),
      ...(c.storedAsDouble === true ? { storedAsDouble: true } : {}),
   };
}

/**
 * The collation fields of a remote's answer (`columns`, `defaultCollation`,
 * `collationUnsupported`, `relationKind`, `collationRead`), each
 * type-checked and bounded: `columns` an array of the documented column
 * shape, strings cut, `relationKind` one of {@link RELATION_KINDS},
 * `collationRead` one of {@link COLLATION_READS}. A field of another shape
 * is dropped, so nothing the remote sends can carry a row through. A column
 * the remote names with no native type (a record's member it read no type
 * for) is dropped too. When any column is dropped, or the list is longer
 * than {@link METADATA_MAX_COLUMNS}, the answer sets `collationUnsupported`
 * and its columns carry no collation, so it proves no table's collations.
 */
function relayedCollationFields(
   a: Record<string, unknown>,
): Record<string, unknown> {
   const out: Record<string, unknown> = {};
   const unsupportedCollation = boundedString(a.collationUnsupported);
   if (unsupportedCollation !== undefined) {
      out.collationUnsupported = unsupportedCollation;
   }
   if (RELATION_KINDS.some((k) => k === a.relationKind)) {
      out.relationKind = a.relationKind;
   }
   if (COLLATION_READS.some((r) => r === a.collationRead)) {
      out.collationRead = a.collationRead;
   }
   if (a.defaultCollation === null) out.defaultCollation = null;
   else if (boundedString(a.defaultCollation) !== undefined) {
      out.defaultCollation = boundedString(a.defaultCollation);
   }
   if (Array.isArray(a.columns)) {
      const columns = a.columns
         .slice(0, METADATA_MAX_COLUMNS)
         .map(relayedColumn)
         .filter((c) => c !== undefined);
      if (columns.length < a.columns.length) {
         // Some columns were cut or dropped, so a caller cannot see every
         // string's collation. Relay none, and say why: a missing collated
         // column would otherwise read as one that compares by bytes.
         out.columns = columns.map((c) => {
            const { collation, ...rest } = c;
            void collation;
            return rest;
         });
         if (Object.hasOwn(out, "defaultCollation")) {
            delete out.defaultCollation;
            out.collationUnsupported ??= RELAYED_COLUMNS_CUT;
         }
      } else {
         out.columns = columns;
      }
   }
   return out;
}

/** `answer` as an object, or an empty one. */
function objectOf(answer: unknown): Record<string, unknown> {
   return answer !== null &&
      typeof answer === "object" &&
      !Array.isArray(answer)
      ? (answer as Record<string, unknown>)
      : {};
}

/**
 * A remote's stats answer kept to its documented fields, each value
 * type-checked (counts as non-negative integers, strings bounded, the band
 * exactly `{low, high}`); a field of another shape is dropped.
 */
function relayedStats(answer: unknown, tablePath: string): ApiTableStats {
   const a = objectOf(answer);
   const out: Record<string, unknown> = {
      status:
         typeof a.status === "string" && STATUSES.has(a.status)
            ? a.status
            : "answered",
      resource: boundedString(a.resource) ?? tablePath,
      method: "host",
      asOf: instant(a.asOf) ?? new Date().toISOString(),
   };
   const reason = boundedString(a.reason);
   if (reason !== undefined) out.reason = reason;
   for (const key of ["rowCount", "bytes"] as const) {
      if (a[key] === null) out[key] = null;
      else if (count(a[key]) !== undefined) out[key] = count(a[key]);
   }
   if (a.lastModified === null) out.lastModified = null;
   else if (instant(a.lastModified) !== undefined) {
      out.lastModified = instant(a.lastModified);
   }
   const band = a.rowCountBand as Record<string, unknown> | null | undefined;
   if (
      band !== null &&
      typeof band === "object" &&
      count(band.low) !== undefined &&
      count(band.high) !== undefined
   ) {
      out.rowCountBand = { low: band.low, high: band.high };
   }
   return out as ApiTableStats;
}

/** The path of the remote's table resource, under its connection. */
function remoteTablePath(schemaName: string, tablePath: string): string {
   return `/schemas/${encodeURIComponent(schemaName)}/tables/${encodeURIComponent(tablePath)}`;
}

/**
 * A table's stats, forwarded to the remote connection's `stats` route over
 * the same path shape: the remote answers with its own credentials, and its
 * answer, read up to {@link METADATA_MAX_BYTES}, is relayed with
 * `method: "host"` ({@link relayedStats}). A remote that does not serve the
 * route (a 404 or 405 whose body is not JSON, as an unmatched route answers)
 * reads as `unsupported`; any other failure is relayed as a listing's is.
 */
async function tableStatsForPublisher(
   connection: ApiConnection,
   schemaName: string,
   tablePath: string,
   signal?: AbortSignal,
): Promise<ApiTableStats> {
   let answer: unknown;
   try {
      answer = await fetchFromPublisherDataplane<unknown>(
         connection,
         `${remoteTablePath(schemaName, tablePath)}/stats`,
         METADATA_MAX_BYTES,
         signal,
      );
   } catch (error) {
      if (notServed(error)) {
         return {
            status: "unsupported",
            reason: "The remote connection does not serve stats",
            resource: tablePath,
            method: "host",
            asOf: new Date().toISOString(),
         };
      }
      throw error;
   }
   return relayedStats(answer, tablePath);
}

/**
 * A table's columns with their collations, read from the remote's own table
 * route with `include=collations`, its answer read up to
 * {@link METADATA_MAX_BYTES} and only its collation fields relayed
 * ({@link relayedCollationFields}), with `method: "host"`. A remote whose
 * answer carries no collation fields (one that does not read the parameter)
 * reads as `collationUnsupported`.
 */
async function tableCollationsForPublisher(
   connection: ApiConnection,
   schemaName: string,
   tablePath: string,
): Promise<ForwardedCollations> {
   const a = objectOf(
      await fetchFromPublisherDataplane<unknown>(
         connection,
         `${remoteTablePath(schemaName, tablePath)}?include=collations`,
         METADATA_MAX_BYTES,
      ),
   );
   const fields = relayedCollationFields(a);
   const reported =
      fields.collationUnsupported !== undefined ||
      Object.hasOwn(fields, "defaultCollation");
   return {
      ...(reported
         ? fields
         : {
              collationUnsupported:
                 "The remote connection does not report collations",
           }),
      method: "host",
      asOf: instant(a.asOf) ?? new Date().toISOString(),
   } as ForwardedCollations;
}

/** Whether `error` is a remote's answer that it does not serve a route. */
function notServed(error: unknown): boolean {
   return (
      error instanceof PublisherDataplaneError &&
      (error.status === 404 || error.status === 405) &&
      !isJson(error.body)
   );
}

/** Whether `text` parses as JSON. */
function isJson(text: string): boolean {
   try {
      JSON.parse(text);
      return true;
   } catch {
      return false;
   }
}

/** Most bytes of a remote's error answer read, for its message. */
const ERROR_BODY_MAX_BYTES = 4096;

/**
 * Up to `maxBytes` of `response`'s body, and whether more followed: the
 * rest is never read (the stream is cancelled). A response with no stream
 * to read (a test double's) is read whole.
 */
async function boundedBody(
   response: Response,
   maxBytes: number,
): Promise<{ text: string; truncated: boolean }> {
   const reader = response.body?.getReader();
   if (!reader) return { text: await response.text(), truncated: false };
   const chunks: Uint8Array[] = [];
   let size = 0;
   for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      size += value.byteLength;
      if (size > maxBytes) {
         await reader.cancel().catch(() => undefined);
         chunks.push(value.subarray(0, value.byteLength - (size - maxBytes)));
         return {
            text: Buffer.concat(chunks).toString("utf8"),
            truncated: true,
         };
      }
      chunks.push(value);
   }
   return { text: Buffer.concat(chunks).toString("utf8"), truncated: false };
}

/**
 * `response`'s body as JSON, read up to `maxBytes`: a longer body is
 * refused before it is all read.
 */
async function boundedJson(
   response: Response,
   maxBytes: number,
): Promise<unknown> {
   // A response with no stream to read (a test double's) is read whole.
   if (!response.body) return response.json();
   const { text, truncated } = await boundedBody(response, maxBytes);
   if (truncated) {
      throw new Error(
         `The remote's answer is larger than ${maxBytes} bytes, which a metadata answer never is`,
      );
   }
   return JSON.parse(text);
}

async function getSchemasForPublisher(
   connection: ApiConnection,
): Promise<ApiSchema[]> {
   return fetchFromPublisherDataplane<ApiSchema[]>(connection, "/schemas");
}

async function listTablesForPublisher(
   connection: ApiConnection,
   schemaName: string,
   tableNames?: string[],
): Promise<ApiTable[]> {
   const tables = await fetchFromPublisherDataplane<ApiTable[]>(
      connection,
      `/schemas/${encodeURIComponent(schemaName)}/tables`,
   );
   if (!tableNames) {
      return tables;
   }
   // `tableNames` holds bare table names, but the remote qualifies `resource`
   // per its dialect, so match the last segment, the schema-stripped form, and
   // the full resource.
   const allowed = new Set(tableNames);
   const prefix = `${schemaName}.`;
   return tables.filter((table) => {
      const resource = table.resource ?? "";
      const schemaStripped = resource.startsWith(prefix)
         ? resource.slice(prefix.length)
         : resource;
      const bareName = resource.slice(resource.lastIndexOf(".") + 1);
      return (
         allowed.has(bareName) ||
         allowed.has(schemaStripped) ||
         allowed.has(resource)
      );
   });
}
