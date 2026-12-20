// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The admin API's request validation: each body, name, limit and cursor a
 * catalog route takes, checked before anything reaches a catalog, and the
 * {@link CatalogAdminError} a refusal throws. Pure: no catalog, no session.
 */

import { sha256Hex } from "../address/digest";
import { reservedCatalogNameRefusal } from "../core/reserved_catalog_names";
import { containsStatementSeparator } from "../duckdb/single_select";
import type { LoadFormat, LoadOptions } from "./storage_table_load";

/** An admin refusal: its HTTP status, the machine-readable `reason`, the `detail` a caller can act on, and any response `headers`. */
export class CatalogAdminError extends Error {
   constructor(
      readonly status: number,
      readonly reason: string,
      message: string,
      readonly detail?: Record<string, unknown>,
      readonly headers?: Record<string, string>,
   ) {
      super(message);
   }
}

export const badRequest = (message: string) =>
   new CatalogAdminError(400, "INVALID_REQUEST", message);

export const IDENT = /^[A-Za-z_][A-Za-z0-9_]*$/;

/** DuckLake's interval spelling for `delete_older_than`, e.g. `1 day`, `12 hours`. */
const INTERVAL = /^(\d+) (second|minute|hour|day|week)s?$/;

/** The longest `Idempotency-Key`, as the v1 API allows. */
const MAX_IDEMPOTENCY_KEY = 255;

/** A table write's source, validated: one object under the catalog's data path. */
interface TableSource {
   uri: string;
   format: LoadFormat;
   options: LoadOptions;
}

function tableSource(value: unknown): TableSource {
   const source = value as Record<string, unknown> | undefined;
   if (!source || typeof source !== "object") {
      throw badRequest("'source' is required.");
   }
   onlyKeys(source, ["uri", "format", "options"]);
   if (typeof source.uri !== "string") {
      throw badRequest("'source.uri' is required.");
   }
   if (!["csv", "parquet", "xlsx", "json"].includes(String(source.format))) {
      throw badRequest("'source.format' must be csv, parquet, xlsx or json.");
   }
   const options = (source.options ?? {}) as LoadOptions;
   for (const key of Object.keys(options)) {
      if (!["header", "delimiter", "sheet", "skip"].includes(key)) {
         throw badRequest(`Unknown reader option '${key}'.`);
      }
   }
   return {
      uri: source.uri,
      format: source.format as LoadFormat,
      options,
   };
}

/** What a table PUT's body asks for: a copy of one object, or the definition of an empty table. */
type TableWrite = { source: TableSource } | { columnsFrom: TableDefinition };

/** The columns of a table a define creates, from the footers of `objects`; `key` is checked as a load's is. */
export interface TableDefinition {
   key: string[];
   objects: string[];
}

export function tableWrite(value: unknown): TableWrite {
   const body = value as Record<string, unknown> | undefined;
   if (!body || typeof body !== "object" || Array.isArray(body)) {
      throw badRequest("The request body must be a JSON object.");
   }
   onlyKeys(body, ["source", "columnsFrom"], "");
   if ((body.source === undefined) === (body.columnsFrom === undefined)) {
      throw badRequest(
         "The body takes exactly one of 'source' and 'columnsFrom'.",
      );
   }
   return body.columnsFrom === undefined
      ? { source: tableSource(body.source) }
      : { columnsFrom: tableDefinition(body.columnsFrom) };
}

function tableDefinition(value: unknown): TableDefinition {
   const definition = value as Record<string, unknown> | undefined;
   if (
      !definition ||
      typeof definition !== "object" ||
      Array.isArray(definition)
   ) {
      throw badRequest("'columnsFrom' must be an object.");
   }
   onlyKeys(definition, ["objects", "key"], "columnsFrom.");
   return {
      key: loadKey(definition.key),
      objects: loadObjects(definition.objects),
   };
}

/** An object may carry only its own shape's keys, as the spec's `additionalProperties: false` says; `prefix` is the path the refusal names them under. */
function onlyKeys(
   source: Record<string, unknown>,
   allowed: string[],
   prefix = "source.",
): void {
   for (const key of Object.keys(source)) {
      if (!allowed.includes(key)) {
         throw badRequest(`Unknown key '${prefix}${key}'.`);
      }
   }
}

const MAX_COMMIT_MESSAGE = 1024;
const MAX_AUTHOR = 255;
/** Key and cursor columns are lowercase identifiers; the load matches them to the objects' columns by name, ignoring case. */
const LOAD_COLUMN = /^[a-z_][a-z0-9_]*$/;
const MAX_LOAD_OBJECTS = 1000;
const MAX_LOAD_KEYS = 16;
const MAX_SCOPE_VALUES = 1000;

interface LoadRequest {
   commitMessage?: string;
   mode: "merge" | "replace";
   /** Empty for a keyless replace. */
   key: string[];
   objects: string[];
   cursor?: string;
   maxDeletedRows?: number;
   /** A merge only. */
   maxReplacedRows?: number;
   missingColumns?: "write_null" | "refuse";
   /** A keyed replace only. */
   scope?: { column: string; values: string[] };
   author?: string;
}

/** A load's request body, validated: every key allowed, each optional field checked and left absent when omitted, since a default hashed into the request would make a retry from before the field existed a different request. */
export function loadRequest(value: unknown): LoadRequest {
   const body = value as Record<string, unknown> | undefined;
   if (!body || typeof body !== "object" || Array.isArray(body)) {
      throw badRequest("The request body must be a JSON object.");
   }
   onlyKeys(
      body,
      [
         "commitMessage",
         "mode",
         "key",
         "objects",
         "cursor",
         "maxDeletedRows",
         "maxReplacedRows",
         "missingColumns",
         "scope",
         "author",
      ],
      "",
   );
   const { commitMessage, mode, cursor, maxDeletedRows, maxReplacedRows } =
      body;
   const message =
      commitMessage === undefined
         ? undefined
         : loadText(commitMessage, "commitMessage", MAX_COMMIT_MESSAGE);
   const author =
      body.author === undefined
         ? undefined
         : loadText(body.author, "author", MAX_AUTHOR);
   if (mode !== "merge" && mode !== "replace") {
      throw badRequest("'mode' must be 'merge' or 'replace'.");
   }
   const key = loadKey(body.key);
   if (mode === "merge" && key.length === 0) {
      throw badRequest("A merge needs a 'key'.");
   }
   optionalLimit(maxDeletedRows, "maxDeletedRows");
   if (maxReplacedRows !== undefined && mode === "replace") {
      throw badRequest("'maxReplacedRows' applies only to a merge.");
   }
   optionalLimit(maxReplacedRows, "maxReplacedRows");
   const { missingColumns } = body;
   if (
      missingColumns !== undefined &&
      missingColumns !== "write_null" &&
      missingColumns !== "refuse"
   ) {
      throw badRequest("'missingColumns' must be 'write_null' or 'refuse'.");
   }
   if (
      cursor !== undefined &&
      (typeof cursor !== "string" || !LOAD_COLUMN.test(cursor))
   ) {
      throw badRequest(
         "'cursor' must be a lowercase column name ([a-z_][a-z0-9_]*).",
      );
   }
   const scope = body.scope === undefined ? undefined : loadScope(body.scope);
   if (scope && (mode !== "replace" || key.length === 0)) {
      throw badRequest("'scope' applies only to a keyed replace.");
   }
   const objects = loadObjects(body.objects);
   return {
      ...(message !== undefined ? { commitMessage: message } : {}),
      mode,
      key,
      objects,
      ...(cursor !== undefined ? { cursor: cursor as string } : {}),
      ...(maxDeletedRows !== undefined
         ? { maxDeletedRows: maxDeletedRows as number }
         : {}),
      ...(maxReplacedRows !== undefined
         ? { maxReplacedRows: maxReplacedRows as number }
         : {}),
      ...(missingColumns !== undefined ? { missingColumns } : {}),
      ...(scope ? { scope } : {}),
      ...(author !== undefined ? { author } : {}),
   };
}

/** A commit message or an author: 1 to `max` characters, with no NUL and no statement separator. */
function loadText(value: unknown, what: string, max: number): string {
   if (
      typeof value !== "string" ||
      value === "" ||
      [...value].length > max ||
      value.includes("\0")
   ) {
      throw badRequest(
         `'${what}' must be 1 to ${max} characters, with no NUL.`,
      );
   }
   // runSQL splits on the separator even inside a literal, so such a text would fail every retry with a 500.
   if (containsStatementSeparator(value)) {
      throw badRequest(`'${what}' may not contain a statement separator.`);
   }
   return value;
}

/** A replace's `scope`: a column, and the values of it the replace makes the table equal to the objects among. */
function loadScope(value: unknown): { column: string; values: string[] } {
   const scope = value as Record<string, unknown> | undefined;
   if (!scope || typeof scope !== "object" || Array.isArray(scope)) {
      throw badRequest("'scope' must be an object.");
   }
   onlyKeys(scope, ["column", "values"], "scope.");
   const { column, values } = scope;
   if (typeof column !== "string" || !LOAD_COLUMN.test(column)) {
      throw badRequest(
         "'scope.column' must be a lowercase column name ([a-z_][a-z0-9_]*).",
      );
   }
   if (
      !Array.isArray(values) ||
      values.length === 0 ||
      values.length > MAX_SCOPE_VALUES ||
      values.some(
         (v) =>
            typeof v !== "string" ||
            v.includes("\0") ||
            containsStatementSeparator(v),
      )
   ) {
      throw badRequest(
         `'scope.values' must list 1 to ${MAX_SCOPE_VALUES} strings, with no NUL and no statement separator.`,
      );
   }
   return { column, values: values as string[] };
}

/** A load's or a define's `key`: empty when absent, never an empty list. */
function loadKey(value: unknown): string[] {
   const key = stringList(value, "key", MAX_LOAD_KEYS, LOAD_COLUMN) ?? [];
   if (value !== undefined && key.length === 0) {
      throw badRequest("'key' must list at least one column.");
   }
   return key;
}

/** A load's or a define's `objects`: at least one. */
function loadObjects(value: unknown): string[] {
   const objects = stringList(value, "objects", MAX_LOAD_OBJECTS);
   if (!objects || objects.length === 0) {
      throw badRequest("'objects' must list at least one object.");
   }
   return objects;
}

/** An optional list of distinct strings, at most `max` long, each matching `pattern` when given. */
function stringList(
   value: unknown,
   what: string,
   max: number,
   pattern?: RegExp,
): string[] | undefined {
   if (value === undefined) return undefined;
   if (
      !Array.isArray(value) ||
      value.length > max ||
      value.some(
         (v) =>
            typeof v !== "string" || v === "" || (pattern && !pattern.test(v)),
      ) ||
      new Set(value).size !== value.length
   ) {
      throw badRequest(
         `'${what}' must be a list of at most ${max} distinct ${pattern ? "lowercase column names ([a-z_][a-z0-9_]*)" : "object URIs"}.`,
      );
   }
   return value as string[];
}

/** The SHA-256 of an `Idempotency-Key`, which is all a load's record keeps of it: the key itself never reaches SQL text. */
export function idempotencyKeyDigest(
   key: string | undefined,
): string | undefined {
   if (key === undefined) return undefined;
   if (key === "" || key.length > MAX_IDEMPOTENCY_KEY) {
      throw badRequest(
         `'Idempotency-Key' must be 1 to ${MAX_IDEMPOTENCY_KEY} characters.`,
      );
   }
   return sha256Hex(key);
}

/** A page position as a list's `after`: opaque to the caller, a snapshot id to this server. */
export const encodeCursor = (snapshotId: number) =>
   Buffer.from(String(snapshotId)).toString("base64url");

export function decodeCursor(after: string): number {
   const id = /^[A-Za-z0-9_-]+$/.test(after)
      ? Buffer.from(after, "base64url").toString()
      : "";
   if (!/^\d{1,15}$/.test(id)) {
      throw badRequest("'after' is not a cursor this server returned.");
   }
   return Number(id);
}

export function identifier(value: unknown, what: string): string {
   if (typeof value !== "string" || !IDENT.test(value)) {
      throw badRequest(
         `'${what}' must be a plain identifier ([A-Za-z_][A-Za-z0-9_]*).`,
      );
   }
   return value;
}

/**
 * A catalog name the admin API attaches as: a plain identifier, and not a
 * catalog name DuckDB reserves. Refused before any Postgres lookup.
 */
export function attachableCatalogName(value: unknown, what: string): string {
   const name = identifier(value, what);
   const refusal = reservedCatalogNameRefusal(name, `'${what}'`);
   if (refusal !== undefined) throw badRequest(refusal);
   return name;
}

export function optionalLimit(
   value: unknown,
   what: string,
): number | undefined {
   if (value === undefined) return undefined;
   if (typeof value !== "number" || !Number.isSafeInteger(value) || value < 0) {
      throw badRequest(`'${what}' must be a non-negative integer.`);
   }
   return value;
}

export function optionalGrace(value: unknown): string | undefined {
   if (value === undefined) return undefined;
   if (typeof value !== "string" || !INTERVAL.test(value.trim())) {
      throw badRequest(
         "'fileDeletionGrace' must be an interval like '1 day' or '12 hours'.",
      );
   }
   return value.trim();
}
