// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An extract whose origin is a `publisher` proxy is described by the
 * remote: the proxy resolves to the connection it proxies, and that
 * connection's own describe (Postgres, BigQuery, DuckDB, as its type
 * decides) runs there, through the remote's
 * `POST {connectionUri}/extractDescribe`. The answer is the remote's
 * `ExtractDescription`, judged there under the same options, relayed with
 * its documented fields only, each checked and bounded, so a remote cannot
 * hand this server a finding, edit or type it would not produce itself:
 *
 * - only the columns this server asked about, and paths under them;
 * - an edit's expression only as this server writes a cast of that column:
 *   its head, then a cast type one of this server's describers declares
 *   (`OriginDescriber.castTypes`), or a template one declares
 *   (`OriginDescriber.templates`); every relayed fix needs confirmation,
 *   whatever the remote says;
 * - a comparison kind beyond bytewise, order, equality and unknown only
 *   when a describer reports it (`OriginDescriber.comparisons`);
 * - a finding of a code this server's describe reports
 *   ({@link DESCRIBE_REPORTS});
 * - every location, edit and notice names the target and file this server
 *   sent;
 * - at most {@link ANSWER_MAX_BYTES} of answer read, and no redirect
 *   followed;
 * - an error relayed as a fixed message per class (could not connect, the
 *   remote refused the query, the remote answered a status, the answer is
 *   not a description), its detail logged here, never handed on.
 *
 * On a host the proxy is the remote connection itself, so a local plan
 * that describes through it describes exactly as the host does.
 *
 * The proxy's dataset identity is the hash of its `connectionUri`
 * (`extract_connection_identity.ts`), not the remote connection's own
 * identity, so a local plan's address does not equal the host's: carrying
 * the remote's identity in this route's answer is owed.
 */

import type { Connection } from "@malloydata/malloy";
import type { components } from "../../api";
import { logger } from "../../logger";
import { connectionConfigOf } from "../connection_type";
import { duckdbDecimal } from "../materialization/domain/native_type";
import type { ExtractDescribeRequest } from "./describe_request";
import {
   type DescribeDeadline,
   DescribeTimeoutError,
} from "./describe_timeout";
import { duckdbOriginType, TO_VARCHAR } from "./duckdb_describe";
import { type DuckdbType, parseDuckdbType } from "./duckdb_type";
import {
   type CastFamily,
   castHead,
   columnCode,
   duckdbTypeOf as serializedType,
} from "./extract_types";
import {
   COMPARE_EXACT_NOTE,
   DESCRIBE_REPORTS,
   targetFields,
} from "./extract_findings";
import type {
   ExtractEdit,
   ExtractFinding,
   ExtractFindingCode,
   ExtractFix,
   ExtractNotice,
} from "./extract_findings";
import type {
   ExtractDescribedColumn,
   ExtractDescription,
   ExtractStringPath,
   TextComparison,
} from "./extract_types";

type ApiConnection = components["schemas"]["Connection"];

/** Most bytes of a remote's answer read. */
const ANSWER_MAX_BYTES = 4_000_000;
/** Most entries of any list, and characters of any string, relayed. */
const MAX_ITEMS = 10_000;
const MAX_STRING = 4_000;

/** The codes a relayed finding may carry: every describe's, never a build's. */
const FINDING_CODES = new Set<string>(
   (Object.keys(DESCRIBE_REPORTS) as ExtractFindingCode[]).filter(
      (c) => DESCRIBE_REPORTS[c],
   ),
);

class BadAnswer extends Error {}

/** At most `n` characters of `text`, for a message. */
function clipped(text: string, n = 80): string {
   return text.length > n ? `${text.slice(0, n)}…` : text;
}

function str(v: unknown, what: string): string {
   if (typeof v !== "string") throw new BadAnswer(`${what} is not a string`);
   return v.slice(0, MAX_STRING);
}

function optStr(v: unknown, what: string): string | undefined {
   return v === undefined ? undefined : str(v, what);
}

function list(v: unknown, what: string): unknown[] {
   if (!Array.isArray(v)) throw new BadAnswer(`${what} is not a list`);
   if (v.length > MAX_ITEMS) throw new BadAnswer(`${what} is too long`);
   return v;
}

function obj(v: unknown, what: string): Record<string, unknown> {
   if (!v || typeof v !== "object" || Array.isArray(v)) {
      throw new BadAnswer(`${what} is not an object`);
   }
   return v as Record<string, unknown>;
}

function comparison(
   v: unknown,
   comparisons: readonly string[],
): TextComparison {
   const c = obj(v, "a comparison");
   switch (c.kind) {
      case "bytewise":
         return { kind: "bytewise" };
      case "order":
         return { kind: "order", collation: str(c.collation, "a collation") };
      case "equality":
      case "unknown":
         return { kind: c.kind, reason: str(c.reason, "a reason") };
   }
   if (c.kind === "unsupported" && comparisons.includes("unsupported")) {
      return {
         kind: "unsupported",
         collation: str(c.collation, "a collation"),
      };
   }
   // An open set: a kind no describer here reports reads as unknown.
   return {
      kind: "unknown",
      reason:
         optStr(c.reason, "a reason") ??
         "the remote reports a comparison this server does not know",
   };
}

/** DuckDB types a describe can map a column to (with DECIMAL, lists and structs). */
const DUCKDB_TYPES = new Set([
   "BOOLEAN",
   "TINYINT",
   "SMALLINT",
   "INTEGER",
   "BIGINT",
   "HUGEINT",
   "UTINYINT",
   "USMALLINT",
   "UINTEGER",
   "UBIGINT",
   "UHUGEINT",
   "FLOAT",
   "DOUBLE",
   "VARCHAR",
   "DATE",
   "TIME",
   "TIME WITH TIME ZONE",
   "TIMESTAMP",
   "TIMESTAMP_S",
   "TIMESTAMP_MS",
   "TIMESTAMP_NS",
   "TIMESTAMP WITH TIME ZONE",
   "UUID",
   "JSON",
]);

/** Whether `t` is a type this server's own describe could map a column to. */
function mappedType(t: DuckdbType): boolean {
   switch (t.kind) {
      case "struct":
         return t.fields.every((f) => mappedType(f.type));
      case "list":
         return mappedType(t.element);
      case "opaque":
         return false;
      default: {
         if (t.name !== "DECIMAL") return DUCKDB_TYPES.has(t.text);
         const d = duckdbDecimal(t.text);
         return !!d && d.precision <= 38 && d.scale <= d.precision;
      }
   }
}

/** `text` when it is a DuckDB type this server maps columns to; throws otherwise. */
function relayedDuckdbType(text: string): string {
   let parsed: DuckdbType;
   try {
      parsed = parseDuckdbType(text);
   } catch {
      throw new BadAnswer(
         `a DuckDB type that does not parse (${clipped(text)})`,
      );
   }
   if (!mappedType(parsed)) {
      throw new BadAnswer(
         `a DuckDB type this server does not map to (${clipped(text)})`,
      );
   }
   // The text this server writes for the parsed type, every struct field
   // name quoted as it needs: never the remote's own text.
   const written = serializedType(
      duckdbOriginType(parsed, () => ({ kind: "bytewise" })),
   );
   if (written === undefined) {
      throw new BadAnswer(
         `a DuckDB type this server cannot write (${clipped(text)})`,
      );
   }
   return written;
}

function column(
   v: unknown,
   comparisons: readonly string[],
): ExtractDescribedColumn {
   const c = obj(v, "a column");
   const declared = optStr(c.duckdbType, "a DuckDB type");
   const duckdbType =
      declared === undefined ? undefined : relayedDuckdbType(declared);
   return {
      name: str(c.name, "a column name"),
      originType: str(c.originType, "an origin type"),
      ...(duckdbType !== undefined ? { duckdbType } : {}),
      strings: list(c.strings, "a column's strings").map(
         (s): ExtractStringPath => {
            const p = obj(s, "a string path");
            if (typeof p.acknowledged !== "boolean") {
               throw new BadAnswer("acknowledged is not a boolean");
            }
            return {
               path: str(p.path, "a path"),
               comparison: comparison(p.comparison, comparisons),
               acknowledged: p.acknowledged,
            };
         },
      ),
   };
}

/**
 * The target's form a location, an edit or a notice carries: one of
 * `queryName`, `sourceName` and `viewName`, or `sourceName`, each checked.
 */
function targetForm(
   o: Record<string, unknown>,
): Partial<Record<"queryName" | "sourceName" | "viewName", string>> {
   const queryName = optStr(o.queryName, "a queryName");
   const sourceName = optStr(o.sourceName, "a sourceName");
   const viewName = optStr(o.viewName, "a viewName");
   if (queryName !== undefined && sourceName !== undefined) {
      throw new BadAnswer("a target named two ways");
   }
   if (viewName !== undefined && sourceName === undefined) {
      throw new BadAnswer("a view with no source");
   }
   return {
      ...(queryName !== undefined ? { queryName } : {}),
      ...(sourceName !== undefined ? { sourceName } : {}),
      ...(viewName !== undefined ? { viewName } : {}),
   };
}

function edit(v: unknown): ExtractEdit {
   const e = obj(v, "an edit");
   const target = targetForm(e);
   if (e.kind === "set_query_column") {
      return {
         kind: "set_query_column",
         ...target,
         column: str(e.column, "a column"),
         expression: str(e.expression, "an expression"),
      };
   }
   if (e.kind === "set_column_compare" && e.value === "exact") {
      return {
         kind: "set_column_compare",
         ...target,
         column: str(e.column, "a column"),
         value: "exact",
      };
   }
   throw new BadAnswer("an edit of an unknown kind");
}

/**
 * A relayed fix. It always needs confirmation: whether an edit changes
 * answers is this server's call, never the remote's.
 */
function fix(v: unknown): ExtractFix {
   const f = obj(v, "a fix");
   const edits = list(f.edits, "a fix's edits").map(edit);
   if (edits.length === 0) throw new BadAnswer("a fix with no edit");
   const note = optStr(f.note, "a note");
   return {
      requiresConfirmation: true,
      ...(note !== undefined ? { note } : {}),
      edits,
   };
}

function finding(v: unknown): ExtractFinding {
   const f = obj(v, "a finding");
   if (typeof f.code !== "string" || !FINDING_CODES.has(f.code)) {
      throw new BadAnswer("a finding with an unknown code");
   }
   if (f.severity !== "error") throw new BadAnswer("a finding not an error");
   const l = obj(f.location, "a location");
   const file = optStr(l.file, "a file");
   const col = optStr(l.column, "a column");
   return {
      code: f.code as ExtractFindingCode,
      severity: "error",
      location: {
         ...(file !== undefined ? { file } : {}),
         ...targetForm(l),
         ...(col !== undefined ? { column: col } : {}),
      },
      message: str(f.message, "a message"),
      why: str(f.why, "a why"),
      fix: list(f.fix, "a finding's fix").map(fix),
   };
}

/** A notice, or undefined for one whose code this server does not know (an open set). */
function notice(v: unknown): ExtractNotice | undefined {
   const n = obj(v, "a notice");
   if (n.code !== "extract-collation-order") return undefined;
   return {
      code: "extract-collation-order",
      message: str(n.message, "a message"),
      why: str(n.why, "a why"),
      ...targetForm(n),
      path: str(n.path, "a path"),
   };
}

/**
 * A remote's answer, read as an {@link ExtractDescription}; throws when it is
 * not one. A comparison kind outside the four every describe reports is
 * relayed only when `comparisons` names it, and read as unknown otherwise.
 */
export function relayedDescription(
   answer: unknown,
   comparisons: readonly string[] = [],
): ExtractDescription {
   const a = obj(answer, "the answer");
   return {
      columns: list(a.columns, "columns").map((c) => column(c, comparisons)),
      findings: list(a.findings, "findings").map(finding),
      notices: list(a.notices, "notices")
         .map(notice)
         .filter((n): n is ExtractNotice => n !== undefined),
   };
}

/**
 * The body of `response`, read as it streams, or undefined once it passes
 * {@link ANSWER_MAX_BYTES} (and `abort` is called): a longer answer is
 * never read whole.
 */
async function cappedText(
   response: Response,
   abort: () => void,
): Promise<string | undefined> {
   const reader = response.body?.getReader();
   if (!reader) return "";
   const chunks: Uint8Array[] = [];
   let total = 0;
   for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      total += value.byteLength;
      if (total > ANSWER_MAX_BYTES) {
         abort();
         await reader.cancel().catch(() => undefined);
         return undefined;
      }
      chunks.push(value);
   }
   return Buffer.concat(chunks).toString("utf8");
}

/** A column path's first segment: `rec` of `rec.a`, `tags` of `tags[]`. */
function rootOf(path: string): string {
   return path.split(/[.[]/)[0];
}

/**
 * The finding codes whose relayed fix may declare a column
 * `compare="exact"`: a describe offers one only for an unacknowledged
 * collation (`extract-watermark-unsupported` is a load-time check a describe
 * never produces, so it never crosses the proxy).
 */
const COMPARE_CODES = new Set<string>(["extract-collation-unacknowledged"]);

/** Whether `path` is column `name` or a path under it (`name.field`, `name[]`). */
function isUnder(path: string, name: string): boolean {
   return (
      path === name ||
      path.startsWith(`${name}.`) ||
      path.startsWith(`${name}[`)
   );
}

/**
 * What this server's describers write and report, the union of their
 * `OriginDescriber` declarations: the casts and templates of their fixes,
 * by family, and the comparison kinds beyond the four every describe
 * reports. The relay admits nothing else.
 */
export interface RelayTable {
   readonly castTypes: Readonly<Record<string, CastFamily>>;
   readonly templates: Readonly<Record<string, CastFamily>>;
   readonly comparisons: readonly string[];
}

/**
 * Whether cast type `type` is declared key `key`: the same text, or, for a
 * key ending `(p,s)`, its name with a precision of 1 to 38 and a scale of
 * at most that precision (`numeric(38,9)` for `numeric(p,s)`).
 */
function castTypeIs(key: string, type: string): boolean {
   if (!key.endsWith("(p,s)")) return key === type;
   const name = key.slice(0, -"(p,s)".length);
   if (!type.startsWith(`${name}(`)) return false;
   const m = /^\(([1-9]\d?),(0|[1-9]\d?)\)$/.exec(type.slice(name.length));
   return !!m && Number(m[1]) <= 38 && Number(m[2]) <= Number(m[1]);
}

/**
 * The cast `expression` writes on Malloy `code`, as `table` declares it: a
 * template (`st_aswkt!string({})`, `{}` the code) whose text it is, or the
 * code's head ({@link castHead}), `::`, and a quoted cast type. Undefined
 * when it is neither.
 */
function castOf(
   expression: string,
   code: string,
   table: RelayTable,
): { type: string; family: CastFamily } | undefined {
   for (const [template, family] of Object.entries(table.templates)) {
      // A function replacement: `code` is never read as a pattern (`$&`).
      if (expression === template.replace("{}", () => code)) {
         return { type: template, family };
      }
   }
   const head = `${castHead(code)}::"`;
   if (!expression.startsWith(head) || !expression.endsWith('"')) {
      return undefined;
   }
   const type = expression.slice(head.length, -1);
   const declared = Object.entries(table.castTypes).find(([key]) =>
      castTypeIs(key, type),
   );
   return declared ? { type, family: declared[1] } : undefined;
}

/**
 * Whether a finding of `code` may carry a cast of `family`, for a column the
 * remote describes as `originType`, as this server's own describe would
 * offer one: an unmapped type a text or numeric cast (float8 only for a
 * `real`/`float4` column), an unconstrained numeric a numeric cast, an
 * unacknowledged collation a text cast; any other finding none.
 */
function castFits(
   code: ExtractFindingCode,
   family: CastFamily,
   originType: string | undefined,
): boolean {
   switch (code) {
      // No declaration acknowledges a punctuation-insensitive leaf: no fix.
      case "extract-collation-unsupported":
         return false;
      case "extract-type-unmapped":
         return family !== "float" || /^(real|float4)$/i.test(originType ?? "");
      case "extract-numeric-unconstrained":
         return family === "numeric";
      case "extract-collation-unacknowledged":
         return family === "text";
      default:
         return false;
   }
}

/**
 * This server's own note for a relayed cast fix: the note its own describe
 * writes for that cast where one cast has one note (`VARCHAR`, `float8`),
 * else one by the cast's family.
 */
function castNote(
   type: string,
   family: CastFamily,
   declaresExact: boolean,
): string {
   if (!declaresExact && type === "VARCHAR") return TO_VARCHAR.note;
   if (declaresExact) {
      return 'casts to text and declares the column compare="exact": the copy compares the stored values exactly, which can answer differently from the origin\'s comparison';
   }
   switch (family) {
      case "text":
         return "the extract holds the value's text, not the original type: a reader cannot compare or aggregate it as the original type";
      case "numeric":
         return "the extract holds the value at the cast's precision and scale: digits past the scale are rounded at the origin, and a value past the precision cannot be held";
      case "float":
         return "widens to float8: the extract holds the double nearest each value";
      case "timestamp":
         return "the extract holds the value at the cast's precision, as the origin rounds it";
   }
}

/**
 * `d`, when every column it describes is one this server asked about, every
 * location's column and notice's path is one of those or a path under one,
 * every edit names an asked column exactly, and every expression an edit
 * sets is exactly what this server writes to cast that column: its head
 * ({@link castHead} of the code it sent), `::`, and a quoted type one of
 * `table` declares, or a declared template ({@link castOf}), of a
 * family the finding's code
 * admits ({@link castFits}). An edit's column is the root of its finding's
 * column; a fix sets at most one query column; a `set_column_compare` comes
 * only under {@link COMPARE_CODES}, and a cast beside it is a text cast.
 * Throws otherwise. Every fix's note is this server's own ({@link castNote},
 * or {@link COMPARE_EXACT_NOTE} for a compare alone): the remote's is never
 * shown. A request with no columns (a query whose shape this server could
 * not read) admits none.
 */
export function matchingRequest(
   d: ExtractDescription,
   request: ExtractDescribeRequest,
   table: RelayTable,
): ExtractDescription {
   const asked = new Map(request.columns.map((c) => [c.name, c]));
   // The asked names by their first segment, so a path is checked only
   // against the names it can sit under.
   const byRoot = new Map<string, string[]>();
   for (const name of asked.keys()) {
      byRoot.set(rootOf(name), [...(byRoot.get(rootOf(name)) ?? []), name]);
   }
   const askedPath = (path: string | undefined, what: string) => {
      if (
         path !== undefined &&
         !(byRoot.get(rootOf(path)) ?? []).some((name) => isUnder(path, name))
      ) {
         throw new BadAnswer(
            `${what} ${clipped(path)} is not a column it was asked about`,
         );
      }
   };
   for (const c of d.columns) {
      if (!asked.has(c.name)) {
         throw new BadAnswer(
            `a column ${clipped(c.name)} is not a column it was asked about`,
         );
      }
      for (const s of c.strings) {
         if (!isUnder(s.path, c.name)) {
            throw new BadAnswer(
               `a string path ${clipped(s.path)} is not under ${clipped(c.name)}`,
            );
         }
      }
   }
   for (const n of d.notices) askedPath(n.path, "a notice's path");
   const originTypes = new Map(d.columns.map((c) => [c.name, c.originType]));
   const findings = d.findings.map((f) => {
      askedPath(f.location.column, "a finding's column");
      const fix = f.fix.map((x) => {
         let cast: { type: string; family: CastFamily } | undefined;
         let compare = false;
         for (const e of x.edits) {
            const col = asked.get(e.column);
            if (!col) {
               throw new BadAnswer(
                  `an edit's column ${clipped(e.column)} is not a column it was asked about`,
               );
            }
            if (
               f.location.column === undefined ||
               !isUnder(f.location.column, e.column)
            ) {
               throw new BadAnswer(
                  `an edit's column ${clipped(e.column)} is not the root of its finding's column`,
               );
            }
            if (e.kind === "set_column_compare") {
               if (!COMPARE_CODES.has(f.code)) {
                  throw new BadAnswer(
                     `a compare="exact" is not one ${f.code} offers`,
                  );
               }
               compare = true;
               continue;
            }
            if (cast !== undefined) {
               throw new BadAnswer("a fix that sets a query column twice");
            }
            const found = castOf(e.expression, columnCode(col), table);
            if (found === undefined) {
               throw new BadAnswer(
                  `an edit's expression is not this server's cast of ${clipped(e.column)}`,
               );
            }
            if (!castFits(f.code, found.family, originTypes.get(e.column))) {
               throw new BadAnswer(
                  `a ${found.family} cast of ${clipped(e.column)} is not one ${f.code} offers`,
               );
            }
            cast = found;
         }
         if (compare && cast !== undefined && cast.family !== "text") {
            throw new BadAnswer(
               `a ${cast.family} cast beside a compare="exact" is not one this server offers`,
            );
         }
         return {
            ...x,
            note:
               cast !== undefined
                  ? castNote(cast.type, cast.family, compare)
                  : COMPARE_EXACT_NOTE,
         };
      });
      return { ...f, fix };
   });
   return { ...d, findings };
}

/**
 * `d` with every finding's location, every edit's and every notice's target
 * replaced by what this server sent: the remote describes the query it was
 * asked about, and names nothing else.
 */
function pinnedTo(
   d: ExtractDescription,
   request: ExtractDescribeRequest,
): ExtractDescription {
   const target = targetFields(request.target);
   return {
      columns: d.columns,
      findings: d.findings.map((f) => ({
         ...f,
         location: {
            ...(request.file !== undefined ? { file: request.file } : {}),
            ...target,
            ...(f.location.column !== undefined
               ? { column: f.location.column }
               : {}),
         },
         fix: f.fix.map((x) => ({
            ...x,
            edits: x.edits.map((e) => {
               const {
                  queryName: _q,
                  sourceName: _s,
                  viewName: _v,
                  ...rest
               } = e as Record<string, unknown>;
               return { ...rest, ...target } as unknown as ExtractEdit;
            }),
         })),
      })),
      notices: d.notices.map((n) => {
         const {
            queryName: _q,
            sourceName: _s,
            viewName: _v,
            ...rest
         } = n as unknown as Record<string, unknown>;
         return { ...rest, ...target } as unknown as ExtractNotice;
      }),
   };
}

/** `url` with any userinfo and query dropped, for the log. */
function redacted(url: string): string {
   try {
      const u = new URL(url);
      u.username = "";
      u.password = "";
      u.search = "";
      return u.toString();
   } catch {
      return "the remote";
   }
}

/**
 * A remote's failure, as the caller reads it: a fixed message for its
 * class. The detail (the URL, a status, a body excerpt, a driver's text) is
 * logged here and never handed on.
 */
class RemoteFailure extends Error {}

/** Every message a proxy describe's failure reaches its caller with. */
export const PROXY_FAILURE = {
   noRemote: "the proxy names no remote connection",
   connect: "could not connect to the remote",
   timeout: "the remote did not answer within the describe's timeout",
   tooLong: "the remote answered more than it may",
   predates:
      "the remote does not describe extracts (404): it predates extracts",
   refusedQuery: "the remote refused the extract query (400)",
   refusedOrigin: "the remote refused its connection as an origin",
   notDescription: "the remote answered something other than a description",
   status: (status: number) => `the remote answered ${status}`,
} as const;

/**
 * The remote refused its connection as an origin (400,
 * `EXTRACT_DESCRIBE_ORIGIN_REFUSED`: a DuckDB, DuckLake or MotherDuck
 * connection): permanent, so `extract-origin-unsupported`, never
 * `extract-origin-unreachable`.
 */
export class ProxyOriginRefused extends Error {}

/** The `reason` of an error body, when it has one. */
function reasonOf(text: string): string | undefined {
   try {
      const reason = (JSON.parse(text) as { reason?: unknown } | null)?.reason;
      return typeof reason === "string" ? reason : undefined;
   } catch {
      return undefined;
   }
}

function failed(
   message: string,
   url: string,
   detail: Record<string, unknown>,
): RemoteFailure {
   logger.warn("extract describe through a publisher proxy failed", {
      remote: redacted(url),
      failure: message,
      ...detail,
   });
   return new RemoteFailure(message);
}

/** Whether `connection` was resolved as a `publisher` proxy, with its config. */
export function proxyConfigOf(
   connection: Connection,
): ApiConnection["publisherConnection"] | undefined {
   const config = connectionConfigOf(connection) as ApiConnection | undefined;
   return config?.type === "publisher" ? config.publisherConnection : undefined;
}

/**
 * The remote's describe of `request`, through proxy `connection`. Throws
 * when the remote cannot be asked, answers an error, does not serve the
 * route, or answers something that is not a description.
 */
export async function describeThroughProxy(
   connection: Connection,
   request: ExtractDescribeRequest,
   deadline: DescribeDeadline,
   table: RelayTable,
): Promise<ExtractDescription> {
   const publisher = proxyConfigOf(connection);
   if (!publisher?.connectionUri) {
      throw new RemoteFailure(PROXY_FAILURE.noRemote);
   }
   const url = `${publisher.connectionUri.replace(/\/+$/, "")}/extractDescribe`;
   const headers: Record<string, string> = {
      "content-type": "application/json",
   };
   if (publisher.accessToken) {
      headers.Authorization = `Bearer ${publisher.accessToken}`;
   }
   const controller = new AbortController();
   const work = (async () => {
      let response: Response;
      let text: string | undefined;
      try {
         response = await fetch(url, {
            method: "POST",
            headers,
            body: JSON.stringify(request),
            signal: controller.signal,
            // A redirect would send the request, and the token, elsewhere.
            redirect: "error",
         });
         text = await cappedText(response, () => controller.abort());
      } catch (err) {
         throw failed(PROXY_FAILURE.connect, url, {
            error: err instanceof Error ? err.message : String(err),
         });
      }
      if (text === undefined) {
         throw failed(PROXY_FAILURE.tooLong, url, {
            status: response.status,
         });
      }
      const excerpt = text.slice(0, 200);
      if (response.status === 404) {
         throw failed(PROXY_FAILURE.predates, url, {
            status: 404,
            body: excerpt,
         });
      }
      if (
         response.status === 400 &&
         reasonOf(text) === "EXTRACT_DESCRIBE_ORIGIN_REFUSED"
      ) {
         // The remote's text is not logged: it can echo the caller's SQL.
         failed(PROXY_FAILURE.refusedOrigin, url, { status: 400 });
         throw new ProxyOriginRefused(PROXY_FAILURE.refusedOrigin);
      }
      if (response.status === 400) {
         throw failed(PROXY_FAILURE.refusedQuery, url, {
            status: 400,
            body: excerpt,
         });
      }
      if (!response.ok) {
         throw failed(PROXY_FAILURE.status(response.status), url, {
            status: response.status,
            body: excerpt,
         });
      }
      try {
         return pinnedTo(
            matchingRequest(
               relayedDescription(JSON.parse(text), table.comparisons),
               request,
               table,
            ),
            request,
         );
      } catch (err) {
         throw failed(PROXY_FAILURE.notDescription, url, {
            error: err instanceof Error ? err.message : String(err),
         });
      }
   })();
   try {
      return await deadline.bound("the remote's describe", work);
   } catch (err) {
      if (err instanceof DescribeTimeoutError) {
         throw failed(PROXY_FAILURE.timeout, url, { error: err.message });
      }
      throw err;
   } finally {
      controller.abort();
   }
}
