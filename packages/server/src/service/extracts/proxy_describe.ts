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
 * hand this server a finding, edit or type it would not produce itself.
 *
 * On a host the proxy is the remote connection itself, so a local plan
 * that describes through it describes exactly as the host does.
 *
 * TODO(extracts P1): the proxy's dataset identity is still the hash of its
 * `connectionUri` (P1's `extract_connection_identity.ts`). The design (§7,
 * Q-N) wants the remote connection's own identity, as the remote's
 * `connectionIdentityOf` computes it from its full configuration: once P1
 * merges, carry that identity in this route's answer (or a sibling route)
 * and hash it in place of the URI, so a local plan's address equals the
 * host's.
 */

import type { Connection } from "@malloydata/malloy";
import type { components } from "../../api";
import { connectionConfigOf } from "../connection_type";
import type { ExtractDescribeRequest } from "./describe_request";
import type { DescribeDeadline } from "./describe_timeout";
import {
   type DuckdbType,
   duckdbOriginType,
   parseDuckdbType,
} from "./duckdb_describe";
import { duckdbTypeOf as serializedType } from "./extract_types";
import { targetFields } from "./extract_findings";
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

const FINDING_CODES = new Set<ExtractFindingCode>([
   "extract-type-unmapped",
   "extract-numeric-unconstrained",
   "extract-collation-unacknowledged",
   "extract-origin-unreachable",
   "extract-origin-unsupported",
   "extract-table-unqualified",
   "extract-file-outside-package",
]);

class BadAnswer extends Error {}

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

function comparison(v: unknown): TextComparison {
   const c = obj(v, "a comparison");
   switch (c.kind) {
      case "bytewise":
         return { kind: "bytewise" };
      case "order":
         return { kind: "order", collation: str(c.collation, "a collation") };
      case "equality":
      case "unknown":
         return { kind: c.kind, reason: str(c.reason, "a reason") };
      default:
         // An open set: a kind this server does not know reads as unknown.
         return {
            kind: "unknown",
            reason:
               optStr(c.reason, "a reason") ??
               "the remote reports a comparison this server does not know",
         };
   }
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
         const m = /^DECIMAL\((\d+),(\d+)\)$/.exec(t.text);
         return !!m && Number(m[1]) <= 38 && Number(m[2]) <= Number(m[1]);
      }
   }
}

/** `text` when it is a DuckDB type this server maps columns to; throws otherwise. */
function relayedDuckdbType(text: string): string {
   let parsed: DuckdbType;
   try {
      parsed = parseDuckdbType(text);
   } catch {
      throw new BadAnswer(`a DuckDB type that does not parse (${text})`);
   }
   if (!mappedType(parsed)) {
      throw new BadAnswer(
         `a DuckDB type this server does not map to (${text})`,
      );
   }
   // The text this server writes for the parsed type, every struct field
   // name quoted as it needs: never the remote's own text.
   const written = serializedType(
      duckdbOriginType(parsed, () => ({ kind: "bytewise" })),
   );
   if (written === undefined) {
      throw new BadAnswer(`a DuckDB type this server cannot write (${text})`);
   }
   return written;
}

function column(v: unknown): ExtractDescribedColumn {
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
               comparison: comparison(p.comparison),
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

function fix(v: unknown): ExtractFix {
   const f = obj(v, "a fix");
   if (typeof f.requiresConfirmation !== "boolean") {
      throw new BadAnswer("requiresConfirmation is not a boolean");
   }
   const edits = list(f.edits, "a fix's edits").map(edit);
   if (edits.length === 0) throw new BadAnswer("a fix with no edit");
   const note = optStr(f.note, "a note");
   return {
      requiresConfirmation: f.requiresConfirmation,
      ...(note !== undefined ? { note } : {}),
      edits,
   };
}

function finding(v: unknown): ExtractFinding {
   const f = obj(v, "a finding");
   if (!FINDING_CODES.has(f.code as ExtractFindingCode)) {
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

/** A remote's answer, read as an {@link ExtractDescription}; throws when it is not one. */
export function relayedDescription(answer: unknown): ExtractDescription {
   const a = obj(answer, "the answer");
   return {
      columns: list(a.columns, "columns").map(column),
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

/** A column path's column: `tags[]` and `rec.field` are of `tags` and `rec`. */
function rootOf(path: string): string {
   return path.split(/[.[]/)[0];
}

/**
 * `d`, when every column, location, notice and edit it names is one of the
 * columns this server asked about, and every expression an edit sets is a
 * cast of that column's own Malloy text; throws otherwise. A request with no
 * columns (a query whose shape this server could not read) admits none.
 */
function matchingRequest(
   d: ExtractDescription,
   request: ExtractDescribeRequest,
): ExtractDescription {
   const asked = new Map(request.columns.map((c) => [c.name, c]));
   const known = (path: string | undefined, what: string) => {
      if (path !== undefined && !asked.has(rootOf(path))) {
         throw new BadAnswer(
            `${what} ${path} is not a column it was asked about`,
         );
      }
   };
   for (const c of d.columns) known(c.name, "a column");
   for (const n of d.notices) known(n.path, "a notice's path");
   for (const f of d.findings) {
      known(f.location.column, "a finding's column");
      for (const x of f.fix) {
         for (const e of x.edits) {
            known(e.column, "an edit's column");
            if (e.kind !== "set_query_column") continue;
            const col = asked.get(e.column);
            const code = col?.code ?? e.column;
            const casts = [code, `(${code})`, e.column].some(
               (head) =>
                  e.expression.startsWith(head) &&
                  /^::"[A-Za-z0-9_(), .]+"$/.test(
                     e.expression.slice(head.length),
                  ),
            );
            if (!casts) {
               throw new BadAnswer(
                  `an edit's expression is not a cast of ${e.column}`,
               );
            }
         }
      }
   }
   return d;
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

/** `url` with any userinfo dropped, for a message. */
function redacted(url: string): string {
   try {
      const u = new URL(url);
      u.username = "";
      u.password = "";
      return u.toString();
   } catch {
      return "the remote";
   }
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
): Promise<ExtractDescription> {
   const publisher = proxyConfigOf(connection);
   if (!publisher?.connectionUri) {
      throw new Error("the proxy names no remote connection");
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
      const response = await fetch(url, {
         method: "POST",
         headers,
         body: JSON.stringify(request),
         signal: controller.signal,
         // A redirect would send the request, and the token, elsewhere.
         redirect: "error",
      });
      const text = await cappedText(response, () => controller.abort());
      if (text === undefined) {
         throw new Error(`${redacted(url)} answered more than it may`);
      }
      if (response.status === 404) {
         throw new Error(
            `${redacted(url)} does not describe extracts (404): the remote predates extracts`,
         );
      }
      if (!response.ok) {
         throw new Error(
            `${redacted(url)} answered ${response.status}: ${text.slice(0, 200)}`,
         );
      }
      try {
         return pinnedTo(
            matchingRequest(relayedDescription(JSON.parse(text)), request),
            request,
         );
      } catch (err) {
         throw new Error(
            `${redacted(url)} answered something other than a description: ${err instanceof Error ? err.message : String(err)}`,
         );
      }
   })();
   try {
      return await deadline.bound("the remote's describe", work);
   } finally {
      controller.abort();
   }
}
