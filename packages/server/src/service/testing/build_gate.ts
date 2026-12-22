// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The build gate (D8, T2b): a source's `error`-severity data tests, run on
 * the table a build just wrote, before that table serves. A failure refuses
 * the build the way a failed build is refused today: the previous table, or
 * generation, keeps serving, and the run reports `tests_failed` for the
 * source. A `warn` test never holds a build; it runs in a data run.
 *
 * The gate reads the new table, which no model names yet, so a check runs
 * as SQL over the table's own columns rather than as Malloy over the source.
 * That covers the checks a table can answer alone: `unique`, `not_null`,
 * `accepted_values`, `range`, `rows` and `recency`. A check that reads
 * another source (`relationships`, `use=`), one scoped by a Malloy `where=`,
 * one on a measure, or one on a column the table does not have is not
 * gated, and a data run still runs it.
 */

import fs from "fs";
import path from "path";
import { fileURLToPath } from "url";
import { BuildTestsFailedError } from "../../errors";
import { logger } from "../../logger";
import { BuildCancelledError } from "../materialization/domain/build_cancelled";
import {
   duckdbStringExpression,
   quoteIdentifier,
   sqlString,
} from "../core/quoting";
import { parseSourceID, relativeSourceIDSplits } from "../core/source_identity";
import type { FieldCheck, TestDeclaration, TestScalar } from "./test_note";

/** One test the gate runs, as the source's build sees it. */
export interface GateTest {
   name: string;
   /** The column a field check reads; absent for a source's own check. */
   column?: string;
   check: Extract<
      FieldCheck,
      {
         kind:
            | "unique"
            | "not_null"
            | "accepted_values"
            | "range"
            | "rows"
            | "recency";
      }
   >;
   maxFailures: number;
   description?: string;
}

/** What one gated test found. */
export interface GateVerdict {
   name: string;
   passed: boolean;
   failures: number;
   maxFailures: number;
   /** Counts and bounds only: a refusal is read by everyone who reads the run. */
   message: string;
}

/** The new table, as the build holds it. */
export interface GateTarget {
   /** The table's path, already quoted for `dialect`. */
   table: string;
   dialect: string;
   /**
    * The table's columns, when the build already read them (a stored
    * table's contract, an extract's DESCRIBE). Otherwise the gate reads one
    * row for them, and on an empty table runs only its row-count checks.
    */
   columns?: readonly string[];
   /** Run one statement and answer its rows (a gate reads at most one). */
   read(sql: string): Promise<{ rows: Record<string, unknown>[] }>;
   /**
    * The build's cancel. Checked before each read, so a cancelled build
    * starts no further check; `read` gives it to a driver that can stop the
    * read in flight.
    */
   signal?: AbortSignal;
}

/**
 * The checks one row answers alone: what a delta's rows can be gated on
 * before they reach a table, since a bad row in the delta is a bad row in the
 * table.
 */
export const ROW_LOCAL_CHECKS: ReadonlySet<string> = new Set([
   "not_null",
   "accepted_values",
   "range",
]);

const GATED = new Set([
   "unique",
   "not_null",
   "accepted_values",
   "range",
   "rows",
   "recency",
]);

/**
 * The key a source's gated tests are held under: its name and the model
 * file that declares it, as a compiled source's `sourceID` names them. Two
 * models may declare sources of one name over different tables; a test is
 * gated on the build of the source it is written on, never its namesake.
 */
export function gateKey(name: string, url: string): string {
   return JSON.stringify([name, url]);
}

/** {@link gateKey} of a compiled source's `sourceID`; undefined for another shape. */
export function gateKeyOf(sourceID: string): string | undefined {
   const parsed = parseSourceID(sourceID);
   return parsed ? gateKey(parsed.name, parsed.url) : undefined;
}

/**
 * The gated tests of the source `sourceID` names: a compiled source's
 * `name@<url>`, or an extract's `name@<package-relative path>`, which
 * {@link gateTestsOf} holds each test under too.
 */
export function gateTestsFor(
   gates: ReadonlyMap<string, readonly GateTest[]> | undefined,
   sourceID: string,
): readonly GateTest[] | undefined {
   const key = gateKeyOf(sourceID);
   if (key !== undefined) return gates?.get(key);
   const aliases =
      gates instanceof PackageGates ? gates.relativeKeys : undefined;
   // Each split, the file kept in the key.
   for (const { name, url } of relativeSourceIDSplits(sourceID)) {
      const key = aliases?.get(gateKey(name, url));
      if (key !== undefined) return gates?.get(key);
   }
   return undefined;
}

/**
 * The map {@link gateTestsOf} makes: each source's gated tests by
 * {@link gateKey}, and its keys by package-relative path (an extract's id),
 * each to the key by URL it stands for.
 */
class PackageGates extends Map<string, readonly GateTest[]> {
   constructor(
      entries: Iterable<readonly [string, readonly GateTest[]]>,
      readonly relativeKeys: ReadonlyMap<string, string>,
   ) {
      super(entries);
   }
}

/** A model's file URL as the package-relative path an extract's id names. */
function packageRelative(url: string, packagePath: string): string | undefined {
   if (!url.startsWith("file:")) return undefined;
   let file: string;
   try {
      file = fileURLToPath(url);
   } catch {
      return undefined;
   }
   let real = packagePath;
   try {
      real = fs.realpathSync(packagePath);
   } catch {
      // the path as given
   }
   for (const root of new Set([packagePath, real])) {
      const rel = path.relative(root, file);
      if (rel !== "" && !rel.startsWith("..") && !path.isAbsolute(rel)) {
         return rel.split(path.sep).join("/");
      }
   }
   return undefined;
}

/**
 * The gated tests of every source a package's models declare, by
 * {@link gateKey}, from each model's written tests (its test inventory,
 * which the package load worker reads as it compiles the model, so this
 * walks no model). Per-test overrides in `publisher.json` apply: one that
 * lowers a test to `warn` takes it out of the gate. A test with no location
 * (no file to tie it to a source) is not gated.
 */
export function gateTestsOf(
   models: Iterable<readonly TestDeclaration[]>,
   packagePath: string,
): ReadonlyMap<string, readonly GateTest[]> {
   const overrides = readOverrides(packagePath);
   const bySource = new Map<string, GateTest[]>();
   const aliases = new Map<string, string>();
   for (const written of models) {
      for (const test of written) {
         const gated = gateTestOf(test, overrides[test.name]);
         if (!gated || !test.at) continue;
         const name = test.subject.split(".")[0];
         const key = gateKey(name, test.at.url);
         const list = bySource.get(key) ?? [];
         if (!list.some((t) => t.name === gated.name)) list.push(gated);
         bySource.set(key, list);
         const rel = packageRelative(test.at.url, packagePath);
         if (rel !== undefined) aliases.set(gateKey(name, rel), key);
      }
   }
   return new PackageGates(bySource, aliases);
}

/** {@link gateTestOf}, for build_gate.spec.ts. */
export function gateTestOfForSpec(
   test: TestDeclaration,
   override?: { severity?: string; max_failures?: number },
): GateTest | undefined {
   return gateTestOf(test, override);
}

function gateTestOf(
   test: TestDeclaration,
   override: { severity?: string; max_failures?: number } | undefined,
): GateTest | undefined {
   if (test.check.kind !== "field") return undefined;
   const check = test.check.check;
   if (!GATED.has(check.kind)) return undefined;
   if ((override?.severity ?? test.severity) !== "error") return undefined;
   if (test.on === "fixtures") return undefined;
   if (test.setup.skip !== undefined || test.setup.xfail !== undefined)
      return undefined;
   if (test.where !== undefined) return undefined;
   // The table holds what the source's build wrote, read by no one: a test
   // that reads as the caller or with givens of its own reads a scope the
   // table does not keep (a given-reading filter is lifted from the build
   // copy), so a data run judges it.
   if (test.runAs === "caller" || Object.keys(test.setup.givens).length > 0)
      return undefined;
   if (test.placement === "measure" || test.placement === "query")
      return undefined;
   const column =
      test.placement === "dimension"
         ? test.subject.slice(test.subject.indexOf(".") + 1)
         : undefined;
   // A field reached through a join is not a column of the source's table.
   if (column?.includes(".")) return undefined;
   if (
      check.kind === "accepted_values" &&
      check.values.some((v) => v instanceof Date)
   )
      return undefined;
   return {
      name: test.name,
      ...(column !== undefined ? { column } : {}),
      check: check as GateTest["check"],
      maxFailures: override?.max_failures ?? test.maxFailures,
      ...(test.description ? { description: test.description } : {}),
   };
}

/**
 * The `publisher.json` test overrides the gate reads, as a key: a build
 * reads it to tell whether its memoized gate still stands.
 */
export function gateOverridesKey(packagePath: string): string {
   return JSON.stringify(readOverrides(packagePath));
}

function readOverrides(
   packagePath: string,
): Record<string, { severity?: string; max_failures?: number }> {
   try {
      const raw = JSON.parse(
         fs.readFileSync(path.join(packagePath, "publisher.json"), "utf8"),
      ) as { tests?: { overrides?: unknown } };
      const o = raw.tests?.overrides;
      if (!o || typeof o !== "object") return {};
      // As the test runner reads them: an override it refuses
      // (`test-config-invalid`) changes nothing here either, so a malformed
      // severity or allowance never drops a check from the gate.
      const out: Record<string, { severity?: string; max_failures?: number }> =
         Object.create(null);
      for (const [name, v] of Object.entries(o as Record<string, unknown>)) {
         const { severity, max_failures: max } = (v ?? {}) as Record<
            string,
            unknown
         >;
         if (
            severity !== undefined &&
            severity !== "error" &&
            severity !== "warn"
         ) {
            continue;
         }
         if (
            max !== undefined &&
            (typeof max !== "number" || !Number.isInteger(max) || max < 0)
         ) {
            continue;
         }
         out[name] = {
            ...(severity !== undefined ? { severity } : {}),
            ...(max !== undefined ? { max_failures: max as number } : {}),
         };
      }
      return out;
   } catch {
      return {};
   }
}

/**
 * A string as a literal `dialect` reads: {@link sqlString}, with two
 * exceptions it leaves to its callers. MySQL reads a backslash by its
 * `sql_mode`, so the warehouse statements' own writer spells one as
 * `CHAR(92)`, which reads the same in both modes. DuckDB's connector splits
 * a statement on a separator, which {@link duckdbStringExpression} keeps out
 * of a literal.
 */
function stringLiteral(value: string, dialect: string): string {
   if (dialect === "mysql") {
      // As warehouse_sql.ts's mysqlString writes one: a backslash as
      // CHAR(92), so NO_BACKSLASH_ESCAPES reads the value the same.
      const piece = (p: string) => `'${p.replace(/'/g, "''")}'`;
      if (!value.includes("\\")) return piece(value);
      return `CONCAT(${value.split("\\").map(piece).join(", CHAR(92 USING utf8mb4), ")})`;
   }
   if (dialect === "duckdb") return duckdbStringExpression(value);
   return sqlString(value, dialect);
}

function literal(value: TestScalar, dialect: string): string {
   if (value === null) return "NULL";
   if (typeof value === "number") {
      if (!Number.isFinite(value)) throw new Error(`${value} is not a number`);
      return String(value);
   }
   if (typeof value === "boolean") return value ? "TRUE" : "FALSE";
   return stringLiteral(String(value), dialect);
}

function finite(n: number): string {
   if (!Number.isFinite(n)) throw new Error(`${n} is not a number`);
   return String(n);
}

/** The SQL that counts a column check's failing rows, as `n`. */
export function gateSQL(
   test: GateTest,
   table: string,
   dialect: string,
): string {
   const q = (id: string) => quoteIdentifier(id, dialect);
   const check = test.check;
   switch (check.kind) {
      case "not_null": {
         const anyNull = (check.fields ?? [test.column!])
            .map((c) => `${q(c)} IS NULL`)
            .join(" OR ");
         return `SELECT COUNT(*) AS n FROM ${table} WHERE ${anyNull}`;
      }
      case "unique": {
         const keys = (check.fields ?? [test.column!]).map(q);
         const present = keys.map((k) => `${k} IS NOT NULL`).join(" AND ");
         return `SELECT COUNT(*) AS n FROM (SELECT ${keys.join(", ")} FROM ${table} WHERE ${present} GROUP BY ${keys.join(", ")} HAVING COUNT(*) > 1) AS dupes`;
      }
      case "accepted_values": {
         const c = q(test.column!);
         const allowed = check.values
            .filter((v) => v !== null)
            .map((v) => literal(v, dialect));
         const outside =
            allowed.length === 0
               ? ""
               : ` AND ${c} NOT IN (${allowed.join(", ")})`;
         return `SELECT COUNT(*) AS n FROM ${table} WHERE ${c} IS NOT NULL${outside}`;
      }
      case "range": {
         const c = q(test.column!);
         const bounds = [
            check.min !== undefined ? `${c} < ${finite(check.min)}` : "",
            check.max !== undefined ? `${c} > ${finite(check.max)}` : "",
         ].filter((b) => b !== "");
         return `SELECT COUNT(*) AS n FROM ${table} WHERE ${c} IS NOT NULL AND (${bounds.join(" OR ")})`;
      }
      case "rows":
         return `SELECT COUNT(*) AS n FROM ${table}`;
      case "recency":
         return `SELECT MAX(${q(check.field)}) AS n FROM ${table}`;
   }
}

/** The columns a gated test reads. */
function columnsRead(test: GateTest): string[] {
   const c = test.check;
   if (c.kind === "unique" || c.kind === "not_null")
      return c.fields ?? [test.column!];
   if (c.kind === "recency") return [c.field];
   if (c.kind === "rows") return [];
   return [test.column!];
}

/**
 * Run `tests` on the new table. A test reading a column the table does not
 * have is left out (`skipped`): the table is what serves, and a check of a
 * column it lacks is a data run's question, over the source.
 */
export async function runBuildGate(
   tests: readonly GateTest[],
   target: GateTarget,
   now: number = Date.now(),
): Promise<{ verdicts: GateVerdict[]; skipped: string[] }> {
   const verdicts: GateVerdict[] = [];
   const skipped: string[] = [];
   if (tests.length === 0) return { verdicts, skipped };
   // `empty`: no row to read the columns from. A column check of no rows
   // passes, so only a row count and recency can say anything.
   const columns =
      target.columns !== undefined
         ? new Set(target.columns.map((c) => c.toLowerCase()))
         : await tableColumns(target);
   for (const test of tests) {
      if (columns === "empty") {
         if (test.check.kind === "rows") {
            verdicts.push(judge(test, 0, now));
         } else if (test.check.kind === "recency") {
            // Nothing is recent in a table with no rows.
            verdicts.push(judge(test, null, now));
         } else {
            skipped.push(test.name);
         }
         continue;
      }
      if (columnsRead(test).some((c) => !columns.has(c.toLowerCase()))) {
         skipped.push(test.name);
         continue;
      }
      if (target.signal?.aborted) throw new BuildCancelledError();
      const { rows } = await target.read(
         gateSQL(test, target.table, target.dialect),
      );
      // A read that returned after its run was cancelled says nothing
      // the build may act on.
      if (target.signal?.aborted) throw new BuildCancelledError();
      const raw = rows[0] ? Object.values(rows[0])[0] : undefined;
      verdicts.push(judge(test, raw, now));
   }
   return { verdicts, skipped };
}

/** The table's columns, lower-cased, read off one row; `empty` when it has none. */
async function tableColumns(
   target: GateTarget,
): Promise<Set<string> | "empty"> {
   if (target.signal?.aborted) throw new BuildCancelledError();
   const { rows } = await target.read(`SELECT * FROM ${target.table} LIMIT 1`);
   // Cancelled during the read: an empty answer would skip every check and
   // let the build go on.
   if (target.signal?.aborted) throw new BuildCancelledError();
   if (rows.length === 0) return "empty";
   return new Set(Object.keys(rows[0]).map((k) => k.toLowerCase()));
}

function judge(test: GateTest, raw: unknown, now: number): GateVerdict {
   const check = test.check;
   const base = { name: test.name, maxFailures: test.maxFailures };
   if (check.kind === "rows") {
      const n = Number(raw ?? 0);
      const low = check.min !== undefined && n < check.min;
      const high = check.max !== undefined && n > check.max;
      const bounds = [
         check.min !== undefined ? `at least ${check.min}` : "",
         check.max !== undefined ? `at most ${check.max}` : "",
      ]
         .filter((b) => b !== "")
         .join(" and ");
      // One failure when the count is out of bounds, judged against
      // `max_failures` as a data run judges it.
      const failures = low || high ? 1 : 0;
      return {
         ...base,
         passed: failures <= test.maxFailures,
         failures,
         message: `the table has ${n} row${n === 1 ? "" : "s"}; expected ${bounds}`,
      };
   }
   if (check.kind === "recency") {
      // BigQuery answers a TIMESTAMP, DATE or DATETIME as an object holding
      // its text in `value`.
      if (
         raw !== null &&
         typeof raw === "object" &&
         !(raw instanceof Date) &&
         typeof (raw as { value?: unknown }).value === "string"
      ) {
         raw = (raw as { value: string }).value;
      }
      const newest =
         raw instanceof Date
            ? raw.getTime()
            : raw === null || raw === undefined
              ? NaN
              : Date.parse(
                   String(raw).replace(" ", "T") +
                      (/[zZ]|[+-]\d\d:?\d\d$/.test(String(raw)) ? "" : "Z"),
                );
      const stale = Number.isNaN(newest) || now - newest > check.maxAgeMs;
      const failures = stale ? 1 : 0;
      return {
         ...base,
         passed: failures <= test.maxFailures,
         failures,
         message: Number.isNaN(newest)
            ? `the table has no ${check.field}`
            : stale
              ? `the newest ${check.field} is older than ${check.maxAge}`
              : `the newest ${check.field} is within ${check.maxAge}`,
      };
   }
   const n = Number(raw ?? 0);
   return {
      ...base,
      passed: n <= test.maxFailures,
      failures: n,
      message: `${n} failing row${n === 1 ? "" : "s"}, ${test.maxFailures} allowed`,
   };
}

/**
 * Run a source's gated tests on its new table, and refuse the build when one
 * fails (`BuildTestsFailedError`). Called before the table serves.
 */
export async function enforceBuildGate(
   sourceName: string,
   tests: readonly GateTest[] | undefined,
   target: GateTarget,
): Promise<void> {
   if (!tests || tests.length === 0) return;
   const { verdicts, skipped } = await runBuildGate(tests, target);
   const failed = verdicts.filter((v) => !v.passed);
   logger.info("Build gate", {
      sourceName,
      ran: verdicts.length,
      failed: failed.map((f) => f.name),
      notGated: skipped,
   });
   if (failed.length > 0) throw new BuildTestsFailedError(sourceName, failed);
}
