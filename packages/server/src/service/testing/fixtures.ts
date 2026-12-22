// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Fixture sets: the hermetic mechanism (testing design, 3.2).
 *
 *     tests/fixtures/<set>/<connection>.<handle>.csv     (or .parquet, .json)
 *     tests/fixtures/<set>/fixture-set.json             (optional)
 *
 * A fixture run replaces each connection a package reads with an in-process
 * DuckDB connection of the same name, whose tables are loaded from the set's
 * files. `shop.table('orders')` then compiles and runs against
 * `tests/fixtures/<set>/shop.orders.csv`, and the model never changes. A
 * table named in two or three parts (`shop.analytics.orders`) lands in that
 * schema, or that catalog and schema, of the fixture database.
 *
 * `fixture-set.json` holds per-table column defaults (factory_boy's builders,
 * in a file), and the set's frozen clock:
 *
 *     { "defaults": { "shop.orders": { "status": "complete" } },
 *       "now": "2026-03-01T09:00:00Z", "timezone": "Europe/Berlin" }
 *
 * A test may replace tables of its set with `fixture_rows=[…]`, stating only
 * the columns that matter: the rest take the set's default, or null.
 *
 * INTERIM: the swap. The decided design (inputs §3, testing design §3.2)
 * binds a fixture to one `conn.table()` handle, resolved before compile and
 * compiled through the contract-backed connection. That connection does not
 * re-path a handle yet, so a set stands in for whole connections here. The
 * observable rule is the decided one all the same: fixture_coverage.ts
 * checks each tested source's handles before anything compiles, and a set
 * that lacks one is a `test-fixture-set-incomplete` setup error naming every
 * missing `<connection>.<handle>`, while the sources it covers run.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { runSQLBounded } from "../core/bounded_sql";
import fs from "fs";
import path from "path";
import type { InlineFixture, TestRow, TestScalar } from "./test_note";
import { parseInstant, validZone } from "./test_note";
import { TESTS_DIRECTORY } from "./test_files";
import { duckdbIdentifier, duckdbLiteral } from "../core/quoting";
import {
   TEST_FIXTURE_DEFAULT_INVALID_CODE,
   TEST_FIXTURE_NAME_INVALID_CODE,
   TEST_FIXTURE_SET_INVALID_CODE,
   TEST_FIXTURE_UNKNOWN_COLUMN_CODE,
   TEST_FIXTURE_UNREADABLE_CODE,
} from "../core/annotations/test_keys";

/** Where a package keeps its fixture sets. */
export const FIXTURES_DIRECTORY = `${TESTS_DIRECTORY}/fixtures`;

/** The set a test runs in when it names none and the package has a set by this name. */
export const DEFAULT_FIXTURE_SET = "default";

const FORMATS = {
   ".csv": "csv",
   ".parquet": "parquet",
   ".json": "json",
} as const;
type Format = (typeof FORMATS)[keyof typeof FORMATS];

/** One fixture table: a file standing in for a connection's relation. */
export interface FixtureTable {
   /** As the file is named: `shop.orders`, `shop.analytics.orders`. */
   name: string;
   connection: string;
   /** The relation's name parts after the connection: `["analytics", "orders"]`. */
   parts: string[];
   file?: string;
   format?: Format;
}

/** One fixture set, as read from its directory. */
export interface FixtureSet {
   name: string;
   dir: string;
   tables: Map<string, FixtureTable>;
   defaults: Record<string, Record<string, TestScalar>>;
   now?: string;
   timezone?: string;
}

/** A problem with a fixture set: it fails every test that runs in it. */
export interface FixtureProblem {
   set?: string;
   file?: string;
   code: string;
   message: string;
}

/**
 * Whether `name` is `<connection>.<handle>`: two to four parts, none empty.
 * A fixture file's name and an inline `fixture_rows` table are read alike.
 */
function validTableName(name: string): boolean {
   const parts = name.split(".");
   return (
      parts.length >= 2 && parts.length <= 4 && parts.every((p) => p !== "")
   );
}

/** The schema a connection's fixture databases are used under: `fixtures_<connection>`. */
function mainAliasOf(connection: string): string {
   return `fixtures_${connection.replace(/\W/g, "_")}`;
}

/**
 * Why a well-formed fixture name cannot be loaded, or undefined: it names
 * the package's own `duckdb` sandbox, which fixtures do not replace, or a
 * catalog its connection's own fixture database is attached as.
 */
function reservedNameProblem(name: string): string | undefined {
   const parts = name.split(".");
   if (parts[0] === "duckdb") {
      return `names the package's own duckdb connection, which fixtures do not replace (it reads the package's files as they are); name a connection the package's environment declares`;
   }
   // DuckDB database names are case-insensitive.
   if (
      parts.length === 4 &&
      parts[1].toLowerCase() === mainAliasOf(parts[0]).toLowerCase()
   ) {
      return `names the catalog ${parts[1]}, which is the name ${parts[0]}'s own fixture database is attached as; name the catalog the model reads`;
   }
   return undefined;
}

/** Every fixture set a package holds, by name, and what is wrong with them. */
export function readFixtureSets(packageDir: string): {
   sets: Map<string, FixtureSet>;
   problems: FixtureProblem[];
} {
   const sets = new Map<string, FixtureSet>();
   const problems: FixtureProblem[] = [];
   const root = path.join(packageDir, FIXTURES_DIRECTORY);
   if (!fs.existsSync(root)) return { sets, problems };
   for (const entry of fs.readdirSync(root, { withFileTypes: true })) {
      if (!entry.isDirectory() || entry.name.startsWith(".")) continue;
      const dir = path.join(root, entry.name);
      const set: FixtureSet = {
         name: entry.name,
         dir,
         tables: new Map(),
         defaults: {},
      };
      for (const file of fs.readdirSync(dir).sort()) {
         if (file.startsWith(".")) continue;
         const full = path.join(dir, file);
         if (file === "fixture-set.json") {
            readSetFile(set, full, problems);
            continue;
         }
         const ext = path.extname(file).toLowerCase() as keyof typeof FORMATS;
         const format = FORMATS[ext];
         if (!format) continue;
         const name = file.slice(0, -ext.length);
         const parts = name.split(".");
         if (!validTableName(name)) {
            problems.push({
               set: set.name,
               file: full,
               code: TEST_FIXTURE_NAME_INVALID_CODE,
               message: `${file} is not named <connection>.<handle>${ext}, so no connection reads it`,
            });
            continue;
         }
         const reserved = reservedNameProblem(name);
         if (reserved) {
            problems.push({
               set: set.name,
               file: full,
               code: TEST_FIXTURE_NAME_INVALID_CODE,
               message: `${file} ${reserved}`,
            });
            continue;
         }
         if (set.tables.has(name)) {
            problems.push({
               set: set.name,
               file: full,
               code: TEST_FIXTURE_NAME_INVALID_CODE,
               message: `two files in set ${set.name} stand in for ${name}`,
            });
            continue;
         }
         set.tables.set(name, {
            name,
            connection: parts[0],
            parts: parts.slice(1),
            file: full,
            format,
         });
      }
      for (const table of Object.keys(set.defaults)) {
         if (!set.tables.has(table) && table.split(".").length < 2) {
            problems.push({
               set: set.name,
               code: TEST_FIXTURE_DEFAULT_INVALID_CODE,
               message: `fixture-set.json gives defaults for "${table}", which is not named <connection>.<handle>`,
            });
         }
      }
      sets.set(set.name, set);
   }
   return { sets, problems };
}

function readSetFile(
   set: FixtureSet,
   file: string,
   problems: FixtureProblem[],
): void {
   let raw: unknown;
   try {
      raw = JSON.parse(fs.readFileSync(file, "utf8"));
   } catch (error) {
      problems.push({
         set: set.name,
         file,
         code: TEST_FIXTURE_SET_INVALID_CODE,
         message: `fixture-set.json does not parse: ${error instanceof Error ? error.message : String(error)}`,
      });
      return;
   }
   if (typeof raw !== "object" || raw === null || Array.isArray(raw)) {
      problems.push({
         set: set.name,
         file,
         code: TEST_FIXTURE_SET_INVALID_CODE,
         message:
            "fixture-set.json holds an object: { defaults, now, timezone }",
      });
      return;
   }
   const { defaults, now, timezone, ...rest } = raw as Record<string, unknown>;
   for (const key of Object.keys(rest)) {
      problems.push({
         set: set.name,
         file,
         code: TEST_FIXTURE_SET_INVALID_CODE,
         message: `fixture-set.json key "${key}" is not read (it reads defaults, now and timezone)`,
      });
   }
   if (defaults !== undefined) {
      if (
         typeof defaults !== "object" ||
         defaults === null ||
         Array.isArray(defaults)
      ) {
         problems.push({
            set: set.name,
            file,
            code: TEST_FIXTURE_SET_INVALID_CODE,
            message:
               'defaults holds tables: { "shop.orders": { "status": "complete" } }',
         });
      } else {
         for (const [table, columns] of Object.entries(defaults)) {
            const ok =
               typeof columns === "object" &&
               columns !== null &&
               !Array.isArray(columns) &&
               Object.values(columns).every(
                  (v) =>
                     v === null ||
                     typeof v === "string" ||
                     typeof v === "number" ||
                     typeof v === "boolean",
               );
            if (ok) {
               set.defaults[table] = columns as Record<string, TestScalar>;
            } else {
               problems.push({
                  set: set.name,
                  file,
                  code: TEST_FIXTURE_SET_INVALID_CODE,
                  message: `defaults for "${table}" hold columns, each one value: { "status": "complete" }`,
               });
            }
         }
      }
   }
   if (now !== undefined) {
      const ms = typeof now === "string" ? parseInstant(now) : undefined;
      if (ms === undefined) {
         problems.push({
            set: set.name,
            file,
            code: TEST_FIXTURE_SET_INVALID_CODE,
            message:
               'now is an ISO timestamp with its zone: "2026-03-01T09:00:00Z"',
         });
      } else set.now = new Date(ms).toISOString();
   }
   if (timezone !== undefined) {
      if (typeof timezone !== "string" || !validZone(timezone)) {
         problems.push({
            set: set.name,
            file,
            code: TEST_FIXTURE_SET_INVALID_CODE,
            message: 'timezone is an IANA zone: "Europe/Berlin"',
         });
      } else set.timezone = timezone;
   }
}

/** A value as a DuckDB literal. */
export function sqlLiteral(value: unknown): string {
   if (value === null || value === undefined) return "NULL";
   if (typeof value === "number") {
      return Number.isFinite(value) ? String(value) : "NULL";
   }
   if (typeof value === "boolean") return value ? "TRUE" : "FALSE";
   if (value instanceof Date)
      return `TIMESTAMP ${duckdbLiteral(timestampText(value))}`;
   return duckdbLiteral(String(value));
}

/**
 * `2026-03-01 09:00:00`, UTC wall time: what DuckDB reads as a TIMESTAMP.
 * Milliseconds are kept when there are any (`09:00:00.500`).
 */
export function timestampText(date: Date): string {
   return date
      .toISOString()
      .replace("T", " ")
      .replace(/\.000Z$/, "")
      .replace("Z", "");
}

function ident(name: string): string {
   return duckdbIdentifier(name);
}

/** The DuckDB type a JSON value stands for, when no file says. */
function inferredType(values: unknown[]): string {
   const present = values.filter((v) => v !== null && v !== undefined);
   if (present.length === 0) return "VARCHAR";
   if (present.every((v) => typeof v === "boolean")) return "BOOLEAN";
   if (present.every((v) => v instanceof Date)) return "TIMESTAMP";
   if (present.every((v) => typeof v === "number")) {
      return present.every((v) => Number.isInteger(v)) ? "BIGINT" : "DOUBLE";
   }
   return "VARCHAR";
}

/** What one fixture database is built from. */
export interface FixtureBuild {
   set?: FixtureSet;
   inline: InlineFixture[];
}

/** One connection's fixture databases, and the setup that attaches them. */
export interface FixtureConnection {
   connection: string;
   files: string[];
   /** Statements, one per line, run when Publisher opens the connection. */
   setupSQL: string;
}

/**
 * Build the fixture databases for `connections` into `outDir`: one DuckDB
 * file per connection (and one per catalog a three-part name uses), and the
 * setup SQL that attaches them read-only, pins the clock and sets the zone.
 * Every connection gets one, so a connection the set has no table for is an
 * empty database, and a model reading it fails to compile naming the table.
 */
export async function buildFixtureDatabases(
   build: FixtureBuild,
   connections: readonly string[],
   outDir: string,
   clock: { now?: string; timezone?: string },
   /**
    * The DuckDB options that confine a connection to `root`: the run's
    * `localLockedDuckDBOptions` (duckdb_lockdown.ts), passed in so this
    * module stays below the DuckDB layer.
    */
   lockdown: (root: string) => Record<string, unknown>,
): Promise<{ connections: FixtureConnection[]; problems: FixtureProblem[] }> {
   fs.mkdirSync(outDir, { recursive: true });
   const problems: FixtureProblem[] = [];
   const tables = new Map<string, FixtureTable>(build.set?.tables ?? []);
   const inlineByTable = new Map<string, TestRow[]>();
   for (const inline of build.inline) {
      inlineByTable.set(inline.table, [
         ...(inlineByTable.get(inline.table) ?? []),
         ...inline.rows,
      ]);
      if (!tables.has(inline.table)) {
         const parts = inline.table.split(".");
         if (!validTableName(inline.table)) {
            problems.push({
               code: TEST_FIXTURE_NAME_INVALID_CODE,
               message: `fixture_rows names table "${inline.table}", which is not <connection>.<handle>`,
            });
            continue;
         }
         const reserved = reservedNameProblem(inline.table);
         if (reserved) {
            problems.push({
               code: TEST_FIXTURE_NAME_INVALID_CODE,
               message: `fixture_rows table "${inline.table}" ${reserved}`,
            });
            continue;
         }
         tables.set(inline.table, {
            name: inline.table,
            connection: parts[0],
            parts: parts.slice(1),
         });
      }
   }
   // A fixture stands in for a connection the environment declares; one
   // named for any other would give the run a connection the deployment
   // does not have.
   const declared = new Set(connections);
   for (const [name, t] of [...tables]) {
      if (declared.has(t.connection) || t.connection === "duckdb") continue;
      tables.delete(name);
      problems.push({
         ...(t.file ? { file: t.file } : {}),
         code: TEST_FIXTURE_NAME_INVALID_CODE,
         message: `${t.file ? path.basename(t.file) : `fixture_rows table "${name}"`} names the connection ${t.connection}, which the environment does not declare; name a connection it declares (${[...declared].sort().join(", ") || "it declares none"})`,
      });
   }
   const names = declared;
   const out: FixtureConnection[] = [];
   for (const connection of [...names].sort()) {
      if (connection === "duckdb") continue; // the package's own sandbox
      const own = [...tables.values()].filter(
         (t) => t.connection === connection,
      );
      // Group by catalog: a three-part name lands in its own attached file.
      const byCatalog = new Map<string, FixtureTable[]>();
      for (const t of own) {
         const catalog = t.parts.length === 3 ? t.parts[0] : "";
         byCatalog.set(catalog, [...(byCatalog.get(catalog) ?? []), t]);
      }
      if (!byCatalog.has("")) byCatalog.set("", []);
      const files: string[] = [];
      const lines: string[] = [];
      const mainAlias = mainAliasOf(connection);
      for (const [catalog, list] of byCatalog) {
         const file = path.join(
            outDir,
            `${connection}${catalog ? `.${catalog}` : ""}.duckdb`,
         );
         fs.rmSync(file, { force: true });
         await writeDatabase(
            file,
            list,
            build,
            inlineByTable,
            problems,
            lockdown,
         );
         files.push(file);
         lines.push(
            `ATTACH ${duckdbLiteral(file)} AS ${ident(catalog || mainAlias)} (READ_ONLY);`,
         );
      }
      lines.push(`USE ${ident(mainAlias)};`);
      if (clock.timezone) {
         lines.push(`SET TimeZone = ${sqlLiteral(clock.timezone)};`);
      }
      if (clock.now) {
         // Malloy writes `now` on DuckDB as LOCALTIMESTAMP, which DuckDB
         // reads through this macro: defining it pins `now` (testing
         // design, 3.3). Not a documented DuckDB interface; the runner's own
         // spec catches an upgrade that breaks it.
         const local = localWallTime(new Date(clock.now), clock.timezone);
         lines.push(
            `CREATE OR REPLACE TEMP MACRO current_localtimestamp() AS TIMESTAMP '${local}';`,
         );
      }
      out.push({ connection, files, setupSQL: lines.join("\n") });
   }
   return { connections: out, problems };
}

/** The wall time of `instant` in `zone` (UTC without one): `now` as Malloy reads it. */
export function localWallTime(instant: Date, zone?: string): string {
   if (!zone) return timestampText(instant);
   const parts = new Intl.DateTimeFormat("en-CA", {
      timeZone: zone,
      year: "numeric",
      month: "2-digit",
      day: "2-digit",
      hour: "2-digit",
      minute: "2-digit",
      second: "2-digit",
      hourCycle: "h23",
   }).formatToParts(instant);
   const get = (type: string) =>
      parts.find((p) => p.type === type)?.value ?? "00";
   // Every zone's offset is whole seconds, so the milliseconds carry over.
   const ms = instant.getUTCMilliseconds();
   const fraction = ms === 0 ? "" : `.${String(ms).padStart(3, "0")}`;
   return `${get("year")}-${get("month")}-${get("day")} ${get("hour")}:${get("minute")}:${get("second")}${fraction}`;
}

async function writeDatabase(
   file: string,
   tables: FixtureTable[],
   build: FixtureBuild,
   inlineByTable: Map<string, TestRow[]>,
   problems: FixtureProblem[],
   lockdown: (root: string) => Record<string, unknown>,
): Promise<void> {
   // Locked to the set's directory, as the run's fixture connections are:
   // `read_csv` and its siblings read the set's own files and nothing else.
   const db = new DuckDBConnection({
      name: "fixture_builder",
      databasePath: file,
      ...lockdown(build.set?.dir || path.dirname(file)),
   });
   try {
      for (const table of tables) {
         const rel =
            table.parts.length === 3 ? table.parts.slice(1) : table.parts;
         if (rel.length === 2) {
            await db.runSQL(`CREATE SCHEMA IF NOT EXISTS ${ident(rel[0])}`);
         }
         const target = rel.map(ident).join(".");
         const defaults = build.set?.defaults[table.name] ?? {};
         try {
            if (table.file && table.format) {
               const reader =
                  table.format === "csv"
                     ? `read_csv(${sqlLiteral(table.file)}, header = true, auto_detect = true)`
                     : table.format === "parquet"
                       ? `read_parquet(${sqlLiteral(table.file)})`
                       : `read_json_auto(${sqlLiteral(table.file)})`;
               await db.runSQL(
                  `CREATE TABLE ${target} AS SELECT * FROM ${reader}`,
               );
               const columns = await describe(db, target);
               // A default for a column the file leaves out fills every row.
               for (const [column, value] of Object.entries(defaults)) {
                  if (columns.has(column)) continue;
                  await db.runSQL(
                     `ALTER TABLE ${target} ADD COLUMN ${ident(column)} ${inferredType([value])} DEFAULT ${sqlLiteral(value)}`,
                  );
               }
            }
            const inline = inlineByTable.get(table.name);
            if (inline) {
               await replaceRows(db, target, table, inline, defaults, problems);
            } else if (!table.file) {
               // Defaults alone, no rows: an empty table of those columns.
               await createFromValues(db, target, [], defaults);
            }
         } catch (error) {
            problems.push({
               file: table.file,
               code: TEST_FIXTURE_UNREADABLE_CODE,
               message: `fixture table ${table.name} could not be loaded: ${error instanceof Error ? error.message : String(error)}`,
            });
         }
      }
   } finally {
      await db.close();
   }
}

async function describe(
   db: DuckDBConnection,
   target: string,
): Promise<Map<string, string>> {
   // Bounded: a plain runSQL answers only its first 10 rows, one per column.
   const { rows } = await runSQLBounded(db, `DESCRIBE ${target}`);
   return new Map(
      rows.map((r) => [String(r.column_name), String(r.column_type)]),
   );
}

/** Replace a table's rows with a test's inline rows, typed as its file types them. */
async function replaceRows(
   db: DuckDBConnection,
   target: string,
   table: FixtureTable,
   rows: TestRow[],
   defaults: Record<string, TestScalar>,
   problems: FixtureProblem[],
): Promise<void> {
   if (!table.file) {
      await createFromValues(db, target, rows, defaults);
      return;
   }
   const columns = await describe(db, target);
   for (const row of rows) {
      for (const key of Object.keys(row)) {
         if (!columns.has(key)) {
            problems.push({
               code: TEST_FIXTURE_UNKNOWN_COLUMN_CODE,
               message: `fixture_rows for ${table.name} sets "${key}", which ${path.basename(table.file)} has no column for`,
            });
         }
      }
   }
   await db.runSQL(`DELETE FROM ${target}`);
   for (const row of rows) {
      const values = [...columns].map(([column, type]) => {
         // Own keys only: a column named `constructor` is not the row's.
         const v = Object.hasOwn(row, column)
            ? row[column]
            : Object.hasOwn(defaults, column)
              ? defaults[column]
              : null;
         return `CAST(${sqlLiteral(v ?? null)} AS ${type})`;
      });
      await db.runSQL(`INSERT INTO ${target} VALUES (${values.join(", ")})`);
   }
}

/** A table with no file: its columns are the rows' and the defaults'. */
async function createFromValues(
   db: DuckDBConnection,
   target: string,
   rows: TestRow[],
   defaults: Record<string, TestScalar>,
): Promise<void> {
   const names = [
      ...new Set([
         ...rows.flatMap((r) => Object.keys(r)),
         ...Object.keys(defaults),
      ]),
   ];
   if (names.length === 0) {
      throw new Error("it has no rows and no defaults, so it has no columns");
   }
   const types = names.map((n) =>
      inferredType([
         ...rows.map((r) => (Object.hasOwn(r, n) ? r[n] : undefined)),
         Object.hasOwn(defaults, n) ? defaults[n] : undefined,
      ]),
   );
   await db.runSQL(
      `CREATE TABLE ${target} (${names.map((n, i) => `${ident(n)} ${types[i]}`).join(", ")})`,
   );
   for (const row of rows) {
      const values = names.map(
         (n, i) =>
            `CAST(${sqlLiteral(Object.hasOwn(row, n) ? row[n] : Object.hasOwn(defaults, n) ? defaults[n] : null)} AS ${types[i]})`,
      );
      await db.runSQL(`INSERT INTO ${target} VALUES (${values.join(", ")})`);
   }
}
