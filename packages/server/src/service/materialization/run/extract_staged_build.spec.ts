// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The staged build over a DuckLake destination on local files, a real
 * DuckDB origin, and an origin read that renders every column as text, as
 * an exact-text origin's read does: an incremental delta's watermark bound
 * is applied to the query as planned, then read, so a decimal, a bigint or
 * a timestamp watermark is compared as its own type, never as text ('10' <
 * '9' as text).
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { spyOnDuckDB } from "../../../test_helpers/duckdb_prototype_spy";
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { fileLake, type FileLake } from "../../../test_helpers/extract_lake";
import { withQueryMetadataOn } from "../../../test_helpers/materialization_service_harness";
import { recordConnectionType } from "../../connections/connection_type";
import { installDuckDBStatementGate } from "../../duckdb/duckdb_statement_gate";
import {
   describeExtractColumns,
   describeOutputTypes,
} from "../../extracts/describe_extract";
import type { VersionContract } from "../../inputs/contract";
import { LiveChecks } from "../../inputs/live_checks";
import { InputObservations } from "../../inputs/observations";
import type { PlannedExtract } from "../domain/extract_generation";
import { checkExtractInstructions } from "../domain/extract_instructions";
import type { ManifestEntry } from "../domain/types";
import { SUBSELECTS, type SqlSubselect } from "../subselect";
import { type ExtractBuildContext } from "./extract_build";
import { buildExtracts } from "../../../test_helpers/extract_builds";

let lake: FileLake;
let duck: DuckDBConnection;

let dir: string;

// The statement gate production installs on every DuckDB connection.
installDuckDBStatementGate();

beforeEach(async () => {
   lake = await fileLake();
   // A file of its own: in-memory instances are shared in a process.
   dir = fs.mkdtempSync(path.join(os.tmpdir(), "staged-build-"));
   duck = recordConnectionType(
      new DuckDBConnection("duck", path.join(dir, "origin.duckdb")),
      "duckdb",
   );
});

afterEach(async () => {
   lake.restore();
   await duck.close();
   fs.rmSync(dir, { recursive: true, force: true });
});

/** Every column as its text, as an exact-text origin's read renders it. */
const asText = (columns: readonly string[]) => (sql: string) =>
   `SELECT ${columns.map((c) => `CAST(__t."${c}" AS VARCHAR) AS "${c}"`).join(", ")} FROM (${sql}) AS __t`;

function context(columns: readonly string[]): ExtractBuildContext {
   return {
      owner: "e1/pkg",
      environment: {
         getApiConnection: () => ({ name: "duck", type: "duckdb" }) as never,
         getStorageDestination: () => lake.destination,
         getEnvironmentPath: () => lake.environmentPath,
      },
      managedSchemas: async () => new Set(["main"]),
      originConnection: async () => duck,
      describeOrigin: (connection, sql, options) =>
         describeExtractColumns(connection, { sql, columns: [] }, options),
      originReads: new Map([
         [
            "duckdb",
            () => ({ wrap: asText(columns), checks: [], findings: () => [] }),
         ],
      ]),
   };
}

function planned(name: string, type: string): PlannedExtract {
   const address = `${name}__x0123456789abcdef`;
   return {
      sourceEntityId: address,
      sourceID: `${name}@a.malloy`,
      target: `credible.${name}`,
      connection: "credible",
      table: `${name}`,
      address,
      queryName: name,
      modelPath: "a.malloy",
      line: 0,
      destination: { name: "lake", schema: "main" },
      originConnection: "duck",
      originDialect: "duckdb",
      sql: `SELECT id, w FROM ${name}`,
      columns: [
         { name: "id", type: "number" },
         { name: "w", type },
      ],
      upstreams: [],
      upstreamAddresses: {},
      exactCompare: [],
      incremental: { watermark: "w", mergeKey: "id" },
   };
}

async function build(
   p: PlannedExtract,
   generation: number,
   ctx: ExtractBuildContext,
   base?: ManifestEntry,
) {
   const checked = checkExtractInstructions(
      [
         {
            sourceEntityId: p.sourceEntityId,
            materializedTableId: `m-${generation}`,
            physicalTableName: base
               ? base.physicalTableName
               : `${p.address}__g${generation}`,
            destination: "lake",
            generation,
            extract: {
               ...(base
                  ? {
                       mode: "incremental" as const,
                       base: {
                          generation: base.generation!,
                          entry: base,
                       },
                    }
                  : {}),
            },
         },
      ],
      [p],
   );
   expect(checked.problems).toEqual([]);
   const result = await buildExtracts(checked.extracts, ctx);
   return {
      entry: result.entries[p.sourceEntityId],
      failure: result.failures[p.sourceEntityId],
   };
}

describe("a staged incremental build under a text-rendering read", () => {
   for (const { name, type, malloy, before, after } of [
      {
         name: "dec",
         type: "DECIMAL(10,2)",
         malloy: "number",
         before: ["9.50"],
         after: ["9.75", "10.25"],
      },
      {
         name: "big",
         type: "BIGINT",
         malloy: "number",
         before: ["9"],
         after: ["9", "10"],
      },
      {
         name: "ts",
         type: "TIMESTAMP",
         malloy: "timestamp",
         before: ["2026-01-09 00:00:00"],
         after: ["2026-01-09 12:00:00", "2026-01-10 00:00:00"],
      },
   ]) {
      it(`bounds a ${type} watermark as its own type, then reads the delta as text`, async () => {
         await duck.runSQL(`CREATE TABLE ${name} (id INTEGER, w ${type})`);
         await duck.runSQL(`INSERT INTO ${name} VALUES (1, '${before[0]}')`);
         const p = planned(name, malloy);
         const ctx = context(["id", "w"]);
         const g1 = await build(p, 1, ctx);
         expect(g1.failure).toBeUndefined();
         // A changed row at the mark and a new one past it: as text, the
         // new one sorts below the mark and would be missed.
         await duck.runSQL(`UPDATE ${name} SET w = '${after[0]}' WHERE id = 1`);
         await duck.runSQL(`INSERT INTO ${name} VALUES (2, '${after[1]}')`);
         const g2 = await build(p, 2, ctx, g1.entry);
         expect(g2.failure).toBeUndefined();
         const rows = await lake.query(
            `SELECT list(CAST(w AS VARCHAR) ORDER BY id) AS w, typeof(any_value(w)) AS t FROM lake.main.${p.address}__g1 AT (VERSION => ${g2.entry.extract!.snapshot})`,
         );
         expect(rows[0]).toEqual({ w: after, t: type });
      });
   }
});

it("checks its inputs again inside its transaction, on the origin that it just read", async () => {
   await duck.runSQL("CREATE TABLE t (id INTEGER, w BIGINT)");
   await duck.runSQL("INSERT INTO t VALUES (1, 9)");
   const version = { environmentId: "e", packageName: "p", versionId: "1" };
   const checks = new LiveChecks({
      observations: await InputObservations.open({
         listInputObservations: async () => [],
         putInputObservations: async () => {},
      }),
      connections: () => ({
         edits: () => 0,
         openedDialect: () => undefined,
         settings: () => ({
            config: { name: "duck", type: "duckdb" } as never,
            editedAt: new Date(0),
         }),
         open: async () => duck,
      }),
      describe: describeOutputTypes,
      intervalMs: () => 900_000,
   });
   checks.hold(version, {
      inputs: [
         {
            connectionName: "duck",
            handle: "t",
            kind: "table",
            origin: "inferred",
            columns: [{ name: "w", type: "number", nativeType: "BIGINT" }],
            schema: { dialect: "duckdb" },
         },
      ],
   } as unknown as VersionContract);
   const form = {
      query: {
         structRef: { type: "table", connection: "duck", tablePath: "t" },
         pipeline: [],
      },
      contents: {},
      givens: undefined,
   };
   const answers: string[] = [];
   const ctx = {
      ...context(["id", "w"]),
      refusedInput: async () => {
         const answer = await checks.permitToBuild({
            version,
            loadedAt: new Date(0),
            facts: [],
            connectionOf: async () => duck,
            isStored: () => false,
            forms: { built: form, written: form },
         });
         answers.push(Object.keys(answer)[0]);
         return "permit" in answer ? undefined : new Error("changed");
      },
   };
   expect(
      (await build(planned("t", "number"), 1, ctx)).failure,
   ).toBeUndefined();
   expect(answers).toEqual(["permit", "permit"]);
   await duck.runSQL("ALTER TABLE t ALTER w TYPE VARCHAR");
   const { failure } = await build(planned("t", "number"), 2, ctx);
   expect(failure).toBeDefined();
   expect(answers).toEqual(["permit", "permit", "refused"]);
});

describe("a staged build's check columns", () => {
   /** A read adding check `c` (and its witness `w`) computed by `check`. */
   function checked(check: string, witness?: string): ExtractBuildContext {
      return {
         ...context([]),
         originReads: new Map([
            [
               "duckdb",
               () => ({
                  wrap: (sql: string) =>
                     `SELECT __t.*, ${check} AS "c"${witness ? `, ${witness} AS "cw"` : ""} FROM (${sql}) AS __t`,
                  checks: ["c"],
                  ...(witness ? { witnesses: { c: "cw" } } : {}),
                  findings: (row: Record<string, unknown>) =>
                     Number(row.c) === 0
                        ? [
                             {
                                code: "extract-precision-lost" as const,
                                severity: "error" as const,
                                location: {
                                   file: "a.malloy",
                                   queryName: "chk",
                                },
                                message: `chk holds ${String(row.cw)}`,
                                why: "w",
                                fix: [],
                             },
                          ]
                        : [],
               }),
            ],
         ]),
      };
   }

   beforeEach(async () => {
      await duck.runSQL("CREATE TABLE chk (id INTEGER, w INTEGER)");
      await duck.runSQL("INSERT INTO chk VALUES (1, 10), (2, 9), (3, 2)");
   });

   it("are integers: a flag on any row fails the build, naming its witness's value", async () => {
      const p = { ...planned("chk", "number"), incremental: undefined };
      const failed = await build(
         p,
         1,
         checked(
            `CASE WHEN __t.id = 3 THEN 0 ELSE 1 END`,
            `CASE WHEN __t.id = 3 THEN CAST(__t.w AS VARCHAR) END`,
         ),
      );
      expect(failed.failure).toMatchObject({
         code: "extract_finding",
         extractFinding: { code: "extract-precision-lost" },
         reason: "chk holds 2",
      });
   });

   it("fail the build on a value other than 0 and 1, never reading it as text", async () => {
      // As text, '10' sorts below '2' and '9': a check of 10, 9 and 2 would
      // read 10 as its least value.
      const p = { ...planned("chk", "number"), incremental: undefined };
      const failed = await build(p, 1, checked("__t.w"));
      expect(failed.failure?.reason).toContain(
         "its origin read's check c holds a value other than 0 and 1",
      );
   });

   it("are left out of the copy, witnesses included", async () => {
      const p = { ...planned("chk", "number"), incremental: undefined };
      const built = await build(p, 1, checked("1", "CAST(NULL AS VARCHAR)"));
      expect(built.failure).toBeUndefined();
      expect(built.entry.schema?.map((c) => c.name)).toEqual(["id", "w"]);
   });
});

describe("a staged build's output names", () => {
   for (const name of [
      "__publisher_total",
      "__publisher_precision_0",
      "__PUBLISHER_witness_0",
   ]) {
      it(`refuses an output named ${name}, a name the read reserves for its own columns`, async () => {
         await duck.runSQL(
            `CREATE TABLE IF NOT EXISTS reserved (id INTEGER, ts TIMESTAMP_NS)`,
         );
         const p = {
            ...planned("reserved", "number"),
            incremental: undefined,
            sql: `SELECT id AS "${name}", ts FROM reserved`,
         };
         const failed = await build(p, 1, {
            ...context([]),
            originReads: undefined,
         });
         expect(failed.failure).toMatchObject({ retryable: false });
         expect(failed.failure?.reason).toContain(
            `its query outputs ${name}, a name the build's read reserves for the columns it adds (__publisher_…): give the output another name`,
         );
      });
   }

   it("refuses outputs whose names differ only in case, which the copy cannot hold apart", async () => {
      await duck.runSQL("CREATE TABLE cased (id INTEGER)");
      const p = {
         ...planned("cased", "number"),
         incremental: undefined,
         sql: 'SELECT id AS "a", id + 1 AS "A" FROM cased',
      };
      const failed = await build(p, 1, context([]));
      expect(failed.failure?.reason).toContain(
         "its query outputs a and A, which the copy cannot hold as two columns: DuckDB names columns case-insensitively",
      );
   });
});

describe("a staged build whose read ends early", () => {
   it("fails, not retryable, when the stream ends before its own total, writing nothing", async () => {
      await duck.runSQL("CREATE TABLE early (id INTEGER, w INTEGER)");
      await duck.runSQL("INSERT INTO early VALUES (1, 1), (2, 2)");
      const p = { ...planned("early", "number"), incremental: undefined };
      const own = duck.runSQLStream.bind(duck);
      duck.runSQLStream = async function* (sql: string) {
         for await (const row of own(sql, { rowLimit: 100 })) {
            yield row;
            return;
         }
      };
      const failed = await build(p, 1, {
         ...context(["id", "w"]),
         originReads: undefined,
      });
      expect(failed.failure).toMatchObject({ retryable: false });
      expect(failed.failure?.reason).toContain(
         "streamed 1 rows of a read whose own total is 2: the stream ended early, so nothing is written",
      );
      expect(
         await lake.query(
            `SELECT count(*) AS n FROM duckdb_tables() WHERE table_name = '${p.address}__g1'`,
         ),
      ).toEqual([{ n: "0" }]);
   });
});

describe("a staged build's origin reads", () => {
   withQueryMetadataOn();

   it("carry the run's query metadata, full and incremental, the enforced layer winning", async () => {
      await duck.runSQL("CREATE TABLE tagged (id INTEGER, w INTEGER)");
      await duck.runSQL("INSERT INTO tagged VALUES (1, 1), (2, 2)");
      const bags: unknown[] = [];
      const original = duck.runSQLStream.bind(duck);
      const spy = spyOn(duck, "runSQLStream").mockImplementation(
         (sql, options) => {
            bags.push(options?.queryMetadata);
            return original(sql, options);
         },
      );
      const ctx: ExtractBuildContext = {
         ...context(["id", "w"]),
         environment: {
            getApiConnection: () =>
               ({
                  name: "duck",
                  type: "duckdb",
                  queryMetadata: { billing: "self" },
                  queryMetadataEnforced: { billing: "cc-1" },
               }) as never,
            getStorageDestination: () => lake.destination,
            getEnvironmentPath: () => lake.environmentPath,
         },
         buildMetadata: {
            packageMaterialization: {
               queryMetadata: { team: "finance" },
            } as never,
            context: { queryClass: "materialize", runId: "run-7" },
         },
      };
      try {
         const p = planned("tagged", "number");
         const first = await build(p, 1, ctx);
         expect(first.failure).toBeUndefined();
         await duck.runSQL("INSERT INTO tagged VALUES (3, 3)");
         const second = await build(p, 2, ctx, first.entry);
         expect(second.failure).toBeUndefined();
      } finally {
         spy.mockRestore();
      }
      const expected = {
         team: "finance",
         billing: "cc-1",
         class: "materialize",
         run_id: "run-7",
         source: "tagged",
      };
      expect(bags).toEqual([expected, expected]);
   });
});

describe("a staged incremental build", () => {
   it("reseeds rather than narrow a delta into a base whose column type the origin widened", async () => {
      await duck.runSQL(
         "CREATE TABLE wide (id INTEGER, w INTEGER, v DECIMAL(10,2))",
      );
      await duck.runSQL("INSERT INTO wide VALUES (1, 1, 1.25)");
      const p = {
         ...planned("wide", "number"),
         sql: "SELECT id, w, v FROM wide",
         columns: [
            { name: "id", type: "number" },
            { name: "w", type: "number" },
            { name: "v", type: "number" },
         ],
      };
      const ctx = { ...context([]), originReads: undefined };
      const g1 = await build(p, 1, ctx);
      expect(g1.failure).toBeUndefined();
      await duck.runSQL("ALTER TABLE wide ALTER v TYPE DECIMAL(12,4)");
      await duck.runSQL("INSERT INTO wide VALUES (2, 2, 9.8765)");
      const g2 = await build(p, 2, ctx, g1.entry);
      expect(g2.entry).toBeUndefined();
      expect(g2.failure?.reason).toContain(
         "wide.v reads as DECIMAL(12,4) where wide__x0123456789abcdef__g1 holds DECIMAL(10,2): a delta would change its values to fit, so reseed with a full generation",
      );
      // A standalone run reseeds in the same run, and holds the value.
      const reseeded = await build(
         p,
         2,
         { ...ctx, reseedInRun: true },
         g1.entry,
      );
      expect(reseeded.failure).toBeUndefined();
      expect(
         await lake.query(
            `SELECT list(CAST(v AS VARCHAR) ORDER BY id) AS v FROM lake.main.wide__x0123456789abcdef__g2`,
         ),
      ).toEqual([{ v: ["1.2500", "9.8765"] }]);
   });

   it("reads its delta from the origin before it opens the destination's transaction", async () => {
      await duck.runSQL("CREATE TABLE order_of (id INTEGER, w INTEGER)");
      await duck.runSQL("INSERT INTO order_of VALUES (1, 1)");
      const p = {
         ...planned("order_of", "number"),
         sql: "SELECT id, w FROM order_of",
      };
      const g1 = await build(p, 1, { ...context([]), originReads: undefined });
      expect(g1.failure).toBeUndefined();
      await duck.runSQL("INSERT INTO order_of VALUES (2, 2)");
      const events: string[] = [];
      // On the class that defines it (spyOnDuckDB): a restored spy anywhere
      // below leaves an own method shadowing other specs' spies.
      const real = DuckDBConnection.prototype.runSQL;
      const spy = spyOnDuckDB("runSQL").mockImplementation(function (
         this: DuckDBConnection,
         sql: string,
         ...rest: unknown[]
      ) {
         if (/^\s*BEGIN TRANSACTION/i.test(sql)) events.push("begin");
         return (real as (...a: unknown[]) => never).call(this, sql, ...rest);
      });
      try {
         const own = duck.runSQLStream.bind(duck);
         duck.runSQLStream = (sql: string) => {
            events.push("read");
            return own(sql, { rowLimit: 1000 });
         };
         const g2 = await build(
            p,
            2,
            { ...context([]), originReads: undefined },
            g1.entry,
         );
         expect(g2.failure).toBeUndefined();
      } finally {
         spy.mockRestore();
      }
      expect(events.indexOf("read")).toBeGreaterThanOrEqual(0);
      expect(events.indexOf("read")).toBeLessThan(events.indexOf("begin"));
   });
});

describe("a staged build of a DuckDB origin, with its exact read", () => {
   it("fails an infinite date as extract-precision-lost, never as the staged file's read error", async () => {
      await duck.runSQL("CREATE TABLE days (id INTEGER, d DATE)");
      await duck.runSQL(
         "INSERT INTO days VALUES (1, '2026-01-01'), (2, 'infinity')",
      );
      const p = {
         ...planned("days", "date"),
         incremental: undefined,
         sql: "SELECT id, d FROM days",
         columns: [
            { name: "id", type: "number" },
            { name: "d", type: "date" },
         ],
      };
      const failed = await build(p, 1, {
         ...context([]),
         originReads: undefined,
      });
      expect(failed.failure).toMatchObject({
         code: "extract_finding",
         extractFinding: { code: "extract-precision-lost" },
         reason:
            "days.d holds infinity on duck, a DATE that is infinite; the extract stores finite dates and timestamps",
         retryable: false,
      });
   });
});

describe("a staged build under a dialect that hoists its subselect's WITH", () => {
   it("nests both its read and its delta through the registered subselect", async () => {
      // As T-SQL would: the query's own WITH hoisted ahead of the outer SELECT.
      const nested: string[] = [];
      const hoisting: SqlSubselect = (sql, alias) => {
         nested.push(alias);
         return {
            with: `WITH __hoisted_${alias} AS (\n${sql}\n) `,
            from: `FROM __hoisted_${alias} AS ${alias}`,
         };
      };
      const registry = SUBSELECTS as Map<string, SqlSubselect>;
      registry.set("duckdb", hoisting);
      try {
         await duck.runSQL("CREATE TABLE hoist (id INTEGER, w INTEGER)");
         await duck.runSQL("INSERT INTO hoist VALUES (1, 1)");
         const p = {
            ...planned("hoist", "number"),
            sql: "WITH s AS (SELECT id, w FROM hoist) SELECT id, w FROM s",
         };
         const ctx = { ...context([]), originReads: undefined };
         const g1 = await build(p, 1, ctx);
         expect(g1.failure).toBeUndefined();
         await duck.runSQL("INSERT INTO hoist VALUES (2, 2)");
         const g2 = await build(p, 2, ctx, g1.entry);
         expect(g2.failure).toBeUndefined();
         // The full read, then the delta's bound and its read.
         expect(nested).toEqual([
            "__publisher_read",
            "__d",
            "__publisher_read",
         ]);
         expect(
            await lake.query(
               `SELECT list(id ORDER BY id) AS ids FROM lake.main.hoist__x0123456789abcdef__g1 AT (VERSION => ${g2.entry.extract!.snapshot})`,
            ),
         ).toEqual([{ ids: [1, 2] }]);
      } finally {
         registry.delete("duckdb");
      }
   });
});

describe("a staged build whose origin sends text that is not valid Unicode", () => {
   it("fails, not retryable, naming the column", async () => {
      await duck.runSQL("CREATE TABLE surrogate (id INTEGER, w INTEGER)");
      await duck.runSQL("INSERT INTO surrogate VALUES (1, 1)");
      const p = {
         ...planned("surrogate", "number"),
         incremental: undefined,
         sql: "SELECT id, CAST(w AS VARCHAR) AS w FROM surrogate",
      };
      duck.runSQLStream = async function* () {
         // As an NVARCHAR holding a lone surrogate arrives.
         yield { id: 1, w: "\uD800", __publisher_total: 1 };
      };
      const failed = await build(p, 1, {
         ...context([]),
         originReads: undefined,
      });
      expect(failed.failure).toMatchObject({ retryable: false });
      expect(failed.failure?.reason).toContain(
         "holds text in w that is not valid Unicode",
      );
   });
});

describe("a staged build of a UBIGINT", () => {
   it("copies 2^64-1 exactly as a UBIGINT, which DuckLake and Malloy both hold exactly", async () => {
      await duck.runSQL("CREATE TABLE ubig (id INTEGER, u UBIGINT)");
      await duck.runSQL("INSERT INTO ubig VALUES (1, 18446744073709551615)");
      const p = {
         ...planned("ubig", "number"),
         incremental: undefined,
         sql: "SELECT id, u FROM ubig",
         columns: [
            { name: "id", type: "number" },
            { name: "u", type: "number" },
         ],
      };
      const built = await build(p, 1, {
         ...context([]),
         originReads: undefined,
      });
      expect(built.failure).toBeUndefined();
      expect(
         await lake.query(
            `SELECT CAST(u AS VARCHAR) AS u, typeof(u) AS t FROM lake.main.${p.address}__g1`,
         ),
      ).toEqual([{ u: "18446744073709551615", t: "UBIGINT" }]);
   });
});
