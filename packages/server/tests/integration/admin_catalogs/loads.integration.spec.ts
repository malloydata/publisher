// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The admin `loads` endpoint (CatalogAdmin.loadTable) against a real Postgres
 * catalog and Parquet objects on a local data path: what a keyed load writes,
 * what it leaves alone, and what it refuses. Same environment as the admin
 * integration spec; skipped without it.
 */
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, beforeAll, describe, expect, it, spyOn } from "bun:test";
import { spawn } from "child_process";
import { createHash } from "crypto";
import {
   copyFileSync,
   mkdirSync,
   mkdtempSync,
   rmSync,
   writeFileSync,
} from "fs";
import { tmpdir } from "os";
import { dirname, join } from "path";
import type { components } from "../../../src/api";
import { ConflictError, QueryCancelledError } from "../../../src/errors";
import { logger } from "../../../src/logger";
import { resetInstrumentsForTesting } from "../../../src/telemetry";
import { startMetricsHarness } from "../../../src/test_helpers/metrics_harness";
import { pollUntil } from "../../../src/test_helpers/poll";
import {
   CatalogAdmin,
   CatalogAdminError,
   type Load,
   type LoadNoOp,
} from "../../../src/service/catalog_admin";
import {
   attachDuckLakeReadOnly,
   attachDuckLakeReadWrite,
} from "../../../src/service/connection";
import {
   createIsolatedBuildSession,
   inTransaction,
} from "../../../src/service/materialization/run/materialization_build_session";
import { canonicalSha } from "../../../src/service/package_revision";
import {
   CommittedLoadError,
   FlushOutcomeUnknownError,
   type LoadRefusalError,
   defineStorageTable,
   mergeStatements,
   mergeStorageTable,
} from "../../../src/service/materialization/run/storage_table_load";
import { startFaultProxy, type FaultProxy } from "./fault_proxy";
import { SUPERUSER, superuser } from "./superuser";

const DB = `loads_it_${process.pid}`;
const CATALOG = "lake";

async function refusal(p: Promise<unknown>): Promise<CatalogAdminError> {
   const error = await p.then(
      () => undefined,
      (e) => e,
   );
   expect(error).toBeInstanceOf(CatalogAdminError);
   return error as CatalogAdminError;
}

/** A type the load must round-trip without rewriting its rows on a retry. */
const TYPES: [string, string][] = [
   ["bigint_beyond_2_53", "9007199254740993::BIGINT + i"],
   ["integer", "i::INTEGER"],
   ["smallint", "i::SMALLINT"],
   ["utinyint", "i::UTINYINT"],
   ["ubigint", "18446744073709551612::UBIGINT + i::UBIGINT"],
   ["float", "i::FLOAT / 3"],
   ["double", "i::DOUBLE / 3"],
   ["nan", "CASE WHEN i = 1 THEN 'NaN'::DOUBLE ELSE i::DOUBLE END"],
   ["decimal", "(i / 7.0)::DECIMAL(18, 3)"],
   ["varchar", "'é' || i"],
   ["boolean", "i % 2 = 0"],
   ["date", "DATE '2026-01-01' + i::INTEGER"],
   ["timestamp", "TIMESTAMP '2026-01-01 00:00:00.123456' + to_hours(i)"],
   ["timestamptz", "TIMESTAMPTZ '2026-01-01 00:00:00+00' + to_hours(i)"],
   ["time", "TIME '01:02:03.456' + to_minutes(i)"],
   ["blob", "('\\x01\\xAB' || i)::BLOB"],
   ["uuid", "uuid()"],
   ["list", "[i, i + 1]"],
   ["struct", "{'a': i, 'b': 'x' || i}"],
   ["map", "MAP {'k': i}"],
   ["nullable", "CASE WHEN i % 2 = 0 THEN NULL ELSE i END"],
];

describe.skipIf(!SUPERUSER)("loads", () => {
   const root = mkdtempSync(join(tmpdir(), "loads-it-"));
   const dataPath = join(root, "data");
   const conninfo = `${SUPERUSER} dbname=${DB}`;
   const disposers: (() => Promise<void>)[] = [];
   let admin: CatalogAdmin;
   let fixtures: DuckDBConnection;
   let reader: DuckDBConnection;
   let writer: DuckDBConnection;
   let counter = 0;

   /** Writes a Parquet object under `base` and returns its URI. */
   async function parquet(
      select: string,
      base = dataPath,
      name = `o${counter++}`,
   ): Promise<string> {
      const file = join(base, "staging", `${name}.parquet`);
      mkdirSync(dirname(file), { recursive: true });
      await fixtures.runSQL(`COPY (${select}) TO '${file}' (FORMAT parquet)`);
      return file;
   }

   /** Copies a fixture Parquet object under the data path and returns its URI. */
   function fixture(name: string): string {
      const file = join(dataPath, "staging", `f${counter++}_${name}`);
      mkdirSync(dirname(file), { recursive: true });
      copyFileSync(join(__dirname, "fixtures", name), file);
      return file;
   }

   async function sql(
      session: DuckDBConnection,
      text: string,
   ): Promise<Record<string, unknown>[]> {
      return (
         (await session.runSQL(text)) as unknown as {
            rows: Record<string, unknown>[];
         }
      ).rows;
   }

   /** A DuckLake session on a catalog database (the suite's by default), with its own disposer. */
   async function openSession(
      name: string,
      mode: "read" | "write",
      catalog = CATALOG,
      connectionString = conninfo,
   ) {
      const { session, dispose } = createIsolatedBuildSession(name);
      disposers.push(dispose);
      const config = {
         catalog: {
            postgresConnection: { connectionString },
            metadataSchema: catalog,
         },
      } as Parameters<typeof attachDuckLakeReadOnly>[2];
      await (
         mode === "read" ? attachDuckLakeReadOnly : attachDuckLakeReadWrite
      )(session, catalog, config);
      return { session, dispose };
   }

   /** A DuckLake session on the catalog database, as a replica's would be. */
   async function attached(
      name: string,
      mode: "read" | "write",
      catalog = CATALOG,
   ): Promise<DuckDBConnection> {
      return (await openSession(name, mode, catalog)).session;
   }

   const load = async (
      table: string,
      body: Record<string, unknown>,
      catalog = CATALOG,
   ) => (await admin.loadTable(catalog, "s", table, body)).load;

   const merge = (
      table: string,
      objects: string[],
      extra: Record<string, unknown> = {},
   ) => load(table, { mode: "merge", key: ["id"], objects, ...extra });

   const rowsOf = (table: string, columns = "id::INTEGER AS id, v") =>
      sql(reader, `SELECT ${columns} FROM ${CATALOG}.s.${table} ORDER BY id`);

   const snapshotId = async () => (await admin.listSnapshots(CATALOG, 1))[0].id;

   /** The ids of a table's live data files. */
   async function dataFileIds(table: string): Promise<number[]> {
      return (
         await superuser(
            `select f.data_file_id::int as id from ${CATALOG}.ducklake_data_file f join ${CATALOG}.ducklake_table t ` +
               `on f.table_id = t.table_id where t.table_name = '${table}' and t.end_snapshot is null and f.end_snapshot is null order by 1`,
            DB,
         )
      ).map((row) => Number(row.id));
   }

   const dataFiles = async (table: string) => (await dataFileIds(table)).length;

   async function inlinedRows(catalog: string, table: string): Promise<number> {
      let rows = 0;
      for (const { table_name } of await superuser(
         `select i.table_name from ${catalog}.ducklake_inlined_data_tables i join ${catalog}.ducklake_table t ` +
            `on i.table_id = t.table_id where t.table_name = '${table}' and t.end_snapshot is null`,
         DB,
      )) {
         const [row] = await superuser(
            `select count(*)::int as n from ${catalog}."${String(table_name)}" where end_snapshot is null`,
            DB,
         );
         rows += Number(row.n);
      }
      return rows;
   }

   /** The statement_usage records the callback's loads emit. */
   async function metered(run: () => Promise<unknown>) {
      const spy = spyOn(logger, "info");
      try {
         await run().catch(() => undefined);
         return (
            spy.mock.calls as unknown as [unknown, Record<string, unknown>][]
         )
            .filter((c) => c[0] === "statement_usage")
            .map((c) => c[1]);
      } finally {
         spy.mockRestore();
      }
   }

   /** What `run` answers, and the statements every DuckDB session ran meanwhile. */
   async function recorded<T>(run: () => Promise<T>) {
      const original = DuckDBConnection.prototype.runSQL;
      const seen: string[] = [];
      const spy = spyOn(
         DuckDBConnection.prototype,
         "runSQL",
      ).mockImplementation(function (
         this: DuckDBConnection,
         ...args: Parameters<typeof original>
      ) {
         seen.push(args[0]);
         return original.apply(this, args);
      });
      try {
         return { value: await run(), seen };
      } finally {
         spy.mockRestore();
      }
   }

   beforeAll(async () => {
      await superuser(`DROP DATABASE IF EXISTS ${DB} WITH (FORCE)`);
      await superuser(`CREATE DATABASE ${DB}`);
      admin = new CatalogAdmin({
         catalogDatabase: conninfo,
         // A short wait, so a spec that holds the slot sees the refusal in milliseconds.
         loadSlotWaitMillis: 300,
      });
      await admin.createCatalog({
         name: CATALOG,
         dataPath,
         encrypted: true,
         schemas: ["s"],
      });
      fixtures = new DuckDBConnection(
         "fixtures",
         ":memory:",
         mkdtempSync(join(tmpdir(), "fx-")),
      );
      reader = await attached("loads_reader", "read");
      writer = await attached("loads_writer", "write");
   });

   afterAll(async () => {
      for (const dispose of disposers) await dispose();
      await fixtures?.close();
      rmSync(root, { recursive: true, force: true });
      await superuser(`DROP DATABASE IF EXISTS ${DB} WITH (FORCE)`);
   });

   describe("merge", () => {
      it("creates the table, then inserts new keys, replaces changed ones and leaves the rest", async () => {
         const first = await parquet(
            "SELECT i AS id, 'v' || i AS v FROM range(1, 6) t(i)",
         );
         expect(await merge("basic", [first])).toMatchObject({
            rowsInserted: 5,
            rowsReplaced: 0,
            rowsUnchanged: 0,
            rowsDeleted: 0,
            rowCount: 5,
            cursorMax: null,
         });
         const second = await parquet(
            "SELECT * FROM (VALUES (2, 'changed'), (5, 'v5'), (6, 'new')) t(id, v)",
         );
         expect(await dataFiles("basic")).toBeGreaterThan(0);
         expect(await merge("basic", [second])).toMatchObject({
            rowsInserted: 1,
            rowsReplaced: 1,
            rowsUnchanged: 1,
            rowsDeleted: 0,
            rowCount: 6,
            cursorMax: null,
         });
         expect(await rowsOf("basic")).toEqual([
            { id: 1, v: "v1" },
            { id: 2, v: "changed" },
            { id: 3, v: "v3" },
            { id: 4, v: "v4" },
            { id: 5, v: "v5" },
            { id: 6, v: "new" },
         ]);
         expect(await merge("basic", [second])).toMatchObject({
            rowsInserted: 0,
            rowsReplaced: 0,
            rowsUnchanged: 3,
            rowsDeleted: 0,
            rowCount: 6,
            cursorMax: null,
         });
      });

      it("keeps the latest row of a key, across objects by their order and within one by its row", async () => {
         const a = await parquet(
            "SELECT * FROM (VALUES (1, 'a1'), (1, 'a1-later'), (2, 'a2')) t(id, v)",
         );
         const b = await parquet("SELECT * FROM (VALUES (2, 'b2')) t(id, v)");
         const result = await merge("dedupe", [a, b]);
         expect([result.rowsInserted, result.rowCount]).toEqual([2, 2]);
         expect(await rowsOf("dedupe")).toEqual([
            { id: 1, v: "a1-later" },
            { id: 2, v: "b2" },
         ]);
         await merge("dedupe", [b, a]);
         expect(await rowsOf("dedupe")).toEqual([
            { id: 1, v: "a1-later" },
            { id: 2, v: "a2" },
         ]);
      });

      it("refuses a URI listed twice, before anything is written", async () => {
         const a = await parquet("SELECT 1 AS id, 'x' AS v");
         const error = await refusal(merge("dupe_uri", [a, a]));
         expect([error.status, error.reason]).toEqual([400, "INVALID_REQUEST"]);
         expect(await admin.listTables(CATALOG, "s")).not.toContainEqual(
            expect.objectContaining({ name: "dupe_uri" }),
         );
      });

      it("heals a key stored twice by rewriting it once, when the load allows the deleted copy", async () => {
         const a = await parquet("SELECT 1 AS id, 'x' AS v");
         await merge("heal", [a]);
         await sql(writer, `INSERT INTO ${CATALOG}.s.heal VALUES (1, 'x')`);
         expect(await rowsOf("heal")).toHaveLength(2);
         expect(await merge("heal", [a], { maxDeletedRows: 1 })).toMatchObject({
            rowsInserted: 0,
            rowsReplaced: 1,
            rowsUnchanged: 0,
            rowsDeleted: 1,
            rowCount: 1,
            cursorMax: null,
         });
         expect(await rowsOf("heal")).toEqual([{ id: 1, v: "x" }]);
      });

      it("refuses to heal a key stored twice when the load sends no maxDeletedRows, which is 0, and writes nothing", async () => {
         const a = await parquet("SELECT 1 AS id, 'x' AS v");
         await merge("heal_guard", [a]);
         await sql(
            writer,
            `INSERT INTO ${CATALOG}.s.heal_guard VALUES (1, 'x')`,
         );
         const before = await snapshotId();
         const error = await refusal(merge("heal_guard", [a]));
         expect([error.status, error.reason]).toEqual([
            422,
            "LOAD_DELETE_LIMIT_EXCEEDED",
         ]);
         expect(error.detail).toEqual({
            wouldDelete: 1,
            rowsBefore: 2,
            maxDeletedRows: 0,
         });
         expect(await snapshotId()).toBe(before);
         expect(await rowsOf("heal_guard")).toHaveLength(2);
      });

      it("matches a composite key", async () => {
         const a = await parquet(
            "SELECT * FROM (VALUES (1, 'a', 'x'), (1, 'b', 'y')) t(id, region, v)",
         );
         await load("composite", {
            mode: "merge",
            key: ["id", "region"],
            objects: [a],
         });
         const b = await parquet(
            "SELECT * FROM (VALUES (1, 'b', 'z'), (2, 'a', 'w')) t(id, region, v)",
         );
         const result = await load("composite", {
            mode: "merge",
            key: ["id", "region"],
            objects: [b],
         });
         expect([
            result.rowsInserted,
            result.rowsReplaced,
            result.rowsUnchanged,
            result.rowCount,
         ]).toEqual([1, 1, 0, 3]);
      });

      it("reads nested columns that sit before a plain one, and objects whose schemas differ", async () => {
         const a = await parquet(
            "SELECT 1 AS id, {'x': 1, 'y': {'z': 2}} AS st, [1, 2] AS l, MAP {'k': 1} AS m, 'tail' AS last",
         );
         const b = await parquet(
            "SELECT 2 AS id, {'x': 3, 'y': {'z': 4}} AS st, [3] AS l, MAP {'k': 2} AS m, 'tail2' AS last, 'extra' AS only_b",
         );
         expect(await merge("nested", [a, b])).toMatchObject({
            rowsInserted: 2,
            rowCount: 2,
         });
         const table = await admin.getTable(CATALOG, "s", "nested");
         expect(table.columns.map((c) => c.name)).toEqual([
            "id",
            "st",
            "l",
            "m",
            "last",
            "only_b",
         ]);
         expect(await merge("nested", [a, b])).toMatchObject({
            rowsInserted: 0,
            rowsReplaced: 0,
            rowsUnchanged: 2,
         });
      });

      it("writes an object with no row into a table that exists, and creates an empty table", async () => {
         const empty = await parquet("SELECT 1 AS id, 'x' AS v WHERE false");
         expect(await merge("empty_new", [empty])).toMatchObject({
            rowsInserted: 0,
            rowCount: 0,
         });
         const filled = await parquet("SELECT 1 AS id, 'x' AS v");
         await merge("empty_new", [filled]);
         expect(await merge("empty_new", [empty])).toMatchObject({
            rowsInserted: 0,
            rowCount: 1,
         });
      });
   });

   describe("idempotency", () => {
      for (const [type, expr] of TYPES) {
         it(`an identical second call changes nothing and takes no snapshot (${type})`, async () => {
            const object = await parquet(
               `SELECT i AS id, ${expr} AS v FROM range(1, 4) t(i)`,
            );
            const table = `idem_${type}`;
            const first = await merge(table, [object]);
            expect(first.rowsInserted).toBe(3);
            const before = await snapshotId();
            expect(await merge(table, [object])).toMatchObject({
               rowsInserted: 0,
               rowsReplaced: 0,
               rowsUnchanged: 3,
               rowsDeleted: 0,
               rowCount: 3,
               cursorMax: null,
            });
            expect(await snapshotId()).toBe(before);
         });
      }

      it("adds no data file when nothing changed, and one when a row did", async () => {
         const object = await parquet(
            "SELECT i AS id, 'v' || i AS v FROM range(1, 100) t(i)",
         );
         await merge("files", [object]);
         const files = await dataFiles("files");
         await merge("files", [object]);
         expect(await dataFiles("files")).toBe(files);
         const changed = await parquet("SELECT 7 AS id, 'edited' AS v");
         await merge("files", [changed]);
         expect(await dataFiles("files")).toBe(files + 1);
      });

      it("flushes rows a catalog's own inlining limit keeps in the catalog database, even when nothing changed", async () => {
         await admin.createCatalog({
            name: "inl",
            dataPath: join(root, "inl"),
            encrypted: false,
            dataInliningRowLimit: 100,
            schemas: ["s"],
         });
         const object = await parquet(
            "SELECT * FROM (VALUES (1, 'a'), (2, 'b')) t(id, v)",
            join(root, "inl"),
         );
         const body = { mode: "merge", key: ["id"], objects: [object] };
         await load("flush", body, "inl");
         expect(await inlinedRows("inl", "flush")).toBe(0);
         const inl = await attached("loads_inl", "write", "inl");
         await sql(inl, "INSERT INTO inl.s.flush VALUES (3, 'c')");
         expect(await inlinedRows("inl", "flush")).toBe(1);
         const third = await parquet(
            "SELECT * FROM (VALUES (3, 'c')) t(id, v)",
            join(root, "inl"),
         );
         expect(
            await load(
               "flush",
               { mode: "merge", key: ["id"], objects: [third] },
               "inl",
            ),
         ).toMatchObject({
            rowsUnchanged: 1,
            rowsInserted: 0,
            rowsReplaced: 0,
         });
         expect(await inlinedRows("inl", "flush")).toBe(0);
      });
   });

   describe("the commit message", () => {
      const newest = async () => (await admin.listSnapshots(CATALOG, 1))[0];

      it("is the caller's commitMessage verbatim, listed with the author publisher-admin", async () => {
         const object = await parquet("SELECT 1 AS id, 'a' AS v");
         await load("msg_given", {
            mode: "merge",
            key: ["id"],
            objects: [object],
            commitMessage: "nightly 'orders' load",
         });
         expect(await newest()).toMatchObject({
            author: "publisher-admin",
            commitMessage: "nightly 'orders' load",
         });
      });

      it("is `load <schema>.<table>` when the caller gives none", async () => {
         const object = await parquet("SELECT 1 AS id, 'a' AS v");
         await merge("msg_default", [object]);
         expect(await newest()).toMatchObject({
            author: "publisher-admin",
            commitMessage: "load s.msg_default",
         });
      });

      it("is recorded by no snapshot when the load changes nothing", async () => {
         const object = await parquet("SELECT 1 AS id, 'a' AS v");
         await merge("msg_noop", [object]);
         const before = await newest();
         await load("msg_noop", {
            mode: "merge",
            key: ["id"],
            objects: [object],
            commitMessage: "a retry",
         });
         expect(await newest()).toEqual(before);
      });
   });

   describe("the Load resource", () => {
      const UUID =
         /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
      const body = (
         objects: string[],
         extra: Record<string, unknown> = {},
      ) => ({ mode: "merge", key: ["id"], objects, ...extra });
      /** A load with an optional `Idempotency-Key`, answered as the route sees it: the Load, and whether it was created. Typed as a commit: the specs that read an id assert `created` first, and a no-op's compare its counts alone. */
      const outcome = (
         table: string,
         objects: string[],
         key?: string,
         extra: Record<string, unknown> = {},
         catalog = CATALOG,
      ) =>
         admin.loadTable(
            catalog,
            "s",
            table,
            body(objects, extra),
            key,
         ) as Promise<{
            load: Load;
            created: boolean;
         }>;
      /** An object holding the rows `1..n`, valued `<tag>1..<tag>n`. */
      const rowsObject = (tag: string, n = 3) =>
         parquet(
            `SELECT i AS id, '${tag}' || i AS v FROM range(1, ${n + 1}) t(i)`,
         );
      const snapshotRow = async (id: number) =>
         (
            await superuser(
               `select author, commit_message, commit_extra_info from ${CATALOG}.ducklake_snapshot_changes where snapshot_id = ${id}`,
               DB,
            )
         )[0];

      it("answers a commit created, with the load's id, snapshot and time, and a no-op with its counts alone", async () => {
         const object = await rowsObject("v");
         const first = await outcome("res_basic", [object]);
         expect(first.created).toBe(true);
         expect(first.load).toMatchObject({
            mode: "merge",
            rowsInserted: 3,
            rowsReplaced: 0,
            rowsUnchanged: 0,
            rowsDeleted: 0,
            rowsStale: 0,
            columnsAdded: ["id", "v"],
            columnsWidened: [],
            rowCount: 3,
            cursorMax: null,
         });
         expect(first.load.id).toMatch(UUID);
         const [newest] = await admin.listSnapshots(CATALOG, 1);
         expect(first.load.snapshotId).toBe(newest.id);
         expect(first.load.committedAt).toBe(newest.time);
         const retry = await outcome("res_basic", [object]);
         expect(retry.created).toBe(false);
         expect(retry.load as LoadNoOp).toStrictEqual({
            mode: "merge",
            rowsInserted: 0,
            rowsReplaced: 0,
            rowsUnchanged: 3,
            rowsDeleted: 0,
            rowsStale: 0,
            rowCount: 3,
            cursorMax: null,
         });
      });

      it("answers a load that only adds a column created, though no row changed", async () => {
         await merge("res_column", [await parquet("SELECT 1 AS id, 'a' AS v")]);
         const widened = await outcome("res_column", [
            await parquet("SELECT 1 AS id, 'a' AS v, NULL::VARCHAR AS extra"),
         ]);
         expect(widened.created).toBe(true);
         expect(widened.load).toMatchObject({
            rowsInserted: 0,
            rowsReplaced: 0,
            rowsUnchanged: 1,
         });
         expect(widened.load.id).toMatch(UUID);
         expect(widened.load.snapshotId).toBe(await snapshotId());
      });

      it("records the load in its own snapshot, with the key's digest and never the key", async () => {
         const request = body([await rowsObject("v")], {
            cursor: "id",
            commitMessage: "orders run 7",
         });
         const { load } = (await admin.loadTable(
            CATALOG,
            "s",
            "res_record",
            request,
            "order-run-7",
         )) as { load: Load };
         const row = await snapshotRow(load.snapshotId);
         expect([row.author, row.commit_message]).toEqual([
            "publisher-admin",
            "orders run 7",
         ]);
         const extra = String(row.commit_extra_info);
         expect(extra).not.toContain("order-run-7");
         expect(JSON.parse(extra)).toEqual({
            publisherLoad: 1,
            id: load.id,
            table: "s.res_record",
            keyDigest: createHash("sha256").update("order-run-7").digest("hex"),
            requestDigest: canonicalSha(request),
            mode: "merge",
            result: {
               rowsInserted: 3,
               rowsReplaced: 0,
               rowsUnchanged: 0,
               rowsDeleted: 0,
               rowsStale: 0,
               rowCount: 3,
               cursorMax: "3",
               cursorType: "BIGINT",
               columnsAdded: ["id", "v"],
               columnsWidened: [],
            },
         });
         const unkeyed = await outcome("res_record", [
            await parquet("SELECT 9 AS id, 'z' AS v"),
         ]);
         const unkeyedRow = await snapshotRow(unkeyed.load.snapshotId!);
         expect(
            JSON.parse(String(unkeyedRow.commit_extra_info)),
         ).not.toHaveProperty("keyDigest");
      });

      it("replays a keyed load that committed: created, the same Load, nothing written", async () => {
         const object = await rowsObject("v");
         const first = await outcome("rp_basic", [object], "k1");
         const before = await snapshotId();
         const replay = await outcome("rp_basic", [object], "k1");
         expect(replay).toStrictEqual(first);
         expect(await snapshotId()).toBe(before);
      });

      it("flushes the rows a replayed load left inlined, as the retry of a load that failed after its commit must", async () => {
         await admin.createCatalog({
            name: "idem_inl",
            dataPath: join(root, "idem_inl"),
            encrypted: false,
            dataInliningRowLimit: 100,
            schemas: ["s"],
         });
         const object = await parquet(
            "SELECT * FROM (VALUES (1, 'a'), (2, 'b')) t(id, v)",
            join(root, "idem_inl"),
         );
         const first = await outcome("flushed", [object], "k", {}, "idem_inl");
         const inl = await attached("loads_idem_inl", "write", "idem_inl");
         await sql(inl, "INSERT INTO idem_inl.s.flushed VALUES (3, 'c')");
         expect(await inlinedRows("idem_inl", "flushed")).toBe(1);
         expect(
            await outcome("flushed", [object], "k", {}, "idem_inl"),
         ).toEqual(first);
         expect(await inlinedRows("idem_inl", "flushed")).toBe(0);
      });

      it("does not revert a later load when an earlier one is retried", async () => {
         const a = await parquet("SELECT 1 AS id, 'from_a' AS v");
         const b = await parquet("SELECT 1 AS id, 'from_b' AS v");
         const first = await outcome("rp_revert", [a], "key-a");
         await outcome("rp_revert", [b], "key-b");
         expect(await outcome("rp_revert", [a], "key-a")).toStrictEqual(first);
         expect(await rowsOf("rp_revert")).toEqual([{ id: 1, v: "from_b" }]);
      });

      it("still replays after a later load added a column and widened another", async () => {
         const a = await parquet("SELECT 1 AS id, 5::INTEGER AS n");
         const first = await outcome("rp_alter", [a], "k");
         const later = await outcome("rp_alter", [
            await parquet("SELECT 1 AS id, 5::BIGINT AS n, 'x' AS extra"),
         ]);
         expect(later.created).toBe(true);
         expect(
            (await admin.getTable(CATALOG, "s", "rp_alter")).columns.map(
               (c) => `${c.name} ${c.type}`,
            ),
         ).toEqual(["id INTEGER", "n BIGINT", "extra VARCHAR"]);
         expect(await outcome("rp_alter", [a], "k")).toStrictEqual(first);
      });

      it("refuses a key reused with a different body as 409 IDEMPOTENCY_KEY_REUSED, and writes nothing", async () => {
         await outcome("rp_reuse", [await rowsObject("a")], "k");
         const before = await snapshotId();
         const error = await refusal(
            outcome("rp_reuse", [await rowsObject("b")], "k"),
         );
         expect([error.status, error.reason]).toEqual([
            409,
            "IDEMPOTENCY_KEY_REUSED",
         ]);
         expect(await snapshotId()).toBe(before);
      });

      it("scopes a key to its table", async () => {
         const object = await rowsObject("v");
         const first = await outcome("rp_scope_a", [object], "shared");
         const other = await outcome("rp_scope_b", [object], "shared");
         expect(other.created).toBe(true);
         expect(other.load.id).not.toBe(first.load.id);
      });

      it("does not outlive the table it was recorded for: a DELETE or a PUT replace ends it", async () => {
         const a = await rowsObject("a");
         const first = await outcome("rp_reset", [a], "k");
         await admin.deleteTable(CATALOG, "s", "rp_reset");
         const afterDelete = await outcome("rp_reset", [a], "k");
         expect(afterDelete.created).toBe(true);
         expect(afterDelete.load.id).not.toBe(first.load.id);
         expect(afterDelete.load.rowsInserted).toBe(3);
         await admin.putTable(
            CATALOG,
            "s",
            "rp_reset",
            { source: { uri: await rowsObject("b"), format: "parquet" } },
            false,
         );
         const afterReplace = await outcome("rp_reset", [a], "k");
         expect(afterReplace.created).toBe(true);
         expect(afterReplace.load.id).not.toBe(afterDelete.load.id);
         expect(afterReplace.load.rowsReplaced).toBe(3);
      });

      it("stores nothing for a no-op, so its key runs again", async () => {
         const a = await rowsObject("a");
         await merge("rp_noop", [a]);
         expect((await outcome("rp_noop", [a], "k")).created).toBe(false);
         await merge("rp_noop", [await rowsObject("b")]);
         expect((await outcome("rp_noop", [a], "k")).created).toBe(true);
         expect(await rowsOf("rp_noop")).toEqual([
            { id: 1, v: "a1" },
            { id: 2, v: "a2" },
            { id: 3, v: "a3" },
         ]);
      });

      it("replays a merge load's key after a replace load ended the data files its delete files were written against", async () => {
         const first = await outcome("rp_after_replace", [
            await rowsObject("a"),
         ]);
         expect(first.created).toBe(true);
         // The merge rewrites one of the three rows, so it writes a delete file against the first load's data file.
         const b = await rowsObject("b", 1);
         const merged = await outcome("rp_after_replace", [b], "k");
         expect(merged).toMatchObject({
            created: true,
            load: { rowsReplaced: 1 },
         });
         // A replace deletes everything first, which ends those data files and leaves the merge's delete files unread.
         await outcome("rp_after_replace", [await rowsObject("c")], undefined, {
            mode: "replace",
            maxDeletedRows: 100,
         });
         const replay = await outcome("rp_after_replace", [b], "k");
         expect(replay.created).toBe(true);
         expect(replay.load.id).toBe(merged.load.id);
         expect(await rowsOf("rp_after_replace")).toEqual([
            { id: 1, v: "c1" },
            { id: 2, v: "c2" },
            { id: 3, v: "c3" },
         ]);
      });

      it("keeps a record only as long as its snapshot", async () => {
         await admin.createCatalog({
            name: "idem_exp",
            dataPath: join(root, "idem_exp"),
            encrypted: false,
            schemas: ["s"],
         });
         const [a, b] = [
            await parquet("SELECT 1 AS id, 'a' AS v", join(root, "idem_exp")),
            await parquet("SELECT 1 AS id, 'b' AS v", join(root, "idem_exp")),
         ];
         const first = await outcome("aged", [a], "k", {}, "idem_exp");
         await outcome("aged", [b], undefined, {}, "idem_exp");
         await admin.deleteSnapshots("idem_exp", new Date(Date.now() + 60_000));
         await expect(
            admin.getLoad("idem_exp", "s", "aged", first.load.id!),
         ).rejects.toMatchObject({ reason: "LOAD_NOT_FOUND" });
         const rerun = await outcome("aged", [a], "k", {}, "idem_exp");
         expect(rerun.created).toBe(true);
         expect(rerun.load.id).not.toBe(first.load.id);
      });

      describe("reads", () => {
         it("answers a load by id, with who committed it and the message", async () => {
            const { load } = await outcome("rd_one", [await rowsObject("v")]);
            expect(
               await admin.getLoad(CATALOG, "s", "rd_one", load.id!),
            ).toStrictEqual({
               ...load,
               author: "publisher-admin",
               commitMessage: "load s.rd_one",
            });
         });

         it("answers 404 LOAD_NOT_FOUND for an id it has not, one that is not an id and another table's, and 404 CATALOG_NOT_FOUND for a catalog it has not", async () => {
            const mine = await outcome("rd_miss", [await rowsObject("v")]);
            const theirs = await outcome("rd_other", [await rowsObject("v")]);
            for (const id of [
               "00000000-0000-4000-8000-000000000000",
               "not-an-id",
               theirs.load.id!,
            ]) {
               const error = await refusal(
                  admin.getLoad(CATALOG, "s", "rd_miss", id),
               );
               expect([id, error.status, error.reason]).toEqual([
                  id,
                  404,
                  "LOAD_NOT_FOUND",
               ]);
            }
            const missing = await refusal(
               admin.getLoad("no_such_catalog", "s", "rd_miss", mine.load.id!),
            );
            expect([missing.status, missing.reason]).toEqual([
               404,
               "CATALOG_NOT_FOUND",
            ]);
         });

         it("lists a table's loads newest first in pages, without no-ops or other tables' loads, across a drop and recreate", async () => {
            const ids: string[] = [];
            for (const tag of ["a", "b", "c", "d", "e"]) {
               const { load } = await outcome("rd_list", [
                  await parquet(`SELECT 1 AS id, '${tag}' AS v`),
               ]);
               ids.push(load.id!);
            }
            await outcome("rd_list", [
               await parquet("SELECT 1 AS id, 'e' AS v"),
            ]);
            await outcome("rd_list_other", [await rowsObject("v")]);
            const first = await admin.listLoads(CATALOG, "s", "rd_list", 2);
            expect(first.items.map((l) => l.id)).toEqual([ids[4], ids[3]]);
            expect(first.items[0]).toMatchObject({
               author: "publisher-admin",
               commitMessage: "load s.rd_list",
               rowsReplaced: 1,
            });
            const second = await admin.listLoads(
               CATALOG,
               "s",
               "rd_list",
               2,
               first.nextCursor,
            );
            expect(second.items.map((l) => l.id)).toEqual([ids[2], ids[1]]);
            const third = await admin.listLoads(
               CATALOG,
               "s",
               "rd_list",
               2,
               second.nextCursor,
            );
            expect(third.items.map((l) => l.id)).toEqual([ids[0]]);
            expect(third).not.toHaveProperty("nextCursor");
            await admin.deleteTable(CATALOG, "s", "rd_list");
            const recreated = await outcome("rd_list", [await rowsObject("v")]);
            expect(
               (await admin.listLoads(CATALOG, "s", "rd_list", 100)).items.map(
                  (l) => l.id,
               ),
            ).toEqual([recreated.load.id, ...ids.slice().reverse()]);
         });
      });

      describe("the reads it makes of the catalog database", () => {
         /** What each fence the loads below ran answered. */
         const fenced: { ended: number; stuck: number[] }[] = [];
         /** How many queries `run` makes on the table lock's own connection. */
         async function lockReads(run: () => Promise<unknown>) {
            const lock = spyOn(admin, "withTableLock");
            let reads = 0;
            lock.mockImplementation(
               (catalog, schema, table, fn) =>
                  CatalogAdmin.prototype.withTableLock.call(
                     admin,
                     catalog,
                     schema,
                     table,
                     (held) =>
                        fn({
                           ...held,
                           pg: async (query) => {
                              reads++;
                              return held.pg(query);
                           },
                           pgAfterCommit: async (query) => {
                              reads++;
                              return held.pgAfterCommit(query);
                           },
                           fence: async () => {
                              reads++;
                              const answer = await held.fence();
                              fenced.push(answer);
                              return answer;
                           },
                        }),
                  ) as ReturnType<typeof fn>,
            );
            try {
               await run();
               return reads;
            } finally {
               lock.mockRestore();
            }
         }

         it("adds one read to a load that commits and a keyed no-op, two to a keyed load that commits, three to a replay, and none to a no-op", async () => {
            const a = await rowsObject("a");
            const b = await rowsObject("b");
            await merge("rd_count", [a]);
            const noop = await lockReads(() => outcome("rd_count", [a]));
            // The load's own reads (one asks whether a define made the table, one for the table's ownership mark) and the fence's query, which has nothing to end.
            expect(noop).toBe(6);
            // A replay and a refused key never reach the write, so they make no ownership read.
            const unmarked = noop - 1;
            expect(await lockReads(() => outcome("rd_count", [b]))).toBe(
               noop + 1,
            );
            expect(await lockReads(() => outcome("rd_count", [a], "k"))).toBe(
               noop + 2,
            );
            // A replay asks nothing of a define, but reads the next load's and the oldest compaction's snapshots, to bound the check, and the files its load wrote.
            expect(await lockReads(() => outcome("rd_count", [a], "k"))).toBe(
               unmarked + 3,
            );
            expect(await lockReads(() => outcome("rd_count", [a], "j"))).toBe(
               noop + 1,
            );
            expect(
               await lockReads(() => refusal(outcome("rd_count", [b], "k"))),
            ).toBe(unmarked - 1);
            // On the success path the fence ends nothing.
            expect(fenced.length).toBeGreaterThan(0);
            expect(fenced).toEqual(fenced.map(() => ({ ended: 0, stuck: [] })));
         });

         it("makes one read for a load's record on a GET, beside the catalog's existence check", async () => {
            const { load } = await outcome("rd_get", [await rowsObject("v")]);
            const reads: (() => Promise<unknown>)[] = [
               () => admin.getLoad(CATALOG, "s", "rd_get", load.id!),
               () => admin.listLoads(CATALOG, "s", "rd_get", 10),
            ];
            for (const read of reads) {
               const { seen } = await recorded(read);
               const queries = seen.filter((s) =>
                  s.includes("postgres_query('admin_pg'"),
               );
               expect(queries).toHaveLength(2);
               expect(
                  queries.filter((s) =>
                     s.includes("ducklake_snapshot_changes"),
                  ),
               ).toHaveLength(1);
            }
         });
      });
   });

   describe("replace", () => {
      async function seeded(table: string): Promise<void> {
         await merge(table, [
            await parquet(
               "SELECT i AS id, 'v' || i AS v FROM range(1, 6) t(i)",
            ),
         ]);
      }

      it("deletes the keys the objects lack, and counts them", async () => {
         await seeded("rep_keyed");
         const object = await parquet(
            "SELECT * FROM (VALUES (2, 'v2'), (3, 'v3'), (6, 'v6')) t(id, v)",
         );
         expect(
            await load("rep_keyed", {
               mode: "replace",
               key: ["id"],
               maxDeletedRows: 3,
               objects: [object],
            }),
         ).toMatchObject({
            rowsInserted: 1,
            rowsReplaced: 0,
            rowsUnchanged: 2,
            rowsDeleted: 3,
            rowCount: 3,
            cursorMax: null,
         });
         expect(await rowsOf("rep_keyed")).toEqual([
            { id: 2, v: "v2" },
            { id: 3, v: "v3" },
            { id: 6, v: "v6" },
         ]);
      });

      it("refuses a delete past maxDeletedRows and writes nothing", async () => {
         await seeded("rep_guard");
         const object = await parquet("SELECT 2 AS id, 'v2' AS v");
         const before = await snapshotId();
         const error = await refusal(
            load("rep_guard", {
               mode: "replace",
               key: ["id"],
               maxDeletedRows: 3,
               objects: [object],
            }),
         );
         expect([error.status, error.reason]).toEqual([
            422,
            "LOAD_DELETE_LIMIT_EXCEEDED",
         ]);
         expect(error.detail).toEqual({
            wouldDelete: 4,
            rowsBefore: 5,
            maxDeletedRows: 3,
         });
         expect(await snapshotId()).toBe(before);
         expect(await rowsOf("rep_guard")).toHaveLength(5);
      });

      it("deletes the stored rows of a NULL key when the objects lack them", async () => {
         await seeded("rep_null");
         await sql(
            writer,
            `INSERT INTO ${CATALOG}.s.rep_null VALUES (NULL, 'orphan'), (NULL, 'orphan2')`,
         );
         const object = await parquet(
            "SELECT i AS id, 'v' || i AS v FROM range(1, 6) t(i)",
         );
         const result = await load("rep_null", {
            mode: "replace",
            key: ["id"],
            maxDeletedRows: 2,
            objects: [object],
         });
         expect([result.rowsDeleted, result.rowCount]).toEqual([2, 5]);
      });

      it("keyless: writes nothing when the table already equals the objects", async () => {
         await seeded("rep_keyless");
         const same = await parquet(
            "SELECT i AS id, 'v' || i AS v FROM range(1, 6) t(i)",
         );
         const before = await snapshotId();
         expect(
            await load("rep_keyless", {
               mode: "replace",
               maxDeletedRows: 0,
               objects: [same],
            }),
         ).toMatchObject({
            rowsInserted: 0,
            rowsReplaced: 0,
            rowsUnchanged: 5,
            rowsDeleted: 0,
            rowCount: 5,
            cursorMax: null,
         });
         expect(await snapshotId()).toBe(before);
      });

      it("keyless: counts the rows that differ as deleted and inserted, and guards the deleted", async () => {
         await seeded("rep_keyless2");
         const keyless = async (select: string, maxDeletedRows: number) =>
            load("rep_keyless2", {
               mode: "replace",
               maxDeletedRows,
               objects: [await parquet(select)],
            });
         const edited =
            "SELECT i AS id, CASE WHEN i = 3 THEN 'edited' ELSE 'v' || i END AS v FROM range(1, 6) t(i)";
         // An edited row is one deleted and one inserted, so the guard sees it.
         const error = await refusal(keyless(edited, 0));
         expect([error.reason, error.detail]).toEqual([
            "LOAD_DELETE_LIMIT_EXCEEDED",
            { wouldDelete: 1, rowsBefore: 5, maxDeletedRows: 0 },
         ]);
         expect(await rowsOf("rep_keyless2")).toHaveLength(5);
         expect(await keyless(edited, 1)).toMatchObject({
            rowsInserted: 1,
            rowsReplaced: 0,
            rowsUnchanged: 4,
            rowsDeleted: 1,
            rowCount: 5,
         });
         expect(
            await keyless(
               "SELECT i AS id, 'v' || i AS v FROM range(1, 8) t(i)",
               1,
            ),
         ).toMatchObject({
            rowsInserted: 3,
            rowsReplaced: 0,
            rowsUnchanged: 4,
            rowsDeleted: 1,
            rowCount: 7,
         });
         const smaller = "SELECT 1 AS id, 'v1' AS v";
         expect((await refusal(keyless(smaller, 5))).detail).toEqual({
            wouldDelete: 6,
            rowsBefore: 7,
            maxDeletedRows: 5,
         });
         expect(await keyless(smaller, 6)).toMatchObject({
            rowsInserted: 0,
            rowsReplaced: 0,
            rowsUnchanged: 1,
            rowsDeleted: 6,
            rowCount: 1,
         });
         expect(await rowsOf("rep_keyless2")).toEqual([{ id: 1, v: "v1" }]);
      });

      it("keyless: compares rows as a multiset, so a repeated row counts once per copy", async () => {
         const rowsOfV = async () =>
            (
               await sql(
                  reader,
                  `SELECT v FROM ${CATALOG}.s.rep_bag ORDER BY v`,
               )
            ).map((r) => r.v);
         const keyless = async (values: string) =>
            load("rep_bag", {
               mode: "replace",
               maxDeletedRows: 10,
               objects: [
                  await parquet(`SELECT * FROM (VALUES ${values}) t(v)`),
               ],
            });
         await keyless("('a'), ('a'), ('b')");
         expect(await keyless("('a'), ('b'), ('b')")).toMatchObject({
            rowsInserted: 1,
            rowsReplaced: 0,
            rowsUnchanged: 2,
            rowsDeleted: 1,
            rowCount: 3,
         });
         expect(await rowsOfV()).toEqual(["a", "b", "b"]);
      });

      it("keyless: an object with no rows cannot empty the table past the guard", async () => {
         await seeded("rep_empty");
         const empty = await parquet("SELECT 1 AS id, 'x' AS v WHERE false");
         const error = await refusal(
            load("rep_empty", {
               mode: "replace",
               maxDeletedRows: 0,
               objects: [empty],
            }),
         );
         expect(error.reason).toBe("LOAD_DELETE_LIMIT_EXCEEDED");
         expect(await rowsOf("rep_empty")).toHaveLength(5);
      });
   });

   describe("the table read's rowCount", () => {
      const countOf = async (table: string) =>
         (await admin.getTable(CATALOG, "s", table)).rowCount;

      it("counts the rows a keyed merge left, not the rows it wrote", async () => {
         await merge("rc_merge", [
            await parquet(
               "SELECT i AS id, 'v' || i AS v FROM range(1, 6) t(i)",
            ),
         ]);
         expect(await countOf("rc_merge")).toBe(5);
         // Two rows rewritten, two inserted.
         const merged = await merge("rc_merge", [
            await parquet(
               "SELECT * FROM (VALUES (1, 'a'), (2, 'b'), (6, 'c'), (7, 'd')) t(id, v)",
            ),
         ]);
         expect(await rowsOf("rc_merge")).toHaveLength(7);
         expect(merged.rowCount).toBe(7);
         // The read answers from the catalog's metadata, never by scanning the table.
         const read = await recorded(() => countOf("rc_merge"));
         expect(read.value).toBe(7);
         expect(read.seen.some((t) => t.includes("ducklake_data_file"))).toBe(
            true,
         );
         expect(
            read.seen.filter((t) =>
               /count\(\*\) AS n FROM "lake"\."s"\."rc_merge"/.test(t),
            ),
         ).toEqual([]);
      });

      it("counts the rows a replace left after it deleted some", async () => {
         await merge("rc_replace", [
            await parquet(
               "SELECT i AS id, 'v' || i AS v FROM range(1, 6) t(i)",
            ),
         ]);
         const replaced = await load("rc_replace", {
            mode: "replace",
            key: ["id"],
            maxDeletedRows: 3,
            objects: [
               await parquet(
                  "SELECT * FROM (VALUES (2, 'v2'), (3, 'v3'), (6, 'v6')) t(id, v)",
               ),
            ],
         });
         expect(await rowsOf("rc_replace")).toHaveLength(3);
         expect(replaced.rowCount).toBe(3);
         expect(await countOf("rc_replace")).toBe(3);
      });

      it("counts the rows in the table a PUT answers with", async () => {
         await merge("rc_put", [
            await parquet(
               "SELECT i AS id, 'v' || i AS v FROM range(1, 6) t(i)",
            ),
         ]);
         await merge("rc_put", [
            await parquet("SELECT 1 AS id, 'changed' AS v"),
         ]);
         const put = await admin.putTable(
            CATALOG,
            "s",
            "rc_put",
            {
               source: {
                  uri: await parquet(
                     "SELECT i AS id, 'w' || i AS v FROM range(1, 5) t(i)",
                  ),
                  format: "parquet",
               },
            },
            false,
         );
         expect(await rowsOf("rc_put")).toHaveLength(4);
         expect(put.table.rowCount).toBe(4);
         expect(await countOf("rc_put")).toBe(4);
      });

      it("counts the live rows of inlined data after a delete", async () => {
         await sql(
            writer,
            `CREATE TABLE ${CATALOG}.s.rc_inlined (id INTEGER, v VARCHAR)`,
         );
         await sql(
            writer,
            `INSERT INTO ${CATALOG}.s.rc_inlined VALUES (1, 'a'), (2, 'b'), (3, 'c')`,
         );
         await sql(writer, `DELETE FROM ${CATALOG}.s.rc_inlined WHERE id = 2`);
         expect(await countOf("rc_inlined")).toBe(2);
      });

      it("reports 0 for an empty table", async () => {
         await sql(
            writer,
            `CREATE TABLE ${CATALOG}.s.rc_empty (id INTEGER, v VARCHAR)`,
         );
         expect(await countOf("rc_empty")).toBe(0);
      });

      describe("when the metadata gives no exact count", () => {
         const FALLBACK = (table: string, catalog = CATALOG) =>
            new RegExp(
               `count\\(\\*\\) AS n FROM "${catalog}"\\."s"\\."${table}"`,
            );

         /** Five rows, two of them rewritten. */
         async function seeded(table: string): Promise<void> {
            await merge(table, [
               await parquet(
                  "SELECT i AS id, 'v' || i AS v FROM range(1, 6) t(i)",
               ),
            ]);
            await merge(table, [
               await parquet(
                  "SELECT * FROM (VALUES (1, 'a'), (2, 'b')) t(id, v)",
               ),
            ]);
         }

         /** Runs `run`, `onStatement` called before each DuckDB statement, and with `failing` the catalog's file totals unreadable so the metadata gives no count; the statements it ran come back. */
         async function unreadable<T>(
            run: () => Promise<T>,
            onStatement: (sql: string) => void | Promise<void> = () =>
               undefined,
            failing = true,
         ) {
            const original = DuckDBConnection.prototype.runSQL;
            const seen: string[] = [];
            const spy = spyOn(
               DuckDBConnection.prototype,
               "runSQL",
            ).mockImplementation(async function (
               this: DuckDBConnection,
               ...args: Parameters<typeof original>
            ) {
               seen.push(args[0]);
               await onStatement(args[0]);
               if (failing && args[0].includes("uncounted_files")) {
                  throw new Error("metadata unreadable");
               }
               return original.apply(this, args);
            });
            try {
               return { value: await run(), seen };
            } finally {
               spy.mockRestore();
            }
         }

         it("counts the rows, holding a load slot and opening no session while it waits", async () => {
            await seeded("rc_scan");
            let attaches = 0;
            const read = await unreadable(
               async () => {
                  const counted = await countOf("rc_scan");
                  const scanned = attaches;
                  attaches = 0;
                  // The one slot is held, so the scan is refused as a load is.
                  await admin.withLoadSlot(async () => {
                     const error = await refusal(countOf("rc_scan"));
                     expect([error.status, error.reason]).toEqual([
                        503,
                        "LOAD_BUSY",
                     ]);
                  });
                  // The refused read opened the metadata session only; the scan's own comes after the slot.
                  expect(attaches * 2).toBe(scanned);
                  return counted;
               },
               (sql) => {
                  if (/^\s*ATTACH/i.test(sql)) attaches++;
               },
            );
            expect(read.value).toBe(5);
            expect(
               read.seen.filter((t) => FALLBACK("rc_scan").test(t)),
            ).toHaveLength(1);
            // A table the metadata counts takes no slot: it reads while the one slot is held.
            await seeded("rc_slot_free");
            expect(
               await admin.withLoadSlot(() => countOf("rc_slot_free")),
            ).toBe(5);
         });

         it("stops with the request once the count has started, and frees the slot", async () => {
            await seeded("rc_abort");
            const controller = new AbortController();
            await unreadable(
               async () => {
                  await expect(
                     admin.getTable(CATALOG, "s", "rc_abort", {
                        signal: controller.signal,
                     }),
                  ).rejects.toBeInstanceOf(QueryCancelledError);
               },
               (sql) => {
                  if (FALLBACK("rc_abort").test(sql)) controller.abort();
               },
            );
            await admin.withLoadSlot(async () => undefined);
            // Already gone when the slot frees: cancelled, not a 500.
            await unreadable(async () => {
               await expect(
                  admin.getTable(CATALOG, "s", "rc_abort", {
                     signal: AbortSignal.abort(),
                  }),
               ).rejects.toBeInstanceOf(QueryCancelledError);
            });
         });

         it("answers a committed PUT with the rows its load counted, never reading the metadata or taking a slot", async () => {
            const uri = await parquet(
               "SELECT i AS id, 'w' || i AS v FROM range(1, 5) t(i)",
            );
            const put = await unreadable(() =>
               admin.putTable(
                  CATALOG,
                  "s",
                  "rc_put_known",
                  { source: { uri, format: "parquet" } },
                  true,
               ),
            );
            expect(put.value.table.rowCount).toBe(4);
            expect(
               put.seen.filter((t) => t.includes("uncounted_files")),
            ).toEqual([]);
         });

         it("counts the rows when a flush of inlined rows lands while the metadata is read", async () => {
            // A catalog that keeps small inserts as rows in the catalog database.
            await admin.createCatalog({
               name: "inl_rc",
               dataPath: join(root, "inl_rc"),
               encrypted: false,
               dataInliningRowLimit: 100,
               schemas: ["s"],
            });
            const inl = await attached("loads_inl_rc", "write", "inl_rc");
            await sql(
               inl,
               "CREATE TABLE inl_rc.s.rc_race (id INTEGER, v VARCHAR)",
            );
            await sql(
               inl,
               "INSERT INTO inl_rc.s.rc_race VALUES (1, 'a'), (2, 'b'), (3, 'c')",
            );
            expect(await inlinedRows("inl_rc", "rc_race")).toBe(3);
            // Between the count read's file totals and its inlined rows: the rows move into a file.
            let reads = 0;
            const read = await unreadable(
               async () =>
                  (await admin.getTable("inl_rc", "s", "rc_race")).rowCount,
               async (statement) => {
                  if (
                     statement.includes("ducklake_inlined_data_tables") &&
                     ++reads === 2
                  ) {
                     await sql(
                        inl,
                        "CALL ducklake_flush_inlined_data('inl_rc', schema_name => 's', table_name => 'rc_race')",
                     );
                  }
               },
               false,
            );
            // The horizon before, the count read, the horizon after.
            expect(reads).toBe(3);
            expect(read.value).toBe(3);
            expect(
               read.seen.filter((t) => FALLBACK("rc_race", "inl_rc").test(t)),
            ).toHaveLength(1);
         });

         it("counts the rows when inlined deletes are flushed into a delete file while the metadata is read", async () => {
            await admin.createCatalog({
               name: "inl_del",
               dataPath: join(root, "inl_del"),
               encrypted: false,
               dataInliningRowLimit: 100,
               schemas: ["s"],
            });
            const w = await attached("loads_inl_del", "write", "inl_del");
            const flush =
               "CALL ducklake_flush_inlined_data('inl_del', schema_name => 's', table_name => 't')";
            await sql(w, "CREATE TABLE inl_del.s.t (id INTEGER, v VARCHAR)");
            await sql(
               w,
               "INSERT INTO inl_del.s.t VALUES (1, 'a'), (2, 'b'), (3, 'c')",
            );
            // File A, then an inlined delete of one of its rows, then file B.
            await sql(w, flush);
            await sql(w, "DELETE FROM inl_del.s.t WHERE id = 1");
            await sql(w, "SET ducklake_default_data_inlining_row_limit = 0");
            await sql(w, "INSERT INTO inl_del.s.t VALUES (4, 'd'), (5, 'e')");
            expect(
               await superuser(
                  "select table_name from information_schema.tables where table_schema = 'inl_del' and table_name like 'ducklake_inlined_delete_%'",
                  DB,
               ),
            ).toHaveLength(1);
            // At the counting read's inlined deletes (after the horizon's): they become a delete file.
            let reads = 0;
            const read = await unreadable(
               async () => (await admin.getTable("inl_del", "s", "t")).rowCount,
               async (statement) => {
                  if (
                     statement.includes("ducklake_inlined_delete_") &&
                     ++reads === 2
                  ) {
                     await sql(w, flush);
                  }
               },
               false,
            );
            // The horizon before, the count read, the horizon after.
            expect(reads).toBe(3);
            expect(read.value).toBe(4);
            expect(
               read.seen.filter((t) => FALLBACK("t", "inl_del").test(t)),
            ).toHaveLength(1);
         });

         it("refuses with 404 a table dropped while its scan waited for the slot", async () => {
            await seeded("rc_drop");
            let dropped = false;
            const error = await unreadable(
               () => refusal(countOf("rc_drop")),
               async (statement) => {
                  if (!dropped && statement.includes("uncounted_files")) {
                     dropped = true;
                     await sql(writer, `DROP TABLE ${CATALOG}.s.rc_drop`);
                  }
               },
            );
            expect([error.value.status, error.value.reason]).toEqual([
               404,
               "TABLE_NOT_FOUND",
            ]);
         });
      });
   });

   describe("the schema contract", () => {
      async function seed(table: string, select: string): Promise<void> {
         await merge(table, [await parquet(select)]);
      }

      async function contract(
         promise: Promise<unknown>,
      ): Promise<Record<string, unknown>> {
         const error = await refusal(promise);
         expect([error.status, error.reason]).toEqual([
            422,
            "LOAD_COLUMN_MISMATCH",
         ]);
         return error.detail!;
      }

      it("adds a column the table lacks, and writes NULL for one the objects lack", async () => {
         await seed("c_add", "SELECT 1 AS id, 'a' AS v, 10 AS n");
         const wider = await parquet(
            "SELECT * FROM (VALUES (1, 'a', 10, 'new'), (2, 'b', 20, 'x')) t(id, v, n, w)",
         );
         expect(await merge("c_add", [wider])).toMatchObject({
            rowsInserted: 1,
            rowsReplaced: 1,
         });
         expect(
            await rowsOf("c_add", "id::INTEGER AS id, v, n::INTEGER AS n, w"),
         ).toEqual([
            { id: 1, v: "a", n: 10, w: "new" },
            { id: 2, v: "b", n: 20, w: "x" },
         ]);
         const narrower = await parquet("SELECT 2 AS id, 'b' AS v");
         expect(await merge("c_add", [narrower])).toMatchObject({
            rowsReplaced: 1,
         });
         expect(
            await rowsOf("c_add", "id::INTEGER AS id, n::INTEGER AS n, w"),
         ).toEqual([
            { id: 1, n: 10, w: "new" },
            { id: 2, n: null, w: null },
         ]);
      });

      it("accepts a narrower type into the table's, keeping the table's type", async () => {
         await seed(
            "c_keep",
            "SELECT 1 AS id, 5::BIGINT AS big, 1.5::DOUBLE AS d, 1.50::DECIMAL(7,2) AS dec, 5::DOUBLE AS x",
         );
         const narrow = await parquet(
            "SELECT 1 AS id, 5::INTEGER AS big, 1.5::FLOAT AS d, 1.50::DECIMAL(3,2) AS dec, 5::INTEGER AS x",
         );
         expect(await merge("c_keep", [narrow])).toMatchObject({
            rowsUnchanged: 1,
            rowsReplaced: 0,
         });
         expect(
            (await admin.getTable(CATALOG, "s", "c_keep")).columns.map(
               (c) => c.type,
            ),
         ).toEqual(["INTEGER", "BIGINT", "DOUBLE", "DECIMAL(7,2)", "DOUBLE"]);
      });

      it("widens the table's column to the objects' wider type in one snapshot, rewriting no file, and a retry changes nothing", async () => {
         await seed(
            "c_widen",
            "SELECT i AS id, i::INTEGER AS n, i::FLOAT / 2 AS f FROM range(1, 4) t(i)",
         );
         const filesBefore = await dataFileIds("c_widen");
         const before = await snapshotId();
         const wider = await parquet(
            "SELECT * FROM (VALUES (1, 1::BIGINT, 0.5::DOUBLE), (4, 9007199254740993::BIGINT, 1.1::DOUBLE)) t(id, n, f)",
         );
         expect(await merge("c_widen", [wider])).toMatchObject({
            rowsInserted: 1,
            rowsReplaced: 0,
            rowsUnchanged: 1,
         });
         expect(await snapshotId()).toBe(before + 1);
         const filesAfter = await dataFileIds("c_widen");
         expect(filesAfter).toEqual(expect.arrayContaining(filesBefore));
         expect(filesAfter).toHaveLength(filesBefore.length + 1);
         expect(
            (await admin.getTable(CATALOG, "s", "c_widen")).columns.map((c) => [
               c.name,
               c.type,
            ]),
         ).toEqual([
            ["id", "BIGINT"],
            ["n", "BIGINT"],
            ["f", "DOUBLE"],
         ]);
         expect(
            await rowsOf("c_widen", "id::INTEGER AS id, n::VARCHAR AS n, f"),
         ).toEqual([
            { id: 1, n: "1", f: 0.5 },
            { id: 2, n: "2", f: 1 },
            { id: 3, n: "3", f: 1.5 },
            { id: 4, n: "9007199254740993", f: 1.1 },
         ]);
         const settled = await snapshotId();
         expect(await merge("c_widen", [wider])).toMatchObject({
            rowsInserted: 0,
            rowsReplaced: 0,
            rowsUnchanged: 2,
         });
         expect(await snapshotId()).toBe(settled);
      });

      it("refuses a type the table's neither holds nor widens into without loss, and writes nothing", async () => {
         await seed(
            "c_narrow",
            "SELECT 1 AS id, 5::INTEGER AS n, 5::DOUBLE AS x",
         );
         const before = await snapshotId();
         expect(
            await contract(
               merge("c_narrow", [
                  await parquet("SELECT 1 AS id, 'x' AS n, 5::DOUBLE AS x"),
               ]),
            ),
         ).toEqual({
            column: "n",
            tableType: "INTEGER",
            loadType: "VARCHAR",
            violation: "type_change",
         });
         // BIGINT into DOUBLE rounds past 2^53, and DOUBLE into BIGINT drops fractions.
         expect(
            await contract(
               merge("c_narrow", [
                  await parquet(
                     "SELECT 1 AS id, 5::INTEGER AS n, 5::BIGINT AS x",
                  ),
               ]),
            ),
         ).toMatchObject({ column: "x", violation: "type_change" });
         expect(
            await contract(
               merge("c_narrow", [
                  await parquet(
                     "SELECT 1 AS id, 5::INTEGER AS n, 1.50::DECIMAL(10,2) AS x",
                  ),
               ]),
            ),
         ).toMatchObject({ column: "x", violation: "type_change" });
         expect(await snapshotId()).toBe(before);
      });

      it("refuses a table that has a column named like the load's own helper", async () => {
         await sql(
            writer,
            `CREATE TABLE ${CATALOG}.s.c_shadow (id INTEGER, v VARCHAR, __publisher_present INTEGER)`,
         );
         expect(
            await contract(
               merge("c_shadow", [await parquet("SELECT 1 AS id, 'a' AS v")]),
            ),
         ).toMatchObject({
            column: "__publisher_present",
            violation: "reserved_name",
         });
      });

      it("refuses a column the objects type differently when they do not widen into one, and takes one that does", async () => {
         const mixed = async (a: string, b: string) => [
            await parquet(`SELECT 1 AS id, 1::${a} AS k`),
            await parquet(`SELECT 2 AS id, 2::${b} AS k`),
         ];
         // Read together BIGINT and DOUBLE would be DOUBLE: past 2^53 distinct keys collapse.
         expect(
            await contract(merge("c_mixed", await mixed("BIGINT", "DOUBLE"))),
         ).toEqual({
            column: "k",
            tableType: null,
            loadType: "BIGINT",
            violation: "type_change",
         });
         expect(
            await refusal(
               merge("c_mixed", await mixed("INTEGER", "VARCHAR")),
            ).then((error) => error.detail),
         ).toMatchObject({ column: "k", violation: "type_change" });
         expect(
            (await admin.listTables(CATALOG, "s")).map((t) => t.name),
         ).not.toContain("c_mixed");
         expect(
            await merge("c_widened", await mixed("INTEGER", "BIGINT")),
         ).toMatchObject({ rowsInserted: 2 });
         expect(
            (await admin.getTable(CATALOG, "s", "c_widened")).columns[1].type,
         ).toBe("BIGINT");
      });

      it("refuses a key the objects lack, and a NULL key", async () => {
         await seed("c_key", "SELECT 1 AS id, 'a' AS v");
         expect(
            await contract(merge("c_key", [await parquet("SELECT 'a' AS v")])),
         ).toMatchObject({ column: "id", violation: "missing_key" });
         expect(
            await contract(
               merge("c_key", [
                  await parquet("SELECT NULL::INTEGER AS id, 'a' AS v"),
               ]),
            ),
         ).toMatchObject({ violation: "null_key" });
         expect(await rowsOf("c_key")).toEqual([{ id: 1, v: "a" }]);
      });

      it("refuses names that differ only by case in two objects", async () => {
         expect(
            await contract(
               merge("c_case", [
                  await parquet("SELECT 1 AS id, 'x' AS v"),
                  await parquet("SELECT 2 AS id, 'y' AS V"),
               ]),
            ),
         ).toMatchObject({ violation: "case_collision" });
      });

      it("refuses a column name the load reserves", async () => {
         for (const name of ["__publisher_x", "file_row_number", "rowid"]) {
            expect(
               await contract(
                  merge("c_reserved", [
                     await parquet(`SELECT 1 AS id, 1 AS ${name}`),
                  ]),
               ),
            ).toMatchObject({ column: name, violation: "reserved_name" });
         }
      });

      it("never splices a hostile struct field name into SQL", async () => {
         await seed("c_hostile", "SELECT 1 AS id, 'a' AS v");
         const hostile = `x"), "evil`;
         const object = await parquet(
            `SELECT 1 AS id, 'a' AS v, {'${hostile}': 1, 'it''s': 2} AS st`,
         );
         expect(await merge("c_hostile", [object])).toMatchObject({
            rowsReplaced: 1,
         });
         const table = await admin.getTable(CATALOG, "s", "c_hostile");
         expect(table.columns.map((c) => c.name)).toEqual(["id", "v", "st"]);
         expect(table.columns[2].type).toContain(`"x""), ""evil"`);
         expect(await merge("c_hostile", [object])).toMatchObject({
            rowsUnchanged: 1,
         });
      });

      it("refuses a cursor that is missing or not an integer, date or timestamp", async () => {
         await seed("c_cursor", "SELECT 1 AS id, 'a' AS v");
         const object = await parquet("SELECT 1 AS id, 'a' AS v");
         expect(
            await contract(merge("c_cursor", [object], { cursor: "v" })),
         ).toEqual({
            column: "v",
            tableType: "VARCHAR",
            loadType: "VARCHAR",
            violation: "cursor_type",
         });
         expect(
            await contract(merge("c_cursor", [object], { cursor: "nope" })),
         ).toMatchObject({ violation: "missing_cursor" });
      });
   });

   describe("DEFAULT and NOT NULL columns", () => {
      const create = (table: string, columns: string) =>
         sql(writer, `CREATE TABLE ${CATALOG}.s.${table} (${columns})`);
      const contract = async (promise: Promise<unknown>) => {
         const error = await refusal(promise);
         expect([error.status, error.reason]).toEqual([
            422,
            "LOAD_COLUMN_MISMATCH",
         ]);
         return error.detail!;
      };

      it("writes NULL, not the DEFAULT, into a column the objects lack, so a retry changes nothing", async () => {
         await create(
            "df_merge",
            "id INTEGER, v VARCHAR, extra INTEGER DEFAULT 7",
         );
         const object = await parquet("SELECT 1 AS id, 'a' AS v");
         expect(await merge("df_merge", [object])).toMatchObject({
            rowsInserted: 1,
         });
         expect(
            await rowsOf("df_merge", "id::INTEGER AS id, v, extra"),
         ).toEqual([{ id: 1, v: "a", extra: null }]);
         expect(await merge("df_merge", [object])).toMatchObject({
            rowsInserted: 0,
            rowsReplaced: 0,
            rowsUnchanged: 1,
         });
         await create("df_keyless", "v VARCHAR, extra INTEGER DEFAULT 7");
         const first = await load("df_keyless", {
            mode: "replace",
            maxDeletedRows: 10,
            objects: [await parquet("SELECT 'a' AS v")],
         });
         expect(first).toMatchObject({ rowsInserted: 1 });
         expect(
            await sql(reader, `SELECT extra FROM ${CATALOG}.s.df_keyless`),
         ).toEqual([{ extra: null }]);
         expect(
            await load("df_keyless", {
               mode: "replace",
               maxDeletedRows: 10,
               objects: [await parquet("SELECT 'a' AS v")],
            }),
         ).toMatchObject({ rowsUnchanged: 1, rowsInserted: 0, rowsDeleted: 0 });
      });

      it("refuses a NOT NULL column the objects lack, and writes nothing", async () => {
         await create(
            "nn_missing",
            "id INTEGER, v VARCHAR, req VARCHAR NOT NULL",
         );
         await sql(
            writer,
            `INSERT INTO ${CATALOG}.s.nn_missing VALUES (1, 'a', 'r')`,
         );
         const before = await snapshotId();
         expect(
            await contract(
               merge("nn_missing", [await parquet("SELECT 2 AS id, 'b' AS v")]),
            ),
         ).toEqual({
            column: "req",
            tableType: "VARCHAR",
            loadType: null,
            violation: "not_null",
         });
         expect(await snapshotId()).toBe(before);
      });

      it("refuses a NULL in a NOT NULL column the objects carry, unless a later row of its key replaces it", async () => {
         await create("nn_value", "id INTEGER, req VARCHAR NOT NULL");
         const before = await snapshotId();
         expect(
            await contract(
               merge("nn_value", [
                  await parquet(
                     "SELECT * FROM (VALUES (1, 'a'), (2, NULL::VARCHAR)) t(id, req)",
                  ),
               ]),
            ),
         ).toMatchObject({
            column: "req",
            tableType: "VARCHAR",
            violation: "not_null",
         });
         expect(await snapshotId()).toBe(before);
         expect(
            await merge("nn_value", [
               await parquet(
                  "SELECT * FROM (VALUES (1, NULL::VARCHAR), (1, 'later'), (2, 'b')) t(id, req)",
               ),
            ]),
         ).toMatchObject({ rowsInserted: 2 });
      });
   });

   describe("a column its writer typed NULL", () => {
      // fixtures/*_null_column.parquet: pyarrow 26.0.1, pq.write_table(pa.table({"id": [1, 2, 3], "v": ["a", "b", "c"], "junk": pa.nulls(3)}))
      // and, for only_null_column, pa.table({"junk": pa.nulls(3)}). DuckDB reads `junk` as INTEGER; parquet_schema calls it NullType().
      const columnsOf = async (table: string) =>
         (await admin.getTable(CATALOG, "s", table)).columns.map(
            (c) => `${c.name} ${c.type}`,
         );

      it("is ignored against a table that has the column typed otherwise", async () => {
         await merge("nulls_existing", [
            await parquet(
               "SELECT * FROM (VALUES (1::BIGINT, 'a', NULL::VARCHAR), (2::BIGINT, 'b', NULL::VARCHAR), (3::BIGINT, 'c', NULL::VARCHAR)) t(id, v, junk)",
            ),
         ]);
         expect(
            await merge("nulls_existing", [fixture("all_null_column.parquet")]),
         ).toMatchObject({
            rowsInserted: 0,
            rowsReplaced: 0,
            rowsUnchanged: 3,
         });
         expect(await columnsOf("nulls_existing")).toEqual([
            "id BIGINT",
            "v VARCHAR",
            "junk VARCHAR",
         ]);
      });

      it("is not created as INTEGER on a first load, and a later batch with values for it adds it", async () => {
         expect(
            await merge("nulls_first", [fixture("all_null_column.parquet")]),
         ).toMatchObject({ rowsInserted: 3, rowCount: 3 });
         expect(await columnsOf("nulls_first")).toEqual([
            "id BIGINT",
            "v VARCHAR",
         ]);
         const later = await parquet(
            "SELECT * FROM (VALUES (1::BIGINT, 'a', 'real'), (4::BIGINT, 'd', 'x')) t(id, v, junk)",
         );
         expect(await merge("nulls_first", [later])).toMatchObject({
            rowsInserted: 1,
            rowsReplaced: 1,
            rowsUnchanged: 0,
         });
         expect(await columnsOf("nulls_first")).toEqual([
            "id BIGINT",
            "v VARCHAR",
            "junk VARCHAR",
         ]);
         expect(
            await rowsOf("nulls_first", "id::INTEGER AS id, junk AS v"),
         ).toEqual([
            { id: 1, v: "real" },
            { id: 2, v: null },
            { id: 3, v: null },
            { id: 4, v: "x" },
         ]);
      });

      it("takes the type of another object that has values for it", async () => {
         const typed = await parquet(
            "SELECT * FROM (VALUES (4::BIGINT, 'd', 7::BIGINT)) t(id, v, junk)",
         );
         expect(
            await merge("nulls_mixed", [
               fixture("all_null_column.parquet"),
               typed,
            ]),
         ).toMatchObject({ rowsInserted: 4 });
         expect(await columnsOf("nulls_mixed")).toEqual([
            "id BIGINT",
            "v VARCHAR",
            "junk BIGINT",
         ]);
      });

      it("reads a cursor typed NULL as no value: on a first load it has no type, and on a table it has the column's", async () => {
         const first = await merge(
            "nulls_cursor",
            [fixture("all_null_column.parquet")],
            { cursor: "junk" },
         );
         expect(first).toMatchObject({ rowsInserted: 3, cursorMax: null });
         expect(first).not.toHaveProperty("cursorType");
         await merge("nulls_cursor_typed", [
            await parquet(
               "SELECT * FROM (VALUES (1::BIGINT, 'a', 5::BIGINT), (2::BIGINT, 'b', 9::BIGINT)) t(id, v, junk)",
            ),
         ]);
         expect(
            await merge(
               "nulls_cursor_typed",
               [fixture("all_null_column.parquet")],
               { cursor: "junk" },
            ),
         ).toMatchObject({ cursorMax: null, cursorType: "BIGINT" });
         const error = await refusal(
            merge("nulls_existing", [fixture("all_null_column.parquet")], {
               cursor: "junk",
            }),
         );
         expect(error.detail).toMatchObject({
            column: "junk",
            tableType: "VARCHAR",
            violation: "cursor_type",
         });
      });

      it("answers a key typed NULL as a NULL key", async () => {
         for (const table of ["nulls_key_new", "nulls_existing"]) {
            const error = await refusal(
               merge(table, [fixture("all_null_column.parquet")], {
                  key: ["junk"],
               }),
            );
            expect([error.reason, error.detail]).toMatchObject([
               "LOAD_COLUMN_MISMATCH",
               { violation: "null_key" },
            ]);
         }
      });

      it("refuses objects whose every column is typed NULL, as having no column", async () => {
         const error = await refusal(
            merge("nulls_only", [fixture("only_null_column.parquet")]),
         );
         expect([error.status, error.reason, error.detail]).toEqual([
            422,
            "LOAD_COLUMN_MISMATCH",
            {
               column: "",
               tableType: null,
               loadType: null,
               violation: "no_columns",
            },
         ]);
      });

      it("adds a typed column whose every value is NULL, though no row changed", async () => {
         await merge("nulls_added", [
            await parquet("SELECT 1 AS id, 'a' AS v"),
         ]);
         const before = await snapshotId();
         expect(
            await merge("nulls_added", [
               await parquet(
                  "SELECT 1 AS id, 'a' AS v, NULL::VARCHAR AS extra",
               ),
            ]),
         ).toMatchObject({
            rowsInserted: 0,
            rowsReplaced: 0,
            rowsUnchanged: 1,
         });
         expect(await columnsOf("nulls_added")).toEqual([
            "id INTEGER",
            "v VARCHAR",
            "extra VARCHAR",
         ]);
         expect(await snapshotId()).toBeGreaterThan(before);
         const settled = await snapshotId();
         await merge("nulls_added", [
            await parquet("SELECT 1 AS id, 'a' AS v, NULL::VARCHAR AS extra"),
         ]);
         expect(await snapshotId()).toBe(settled);
      });
   });

   describe("the cursor", () => {
      it.each([
         [
            "BIGINT beyond 2^53",
            "9007199254740993::BIGINT + i",
            "9007199254740996",
            "BIGINT",
         ],
         [
            "UBIGINT beyond 2^63",
            "18446744073709551612::UBIGINT + i::UBIGINT",
            "18446744073709551615",
            "UBIGINT",
         ],
         ["DATE", "DATE '2026-01-01' + i::INTEGER", "2026-01-04", "DATE"],
         [
            "TIMESTAMP",
            "TIMESTAMP '2026-01-01 00:00:00.5' + to_hours(i)",
            "2026-01-01T03:00:00.500000",
            "TIMESTAMP",
         ],
         [
            "TIMESTAMPTZ",
            "TIMESTAMPTZ '2026-01-01 00:00:00+02' + to_hours(i)",
            "2026-01-01T01:00:00.000000Z",
            "TIMESTAMP WITH TIME ZONE",
         ],
         ["only NULL", "NULL::BIGINT", null, "BIGINT"],
      ])("reports the greatest %s as text", async (name, expr, max, type) => {
         const object = await parquet(
            `SELECT i AS id, ${expr} AS c FROM range(1, 4) t(i)`,
         );
         const table = `cur_${name.replace(/\W+/g, "_")}`;
         const result = await merge(table, [object], { cursor: "c" });
         expect(result.cursorMax).toBe(max);
         expect(result.cursorType).toBe(type);
         // The same on a call that changes nothing.
         expect(await merge(table, [object], { cursor: "c" })).toMatchObject({
            cursorMax: max,
            rowsUnchanged: 3,
         });
      });

      it("takes the greatest over the rows a load keeps, not the ones a later row replaces", async () => {
         const object = await parquet(
            "SELECT * FROM (VALUES (1, 100), (1, 5), (2, 7)) t(id, c)",
         );
         expect(
            (await merge("cur_dedupe", [object], { cursor: "c" })).cursorMax,
         ).toBe("7");
      });
   });

   describe("the guards a load can ask for", () => {
      const heal = async (table: string) => {
         const a = await parquet("SELECT 1 AS id, 'x' AS v");
         await merge(table, [a]);
         await sql(writer, `INSERT INTO ${CATALOG}.s.${table} VALUES (1, 'x')`);
         return a;
      };

      it("refuses a merge that would rewrite more rows than maxReplacedRows, with the counts, and writes nothing", async () => {
         await merge("mrr", [
            await parquet(
               "SELECT i AS id, 'v' || i AS v FROM range(1, 4) t(i)",
            ),
         ]);
         const edit = await parquet(
            "SELECT * FROM (VALUES (1, 'a'), (2, 'b'), (3, 'v3'), (4, 'new')) t(id, v)",
         );
         const before = await snapshotId();
         const error = await refusal(
            merge("mrr", [edit], { maxReplacedRows: 1 }),
         );
         expect([error.status, error.reason]).toEqual([
            422,
            "LOAD_REPLACE_LIMIT_EXCEEDED",
         ]);
         expect(error.detail).toEqual({ wouldReplace: 2, maxReplacedRows: 1 });
         expect(await snapshotId()).toBe(before);
         expect(
            await merge("mrr", [edit], { maxReplacedRows: 2 }),
         ).toMatchObject({ rowsReplaced: 2, rowsInserted: 1 });
      });

      it("makes a merge append-only at 0, and leaves it unbounded when absent", async () => {
         await merge("mrr_append", [await parquet("SELECT 1 AS id, 'a' AS v")]);
         const mixed = await parquet(
            "SELECT * FROM (VALUES (1, 'edited'), (2, 'new')) t(id, v)",
         );
         expect(
            (
               await refusal(
                  merge("mrr_append", [mixed], { maxReplacedRows: 0 }),
               )
            ).reason,
         ).toBe("LOAD_REPLACE_LIMIT_EXCEEDED");
         const fresh = await parquet("SELECT 2 AS id, 'new' AS v");
         expect(
            await merge("mrr_append", [fresh], { maxReplacedRows: 0 }),
         ).toMatchObject({ rowsInserted: 1, rowsReplaced: 0 });
         expect(await merge("mrr_append", [mixed])).toMatchObject({
            rowsReplaced: 1,
         });
      });

      it("refuses maxReplacedRows on a replace, which counts an edit as a delete", async () => {
         await merge("mrr_replace", [
            await parquet("SELECT 1 AS id, 'a' AS v"),
         ]);
         const error = await refusal(
            load("mrr_replace", {
               mode: "replace",
               key: ["id"],
               maxDeletedRows: 0,
               maxReplacedRows: 5,
               objects: [await parquet("SELECT 1 AS id, 'b' AS v")],
            }),
         );
         expect([error.status, error.reason]).toEqual([400, "INVALID_REQUEST"]);
      });

      it("answers the delete limit before the replace limit when a heal trips both", async () => {
         const a = await heal("mrr_heal");
         const both = await refusal(
            merge("mrr_heal", [a], { maxReplacedRows: 0 }),
         );
         expect(both.reason).toBe("LOAD_DELETE_LIMIT_EXCEEDED");
         const replaceOnly = await refusal(
            merge("mrr_heal", [a], { maxDeletedRows: 1, maxReplacedRows: 0 }),
         );
         expect(replaceOnly.reason).toBe("LOAD_REPLACE_LIMIT_EXCEEDED");
         expect(replaceOnly.detail).toEqual({
            wouldReplace: 1,
            maxReplacedRows: 0,
         });
      });

      it("treats a replace that sends no maxDeletedRows as one that may delete nothing", async () => {
         await merge("rep_zero", [
            await parquet(
               "SELECT i AS id, 'v' || i AS v FROM range(1, 3) t(i)",
            ),
         ]);
         const both = await parquet(
            "SELECT * FROM (VALUES (1, 'v1'), (2, 'v2')) t(id, v)",
         );
         expect(
            await load("rep_zero", {
               mode: "replace",
               key: ["id"],
               objects: [both],
            }),
         ).toMatchObject({ rowsDeleted: 0, rowsUnchanged: 2 });
         const error = await refusal(
            load("rep_zero", {
               mode: "replace",
               key: ["id"],
               objects: [await parquet("SELECT 1 AS id, 'v1' AS v")],
            }),
         );
         expect(error.reason).toBe("LOAD_DELETE_LIMIT_EXCEEDED");
         expect(error.detail).toMatchObject({
            wouldDelete: 1,
            maxDeletedRows: 0,
         });
      });
   });

   describe("missingColumns", () => {
      const seed = async (table: string) =>
         merge(table, [await parquet("SELECT 1 AS id, 'a' AS v, 10 AS extra")]);

      it("refuses a table column the objects lack under refuse, naming it, and writes NULL by default", async () => {
         await seed("miss");
         const partial = await parquet("SELECT 2 AS id, 'b' AS v");
         const before = await snapshotId();
         const error = await refusal(
            merge("miss", [partial], { missingColumns: "refuse" }),
         );
         expect([error.status, error.reason, error.detail]).toEqual([
            422,
            "LOAD_COLUMN_MISMATCH",
            {
               column: "extra",
               tableType: "INTEGER",
               loadType: null,
               violation: "missing_column",
            },
         ]);
         expect(await snapshotId()).toBe(before);
         for (const extra of [{}, { missingColumns: "write_null" }]) {
            await sql(writer, `DELETE FROM ${CATALOG}.s.miss WHERE id = 2`);
            await merge("miss", [partial], extra);
            expect(await rowsOf("miss", "id::INTEGER AS id, v, extra")).toEqual(
               [
                  { id: 1, v: "a", extra: 10 },
                  { id: 2, v: "b", extra: null },
               ],
            );
         }
      });

      it("refuses a table column that one of several objects lacks, though another carries it, and writes nothing", async () => {
         await seed("miss_some");
         const whole = await parquet("SELECT 2 AS id, 'b' AS v, 20 AS extra");
         const lacking = await parquet("SELECT 3 AS id, 'c' AS v");
         const before = await snapshotId();
         for (const objects of [
            [whole, lacking],
            [lacking, whole],
         ]) {
            const error = await refusal(
               merge("miss_some", objects, { missingColumns: "refuse" }),
            );
            expect([error.status, error.reason, error.detail]).toEqual([
               422,
               "LOAD_COLUMN_MISMATCH",
               {
                  column: "extra",
                  tableType: "INTEGER",
                  loadType: null,
                  violation: "missing_column",
               },
            ]);
         }
         expect(await snapshotId()).toBe(before);
         const another = await parquet("SELECT 4 AS id, 'd' AS v, 40 AS extra");
         expect(
            await merge("miss_some", [whole, another], {
               missingColumns: "refuse",
            }),
         ).toMatchObject({ rowsInserted: 2 });
      });

      it("refuses nothing when the objects carry every column, or the table is new", async () => {
         await seed("miss_ok");
         const whole = await parquet("SELECT 2 AS id, 'b' AS v, 20 AS extra");
         expect(
            await merge("miss_ok", [whole], { missingColumns: "refuse" }),
         ).toMatchObject({ rowsInserted: 1 });
         expect(
            await merge(
               "miss_new",
               [await parquet("SELECT 1 AS id, 'b' AS v")],
               { missingColumns: "refuse" },
            ),
         ).toMatchObject({ rowsInserted: 1 });
      });
   });

   describe("a replace's scope", () => {
      const REGION = { column: "region", values: ["a", "b"] };
      const replaceIn = (
         table: string,
         object: string,
         extra: Record<string, unknown> = {},
      ) =>
         load(table, {
            mode: "replace",
            key: ["id"],
            maxDeletedRows: 5,
            scope: REGION,
            objects: [object],
            ...extra,
         });
      const regions = (table: string) =>
         rowsOf(table, "id::INTEGER AS id, region");
      async function seeded(table: string) {
         await merge(table, [
            await parquet(
               "SELECT * FROM (VALUES (1, 'a'), (2, 'a'), (3, 'b'), (4, 'c'), (5, 'c')) t(id, region)",
            ),
         ]);
      }

      it("deletes only the in-scope keys the objects lack, leaves every other row, and counts the whole table", async () => {
         await seeded("sc");
         const object = await parquet(
            "SELECT * FROM (VALUES (1, 'a'), (3, 'b'), (6, 'a')) t(id, region)",
         );
         expect(await replaceIn("sc", object)).toMatchObject({
            rowsInserted: 1,
            rowsDeleted: 1,
            rowsUnchanged: 2,
            rowCount: 5,
         });
         expect(await regions("sc")).toEqual([
            { id: 1, region: "a" },
            { id: 3, region: "b" },
            { id: 4, region: "c" },
            { id: 5, region: "c" },
            { id: 6, region: "a" },
         ]);
      });

      it("deletes only the in-scope copy of a key the objects lack that is stored twice across the scope", async () => {
         await seeded("sc_mixed");
         await sql(writer, `INSERT INTO ${CATALOG}.s.sc_mixed VALUES (4, 'a')`);
         const object = await parquet(
            "SELECT * FROM (VALUES (1, 'a'), (2, 'a'), (3, 'b')) t(id, region)",
         );
         expect(await replaceIn("sc_mixed", object)).toMatchObject({
            rowsDeleted: 1,
            rowCount: 5,
         });
         expect(await regions("sc_mixed")).toEqual([
            { id: 1, region: "a" },
            { id: 2, region: "a" },
            { id: 3, region: "b" },
            { id: 4, region: "c" },
            { id: 5, region: "c" },
         ]);
      });

      it("keeps the stored row of an in-scope key whose staged row is stale, neither deleting nor replacing it", async () => {
         await merge(
            "sc_stale",
            [
               await parquet(
                  "SELECT * FROM (VALUES (1, 'a', 5), (2, 'a', 5), (3, 'c', 5)) t(id, region, c)",
               ),
            ],
            { cursor: "c" },
         );
         const object = await parquet(
            "SELECT * FROM (VALUES (1, 'a', 3), (2, 'a', 7)) t(id, region, c)",
         );
         expect(
            await replaceIn("sc_stale", object, { cursor: "c" }),
         ).toMatchObject({
            rowsStale: 1,
            rowsReplaced: 1,
            rowsDeleted: 0,
            rowsInserted: 0,
            rowCount: 3,
            cursorMax: "7",
         });
         expect(
            await rowsOf(
               "sc_stale",
               "id::INTEGER AS id, region, c::INTEGER AS c",
            ),
         ).toEqual([
            { id: 1, region: "a", c: 5 },
            { id: 2, region: "a", c: 7 },
            { id: 3, region: "c", c: 5 },
         ]);
      });

      it("drops a stale staged row whose key is stored outside the scope, instead of refusing the load for a row it never writes", async () => {
         await merge(
            "sc_stale_out",
            [
               await parquet(
                  "SELECT * FROM (VALUES (1, 'a', 5), (2, 'c', 10), (3, 'b', 5)) t(id, region, c)",
               ),
            ],
            { cursor: "c" },
         );
         const object = await parquet(
            "SELECT * FROM (VALUES (2, 'a', 3), (3, 'b', 9)) t(id, region, c)",
         );
         expect(
            await replaceIn("sc_stale_out", object, { cursor: "c" }),
         ).toMatchObject({
            rowsStale: 1,
            rowsReplaced: 1,
            rowsDeleted: 1,
            rowsInserted: 0,
            cursorMax: "9",
         });
         expect(
            await rowsOf(
               "sc_stale_out",
               "id::INTEGER AS id, region, c::INTEGER AS c",
            ),
         ).toEqual([
            { id: 2, region: "c", c: 10 },
            { id: 3, region: "b", c: 9 },
         ]);
      });

      it("still refuses a key stored outside the scope when its staged row is newer, and a staged row whose own scope value is outside, stale or not", async () => {
         await merge(
            "sc_stale_refused",
            [
               await parquet(
                  "SELECT * FROM (VALUES (1, 'a', 5), (2, 'c', 10)) t(id, region, c)",
               ),
            ],
            { cursor: "c" },
         );
         const before = await snapshotId();
         for (const select of [
            "SELECT 2 AS id, 'a' AS region, 20 AS c",
            "SELECT 2 AS id, 'z' AS region, 3 AS c",
            "SELECT 1 AS id, 'z' AS region, 9 AS c",
         ]) {
            const error = await refusal(
               replaceIn("sc_stale_refused", await parquet(select), {
                  cursor: "c",
               }),
            );
            expect(error.detail).toMatchObject({
               column: "region",
               violation: "out_of_scope",
            });
         }
         expect(await snapshotId()).toBe(before);
      });

      it("counts the delete limit against the whole table", async () => {
         await seeded("sc_limit");
         const object = await parquet("SELECT 1 AS id, 'a' AS region");
         const before = await snapshotId();
         const error = await refusal(
            replaceIn("sc_limit", object, { maxDeletedRows: 1 }),
         );
         expect(error.reason).toBe("LOAD_DELETE_LIMIT_EXCEEDED");
         expect(error.detail).toEqual({
            wouldDelete: 2,
            rowsBefore: 5,
            maxDeletedRows: 1,
         });
         expect(await snapshotId()).toBe(before);
      });

      it("rewrites an in-scope key's changed row and leaves the stored out-of-scope keys alone", async () => {
         await seeded("sc_edit");
         const object = await parquet(
            "SELECT * FROM (VALUES (1, 'b'), (2, 'a'), (3, 'b')) t(id, region)",
         );
         expect(await replaceIn("sc_edit", object)).toMatchObject({
            rowsReplaced: 1,
            rowsDeleted: 0,
            rowCount: 5,
         });
         expect(await regions("sc_edit")).toEqual([
            { id: 1, region: "b" },
            { id: 2, region: "a" },
            { id: 3, region: "b" },
            { id: 4, region: "c" },
            { id: 5, region: "c" },
         ]);
      });

      it("refuses a staged key that is stored outside the scope, so no key is ever stored twice", async () => {
         await seeded("sc_stored");
         const object = await parquet("SELECT 4 AS id, 'a' AS region");
         const before = await snapshotId();
         const error = await refusal(replaceIn("sc_stored", object));
         expect([error.status, error.reason, error.detail]).toEqual([
            422,
            "LOAD_COLUMN_MISMATCH",
            expect.objectContaining({
               column: "region",
               violation: "out_of_scope",
            }),
         ]);
         expect(await snapshotId()).toBe(before);
         expect(await regions("sc_stored")).toHaveLength(5);
      });

      it("refuses a staged row whose scope value is outside the values, or NULL", async () => {
         await seeded("sc_out");
         for (const select of [
            "SELECT 1 AS id, 'c' AS region",
            "SELECT 1 AS id, NULL::VARCHAR AS region",
            "SELECT * FROM (VALUES (1, 'a'), (6, 'z')) t(id, region)",
         ]) {
            const error = await refusal(
               replaceIn("sc_out", await parquet(select)),
            );
            expect(error.detail).toMatchObject({
               column: "region",
               violation: "out_of_scope",
            });
         }
         expect(await regions("sc_out")).toHaveLength(5);
      });

      it("creates a table from in-scope rows, and refuses an out-of-scope row of a first load", async () => {
         const good = await parquet(
            "SELECT * FROM (VALUES (1, 'a'), (2, 'b')) t(id, region)",
         );
         expect(await replaceIn("sc_new", good)).toMatchObject({
            rowsInserted: 2,
            rowCount: 2,
         });
         const bad = await parquet("SELECT 1 AS id, 'c' AS region");
         expect(
            (await refusal(replaceIn("sc_new_bad", bad))).detail,
         ).toMatchObject({ violation: "out_of_scope" });
      });

      it("scopes an integer column and a DATE column, and refuses a value that does not round-trip", async () => {
         await merge("sc_int", [
            await parquet(
               "SELECT * FROM (VALUES (1, 7), (2, 7), (3, 8)) t(id, n)",
            ),
         ]);
         const object = await parquet("SELECT * FROM (VALUES (1, 7)) t(id, n)");
         const byN = (values: string[]) =>
            load("sc_int", {
               mode: "replace",
               key: ["id"],
               maxDeletedRows: 5,
               scope: { column: "n", values },
               objects: [object],
            });
         expect(await byN(["7"])).toMatchObject({
            rowsDeleted: 1,
            rowCount: 2,
         });
         for (const bad of [
            "1.5",
            "007",
            " 7",
            "seven",
            "99999999999999999999",
         ]) {
            const error = await refusal(byN([bad]));
            expect(error.detail).toMatchObject({
               column: "n",
               violation: "scope_value",
            });
         }
         await merge("sc_date", [
            await parquet(
               "SELECT * FROM (VALUES (1, DATE '2026-01-01'), (2, DATE '2026-01-02')) t(id, d)",
            ),
         ]);
         const day = await parquet("SELECT 1 AS id, DATE '2026-01-01' AS d");
         const byD = (value: string) =>
            load("sc_date", {
               mode: "replace",
               key: ["id"],
               maxDeletedRows: 5,
               scope: { column: "d", values: [value] },
               objects: [day],
            });
         expect((await refusal(byD("2026-13-01"))).detail).toMatchObject({
            violation: "scope_value",
         });
         expect(await byD("2026-01-01")).toMatchObject({
            rowsDeleted: 0,
            rowCount: 2,
         });
      });

      it("refuses a scope column that is missing, or a FLOAT or BOOLEAN one", async () => {
         const select =
            "SELECT 1 AS id, 1.5::DOUBLE AS f, true AS b, 'a' AS region";
         await merge("sc_col", [await parquet(select)]);
         const object = await parquet(select);
         for (const column of ["nope", "f", "b"]) {
            const error = await refusal(
               load("sc_col", {
                  mode: "replace",
                  key: ["id"],
                  maxDeletedRows: 5,
                  scope: { column, values: ["1"] },
                  objects: [object],
               }),
            );
            expect([error.status, error.detail]).toEqual([
               422,
               expect.objectContaining({ column, violation: "scope_column" }),
            ]);
         }
      });

      it("is refused on a merge, a keyless replace, and with 1001 values", async () => {
         const object = await parquet("SELECT 1 AS id, 'a' AS region");
         for (const body of [
            { mode: "merge", key: ["id"], scope: REGION },
            { mode: "replace", maxDeletedRows: 5, scope: REGION },
            {
               mode: "replace",
               key: ["id"],
               scope: {
                  column: "region",
                  values: Array.from({ length: 1001 }, (_, i) => `v${i}`),
               },
            },
         ]) {
            const error = await refusal(
               load("sc_bad", { ...body, objects: [object] }),
            );
            expect([error.status, error.reason]).toEqual([
               400,
               "INVALID_REQUEST",
            ]);
         }
      });
   });

   describe("cursor enforcement", () => {
      const seeded = async (table: string, rows: string) =>
         merge(
            table,
            [await parquet(`SELECT * FROM (VALUES ${rows}) t(id, c)`)],
            { cursor: "c" },
         );
      const cursorRows = (table: string) =>
         rowsOf(table, "id::INTEGER AS id, c::INTEGER AS c");

      it("drops a stale row before choosing the later of a key's rows, so an older later file never hides a newer earlier one", async () => {
         await seeded("cur_dedupe2", "(1, 4)");
         const first = await parquet("SELECT 1 AS id, 5 AS c");
         const later = await parquet("SELECT 1 AS id, 3 AS c");
         expect(
            await merge("cur_dedupe2", [first, later], { cursor: "c" }),
         ).toMatchObject({
            rowsReplaced: 1,
            rowsStale: 1,
            cursorMax: "5",
         });
         expect(await cursorRows("cur_dedupe2")).toEqual([{ id: 1, c: 5 }]);
      });

      it("never calls a NULL cursor stale, on either side", async () => {
         await seeded("cur_null", "(1, 4), (2, NULL)");
         const object = await parquet(
            "SELECT * FROM (VALUES (1, NULL::INTEGER), (2, 1)) t(id, c)",
         );
         expect(
            await merge("cur_null", [object], { cursor: "c" }),
         ).toMatchObject({ rowsReplaced: 2, rowsStale: 0 });
         expect(await cursorRows("cur_null")).toEqual([
            { id: 1, c: null },
            { id: 2, c: 1 },
         ]);
      });

      it("keeps a row whose cursor equals the stored one's, which is not older", async () => {
         await seeded("cur_equal", "(1, 4)");
         const object = await parquet("SELECT 1 AS id, 4 AS c, 'x' AS w");
         expect(
            await merge("cur_equal", [object], { cursor: "c" }),
         ).toMatchObject({ rowsReplaced: 1, rowsStale: 0, cursorMax: "4" });
      });

      it("answers a load whose every row is stale as one that changed nothing, with rowsStale and no cursor", async () => {
         await seeded("cur_all", "(1, 9)");
         const before = await snapshotId();
         const answer = await admin.loadTable(CATALOG, "s", "cur_all", {
            mode: "merge",
            key: ["id"],
            objects: [await parquet("SELECT 1 AS id, 3 AS c")],
            cursor: "c",
         });
         expect(answer.created).toBe(false);
         expect(answer.load).toMatchObject({
            rowsInserted: 0,
            rowsReplaced: 0,
            rowsStale: 1,
            rowsUnchanged: 0,
            cursorMax: null,
            rowCount: 1,
         });
         expect(await snapshotId()).toBe(before);
         expect(await cursorRows("cur_all")).toEqual([{ id: 1, c: 9 }]);
      });

      it("reports cursorMax over the rows kept, not the stale ones", async () => {
         await seeded("cur_max", "(1, 9)");
         const object = await parquet(
            "SELECT * FROM (VALUES (1, 3), (2, 7)) t(id, c)",
         );
         expect(
            await merge("cur_max", [object], { cursor: "c" }),
         ).toMatchObject({ rowsInserted: 1, rowsStale: 1, cursorMax: "7" });
      });

      it("counts no stale row without a cursor, and reports 0", async () => {
         await seeded("cur_none", "(1, 9)");
         expect(
            await merge("cur_none", [await parquet("SELECT 1 AS id, 3 AS c")]),
         ).toMatchObject({ rowsReplaced: 1, rowsStale: 0 });
         expect(await cursorRows("cur_none")).toEqual([{ id: 1, c: 3 }]);
      });

      it("never deletes a stale row's key in a keyed replace", async () => {
         await seeded("cur_replace", "(1, 9), (2, 1)");
         expect(
            await load("cur_replace", {
               mode: "replace",
               key: ["id"],
               maxDeletedRows: 1,
               cursor: "c",
               objects: [await parquet("SELECT 1 AS id, 3 AS c")],
            }),
         ).toMatchObject({ rowsStale: 1, rowsDeleted: 1, rowCount: 1 });
         expect(await cursorRows("cur_replace")).toEqual([{ id: 1, c: 9 }]);
      });

      it("records rowsStale, so a read and a replay answer it", async () => {
         await seeded("cur_read", "(1, 9)");
         const body = {
            mode: "merge",
            key: ["id"],
            cursor: "c",
            objects: [
               await parquet("SELECT * FROM (VALUES (1, 3), (2, 7)) t(id, c)"),
            ],
         };
         const first = await admin.loadTable(
            CATALOG,
            "s",
            "cur_read",
            body,
            "k",
         );
         const read = await admin.getLoad(
            CATALOG,
            "s",
            "cur_read",
            (first.load as { id: string }).id,
         );
         expect(read.rowsStale).toBe(1);
         const replay = await admin.loadTable(
            CATALOG,
            "s",
            "cur_read",
            body,
            "k",
         );
         expect(replay.load).toEqual(first.load);
      });
   });

   describe("the columns a load reports", () => {
      const define = (table: string, objects: string[]) =>
         admin.putTable(
            CATALOG,
            "s",
            table,
            { columnsFrom: { objects, key: ["id"] } },
            true,
         );
      const loadOf = async (
         table: string,
         object: string,
      ): Promise<Record<string, unknown>> =>
         (
            await admin.loadTable(CATALOG, "s", table, {
               mode: "merge",
               key: ["id"],
               objects: [object],
            })
         ).load as unknown as Record<string, unknown>;

      it("lists every written column on a create, keys first, and none widened", async () => {
         const created = await loadOf(
            "cols_new",
            await parquet("SELECT 'a' AS v, 1 AS id, 2.5::DOUBLE AS w"),
         );
         expect(created.columnsAdded).toEqual(["id", "v", "w"]);
         expect(created.columnsWidened).toEqual([]);
      });

      it("lists the names a load added and widened, empty when nothing changed, and returns them on a read", async () => {
         await loadOf(
            "cols_chg",
            await parquet("SELECT 1 AS id, 'a' AS v, 3::INTEGER AS n"),
         );
         const changed = await loadOf(
            "cols_chg",
            await parquet(
               "SELECT 2 AS id, 'b' AS v, 4::BIGINT AS n, 1 AS extra",
            ),
         );
         expect(changed).toMatchObject({
            columnsAdded: ["extra"],
            columnsWidened: ["n"],
         });
         const plain = await loadOf(
            "cols_chg",
            await parquet(
               "SELECT 3 AS id, 'c' AS v, 5::BIGINT AS n, 2 AS extra",
            ),
         );
         expect(plain).toMatchObject({ columnsAdded: [], columnsWidened: [] });
         const read = await admin.getLoad(
            CATALOG,
            "s",
            "cols_chg",
            changed.id as string,
         );
         expect(read).toMatchObject({
            columnsAdded: ["extra"],
            columnsWidened: ["n"],
         });
      });

      it("lists every written column on a first load into a defined table, and none on a no-op", async () => {
         const object = await parquet("SELECT 1 AS id, 'a' AS v");
         await define("cols_def", [object]);
         expect(await loadOf("cols_def", object)).toMatchObject({
            columnsAdded: ["id", "v"],
            columnsWidened: [],
         });
         const noop = await admin.loadTable(CATALOG, "s", "cols_def", {
            mode: "merge",
            key: ["id"],
            objects: [object],
         });
         expect(noop.created).toBe(false);
         expect(noop.load).not.toHaveProperty("columnsAdded");
      });
   });

   describe("author", () => {
      const newest = async () => (await admin.listSnapshots(CATALOG, 1))[0];

      it("becomes the snapshot's author, and the load's, in place of publisher-admin", async () => {
         const object = await parquet("SELECT 1 AS id, 'a' AS v");
         const { load: made } = await admin.loadTable(CATALOG, "s", "auth", {
            mode: "merge",
            key: ["id"],
            objects: [object],
            author: "o'brien <ob@example.com>",
         });
         expect(await newest()).toMatchObject({
            author: "o'brien <ob@example.com>",
         });
         const read = await admin.getLoad(
            CATALOG,
            "s",
            "auth",
            (made as { id: string }).id,
         );
         expect(read.author).toBe("o'brien <ob@example.com>");
         const [listed] = (await admin.listLoads(CATALOG, "s", "auth", 1))
            .items;
         expect(listed.author).toBe("o'brien <ob@example.com>");
      });

      it("keeps publisher-admin when the request names none", async () => {
         await merge("auth_none", [await parquet("SELECT 1 AS id, 'a' AS v")]);
         expect(await newest()).toMatchObject({ author: "publisher-admin" });
      });

      it("is found by an Idempotency-Key replay, which writes nothing", async () => {
         const body = {
            mode: "merge",
            key: ["id"],
            objects: [await parquet("SELECT 1 AS id, 'a' AS v")],
            author: "alice",
         };
         const first = await admin.loadTable(
            CATALOG,
            "s",
            "auth_key",
            body,
            "k",
         );
         const before = await snapshotId();
         const replay = await admin.loadTable(
            CATALOG,
            "s",
            "auth_key",
            body,
            "k",
         );
         expect(replay.load).toEqual(first.load);
         expect(await snapshotId()).toBe(before);
      });
   });

   describe("objects", () => {
      it("refuses a missing object as unreadable, naming no path", async () => {
         const good = await parquet("SELECT 1 AS id, 'x' AS v");
         const missing = join(dataPath, "staging", "missing.parquet");
         const error = await refusal(merge("unread", [good, missing]));
         expect([error.status, error.reason]).toEqual([
            422,
            "OBJECT_UNREADABLE",
         ]);
         expect(error.message).not.toContain("missing.parquet");
         expect(error.message).not.toContain(root);
         expect(error.detail).toEqual({ object: 1 });
      });

      it("refuses a file that is not Parquet as unreadable", async () => {
         const file = join(dataPath, "staging", "not_parquet.parquet");
         mkdirSync(dirname(file), { recursive: true });
         writeFileSync(file, "this is not parquet");
         const error = await refusal(merge("unread2", [file]));
         expect([error.status, error.reason]).toEqual([
            422,
            "OBJECT_UNREADABLE",
         ]);
         expect(error.message).not.toContain(root);
      });

      it("reads a column from the object, not from a k=v directory above it", async () => {
         const dir = `hive_${counter++}`;
         const objects = [
            await parquet(
               "SELECT 1 AS id, 5::INTEGER AS x",
               dataPath,
               `${dir}/x=1/a`,
            ),
            await parquet(
               "SELECT 2 AS id, 6::INTEGER AS x",
               dataPath,
               `${dir}/x=2/b`,
            ),
         ];
         expect(await merge("hive", objects)).toMatchObject({
            rowsInserted: 2,
         });
         expect(await rowsOf("hive", "id::INTEGER AS id, x")).toEqual([
            { id: 1, x: 5 },
            { id: 2, x: 6 },
         ]);
         expect(
            (await admin.getTable(CATALOG, "s", "hive")).columns.find(
               (c) => c.name === "x",
            )?.type,
         ).toBe("INTEGER");
         // Objects that type the column differently are described one by one, too.
         const mixed = [
            await parquet(
               "SELECT 3 AS id, 7::SMALLINT AS x",
               dataPath,
               `${dir}/x=3/c`,
            ),
            await parquet(
               "SELECT 4 AS id, 8::INTEGER AS x",
               dataPath,
               `${dir}/x=4/d`,
            ),
         ];
         expect(await merge("hive", mixed)).toMatchObject({ rowsInserted: 2 });
         expect(await rowsOf("hive", "id::INTEGER AS id, x")).toEqual([
            { id: 1, x: 5 },
            { id: 2, x: 6 },
            { id: 3, x: 7 },
            { id: 4, x: 8 },
         ]);
      });

      it("refuses an object outside the data path", async () => {
         const outside = join(root, "elsewhere.parquet");
         const error = await refusal(merge("outside", [outside]));
         expect([error.status, error.reason]).toEqual([
            400,
            "OBJECT_OUTSIDE_DATA_PATH",
         ]);
      });

      it("answers 404 for a catalog or a schema that does not exist", async () => {
         const object = await parquet("SELECT 1 AS id");
         expect(
            (
               await refusal(
                  admin.loadTable("nowhere", "s", "t", {
                     mode: "merge",
                     key: ["id"],
                     objects: [object],
                  }),
               )
            ).reason,
         ).toBe("CATALOG_NOT_FOUND");
         expect(
            (
               await refusal(
                  admin.loadTable(CATALOG, "nowhere", "t", {
                     mode: "merge",
                     key: ["id"],
                     objects: [object],
                  }),
               )
            ).reason,
         ).toBe("SCHEMA_NOT_FOUND");
      });
   });

   describe("admission", () => {
      /** Runs `run` with `hook` called while its load holds the table's lock, after it planned and right before it confirms the lock and commits. */
      async function beforeCommit<T>(
         hook: () => Promise<void>,
         run: () => Promise<T>,
      ): Promise<T> {
         const lock = spyOn(admin, "withTableLock");
         lock.mockImplementation(
            (catalog, schema, table, fn, arrival) =>
               CatalogAdmin.prototype.withTableLock.call(
                  admin,
                  catalog,
                  schema,
                  table,
                  (held) =>
                     fn({
                        ...held,
                        assertLockHeld: async () => {
                           await hook();
                           await held.assertLockHeld();
                        },
                     }),
                  arrival,
               ) as ReturnType<typeof fn>,
         );
         try {
            return await run();
         } finally {
            lock.mockRestore();
         }
      }

      it("refuses an overlapping load of the same table from another replica, and loads it once the first finishes", async () => {
         const object = await parquet(
            "SELECT i AS id, 'v' || i AS v FROM range(1, 4) t(i)",
         );
         const other = new CatalogAdmin({ catalogDatabase: conninfo });
         let busy: CatalogAdminError | undefined;
         const first = await beforeCommit(
            async () => {
               // Another replica has a load slot of its own: only the table's lock refuses it.
               busy = await refusal(
                  other.loadTable(CATALOG, "s", "overlap", {
                     mode: "merge",
                     key: ["id"],
                     objects: [object],
                  }),
               );
            },
            () => merge("overlap", [object]),
         );
         expect([busy?.status, busy?.reason, busy?.detail]).toEqual([
            503,
            "LOAD_BUSY",
            { cause: "lock" },
         ]);
         expect(busy?.message).toContain("is already running");
         expect(first.rowsInserted).toBe(3);
         expect(
            (
               await other.loadTable(CATALOG, "s", "overlap", {
                  mode: "merge",
                  key: ["id"],
                  objects: [object],
               })
            ).load,
         ).toMatchObject({ rowsUnchanged: 3, rowsInserted: 0 });
      });

      it("never races a load: another replica's compaction is refused while a load of the table holds its lock", async () => {
         const object = await parquet(
            "SELECT i AS id, 'v' || i AS v FROM range(1, 4) t(i)",
         );
         await merge("cp_busy", [object]);
         const other = new CatalogAdmin({ catalogDatabase: conninfo });
         let busy: CatalogAdminError | undefined;
         await beforeCommit(
            async () => {
               busy = await refusal(
                  other.compactTable(CATALOG, "s", "cp_busy", undefined),
               );
            },
            async () =>
               merge("cp_busy", [await parquet("SELECT 9 AS id, 'w' AS v")]),
         );
         expect([busy?.status, busy?.reason, busy?.detail]).toEqual([
            503,
            "LOAD_BUSY",
            { cause: "lock" },
         ]);
         expect(
            await other.compactTable(CATALOG, "s", "cp_busy", undefined),
         ).toEqual({
            filesRewritten: 0,
            filesMerged: 2,
            snapshotIds: [await snapshotId()],
         });
      }, 60_000);

      it("rolls back and answers 503 when the lock's connection dies before the commit", async () => {
         const object = await parquet(
            "SELECT i AS id, 'v' || i AS v FROM range(1, 4) t(i)",
         );
         const before = await snapshotId();
         const error = await refusal(
            beforeCommit(
               async () => {
                  const [row] = await superuser(
                     "select pid from pg_locks where locktype = 'advisory' and granted and database = (select oid from pg_database where datname = current_database())",
                     DB,
                  );
                  await superuser(
                     `select pg_terminate_backend(${Number(row.pid)})`,
                  );
               },
               () => merge("killed", [object]),
            ),
         );
         expect([error.status, error.reason]).toEqual([503, "LOAD_BUSY"]);
         expect(await snapshotId()).toBe(before);
         expect(await admin.listTables(CATALOG, "s")).not.toContainEqual(
            expect.objectContaining({ name: "killed" }),
         );
         // The lock went with its connection: the retry loads.
         expect((await merge("killed", [object])).rowsInserted).toBe(3);
      });

      it("answers a plain error, not a 503 LOAD_BUSY or a lost-lock count, when the lock's connection dies after the commit", async () => {
         const harness = await startMetricsHarness();
         resetInstrumentsForTesting();
         const object = await parquet(
            "SELECT i AS id, 'v' || i AS v FROM range(1, 4) t(i)",
         );
         const lock = spyOn(admin, "withTableLock");
         lock.mockImplementation(
            (catalog, schema, table, fn) =>
               CatalogAdmin.prototype.withTableLock.call(
                  admin,
                  catalog,
                  schema,
                  table,
                  (held) => {
                     // Kills the connection right before the load's record is read back.
                     const killing =
                        (read: typeof held.pg): typeof held.pg =>
                        async (query) => {
                           if (
                              query.includes("ducklake_snapshot_changes") &&
                              !query.includes('"kind":"define"')
                           ) {
                              const [{ pid }] = await held.pg(
                                 "SELECT pg_backend_pid() AS pid",
                              );
                              await superuser(
                                 `select pg_terminate_backend(${Number(pid)})`,
                              );
                           }
                           return read(query);
                        };
                     return fn({
                        ...held,
                        pg: killing(held.pg),
                        pgAfterCommit: killing(held.pgAfterCommit),
                     });
                  },
               ) as ReturnType<typeof fn>,
         );
         try {
            const error = await merge("committed_then_lost", [object]).then(
               () => undefined,
               (e) => e,
            );
            expect(error).toBeInstanceOf(Error);
            expect(error).not.toBeInstanceOf(CatalogAdminError);
            expect((error as Error).message).toContain(
               "committed, but its record could not be read back; a retry runs the load again",
            );
            expect(
               await harness.collectCounter("publisher_load_rejections_total", {
                  cause: "lost",
               }),
            ).toBe(0);
         } finally {
            lock.mockRestore();
            resetInstrumentsForTesting();
            await harness.shutdown();
         }
         // The load did commit: its retry finds nothing to do.
         expect(
            (await merge("committed_then_lost", [object])).rowsUnchanged,
         ).toBe(3);
      });

      it("rolls back and answers 409 when another replica replaces the table before the commit", async () => {
         const first = await parquet(
            "SELECT i AS id, 'v' || i AS v FROM range(1, 4) t(i)",
         );
         await merge("raced", [first]);
         const replacer = await attached("loads_replacer", "write");
         const changed = await parquet(
            "SELECT * FROM (VALUES (1, 'changed'), (7, 'new')) t(id, v)",
         );
         const error = await refusal(
            beforeCommit(
               () =>
                  sql(
                     replacer,
                     `CREATE OR REPLACE TABLE ${CATALOG}.s.raced AS SELECT 99 AS id, 'replaced' AS v`,
                  ).then(() => undefined),
               () => merge("raced", [changed]),
            ),
         );
         expect([error.status, error.reason]).toEqual([409, "LOAD_CONFLICT"]);
         // Only the replace landed; the load's rows did not.
         expect(await rowsOf("raced")).toEqual([{ id: 99, v: "replaced" }]);
         // The retry loads against the new table.
         expect(
            await merge("raced", [
               await parquet("SELECT 99 AS id, 'replaced' AS v"),
            ]),
         ).toMatchObject({ rowsUnchanged: 1 });
      });

      it.each(["merge into", "create"] as const)(
         "rolls back and answers 409 when another replica drops the schema before a load would %s its table",
         async (into) => {
            const schema = `dropped_${counter++}`;
            await admin.createSchema(CATALOG, schema, undefined, false);
            const loadInto = (objects: string[]) =>
               admin.loadTable(CATALOG, schema, "t", {
                  mode: "merge",
                  key: ["id"],
                  objects,
               });
            if (into === "merge into") {
               await loadInto([await parquet("SELECT 1 AS id, 'a' AS v")]);
            }
            const dropper = await attached(
               `loads_dropper_${counter++}`,
               "write",
            );
            const object = await parquet(
               "SELECT * FROM (VALUES (1, 'changed'), (2, 'new')) t(id, v)",
            );
            let dropped = 0;
            const error = await refusal(
               beforeCommit(
                  async () => {
                     await sql(
                        dropper,
                        `DROP SCHEMA ${CATALOG}.${schema} CASCADE`,
                     );
                     dropped = await snapshotId();
                  },
                  () => loadInto([object]),
               ),
            );
            expect([error.status, error.reason]).toEqual([
               409,
               "LOAD_CONFLICT",
            ]);
            // The drop is the last commit: the load wrote nothing after it.
            expect(await snapshotId()).toBe(dropped);
            expect(
               await sql(
                  reader,
                  `SELECT schema_name FROM duckdb_schemas() WHERE database_name = '${CATALOG}' AND schema_name = '${schema}'`,
               ),
            ).toEqual([]);
         },
      );

      it("answers 404 SCHEMA_NOT_FOUND when another replica drops the schema before the load's transaction begins", async () => {
         const schema = `dropped_${counter++}`;
         await admin.createSchema(CATALOG, schema, undefined, false);
         const dropper = await attached(`loads_dropper_${counter++}`, "write");
         const object = await parquet("SELECT 1 AS id, 'a' AS v");
         // The load has read the schema's owner, so the schema is past the 404 check on the catalog database.
         const lock = spyOn(admin, "withTableLock");
         lock.mockImplementation(
            (catalog, schemaName, table, fn) =>
               CatalogAdmin.prototype.withTableLock.call(
                  admin,
                  catalog,
                  schemaName,
                  table,
                  (held) =>
                     fn({
                        ...held,
                        pg: async (query) => {
                           const rows = await held.pg(query);
                           if (query.includes("pg_get_userbyid")) {
                              await sql(
                                 dropper,
                                 `DROP SCHEMA ${CATALOG}.${schema} CASCADE`,
                              );
                           }
                           return rows;
                        },
                     }),
               ) as ReturnType<typeof fn>,
         );
         let error: CatalogAdminError;
         try {
            error = await refusal(
               admin.loadTable(CATALOG, schema, "t", {
                  mode: "merge",
                  key: ["id"],
                  objects: [object],
               }),
            );
         } finally {
            lock.mockRestore();
         }
         expect([error.status, error.reason]).toEqual([
            404,
            "SCHEMA_NOT_FOUND",
         ]);
      });

      it("waits for this process's load slot and runs when it frees", async () => {
         const object = await parquet("SELECT 1 AS id, 'x' AS v");
         const held = (await admin.slots.acquire())!;
         const waiting = merge("slot_wait", [object]);
         setTimeout(() => held.release(), 50);
         expect((await waiting).rowsInserted).toBe(1);
         expect(admin.slots.active).toBe(0);
      });

      it("refuses a load with 503 LOAD_BUSY slot once no slot frees within the wait, and releases the table's lock", async () => {
         const object = await parquet("SELECT 1 AS id, 'x' AS v");
         const held = (await admin.slots.acquire())!;
         try {
            const error = await refusal(merge("slot", [object]));
            expect([error.status, error.reason, error.detail]).toEqual([
               503,
               "LOAD_BUSY",
               { cause: "slot" },
            ]);
         } finally {
            held.release();
         }
         expect((await merge("slot", [object])).rowsInserted).toBe(1);
         expect(admin.slots.active).toBe(0);
      });

      describe("a keyed load's arrival", () => {
         const keyed = (
            via: CatalogAdmin,
            table: string,
            objects: string[],
            key: string,
            extra: Record<string, unknown> = {},
         ) =>
            via.loadTable(
               CATALOG,
               "s",
               table,
               { mode: "merge", key: ["id"], objects, ...extra },
               key,
            );

         /** Resolves true once `n` backends wait on an advisory lock. */
         const waitingOnArrival = (n: number) =>
            pollUntil(
               async () =>
                  Number(
                     (
                        await superuser(
                           "select count(*)::int as n from pg_locks l join pg_database d on d.oid = l.database " +
                              `where l.locktype = 'advisory' and not l.granted and d.datname = '${DB}'`,
                        )
                     )[0].n,
                  ) >= n,
               5_000,
               10,
            );

         it("makes a duplicate key wait for the first send and replay it, and refuses a changed body after the wait", async () => {
            const object = await parquet(
               "SELECT i AS id, 'v' || i AS v FROM range(1, 4) t(i)",
            );
            const other = new CatalogAdmin({ catalogDatabase: conninfo });
            let same: ReturnType<typeof keyed> | undefined;
            let changed: Promise<CatalogAdminError> | undefined;
            let once = false;
            const first = await beforeCommit(
               async () => {
                  if (once) return;
                  once = true;
                  same = keyed(other, "arrive", [object], "dup");
                  changed = refusal(
                     keyed(other, "arrive", [object], "dup", {
                        maxReplacedRows: 0,
                     }),
                  );
                  // Both are blocked on the key's arrival lock, not refused.
                  expect(await waitingOnArrival(2)).toBe(true);
               },
               () => keyed(admin, "arrive", [object], "dup"),
            );
            if (!first.created) throw new Error("the load committed nothing");
            expect(await same!).toStrictEqual(first);
            const reused = await changed!;
            expect([reused.status, reused.reason]).toEqual([
               409,
               "IDEMPOTENCY_KEY_REUSED",
            ]);
            // Neither waiter wrote: the first send's snapshot is still the newest.
            expect(await snapshotId()).toBe(first.load.snapshotId);
            expect(await rowsOf("arrive")).toHaveLength(3);
         });

         it("answers 409 LOAD_IN_PROGRESS with Retry-After once the running send outlasts the wait, and counts it as in_progress", async () => {
            const harness = await startMetricsHarness();
            resetInstrumentsForTesting();
            const object = await parquet("SELECT 1 AS id, 'x' AS v");
            const impatient = new CatalogAdmin({
               catalogDatabase: conninfo,
               arrivalWaitMillis: 300,
            });
            let busy: CatalogAdminError | undefined;
            let first: Awaited<ReturnType<typeof keyed>>;
            try {
               first = await beforeCommit(
                  async () => {
                     busy = await refusal(
                        keyed(impatient, "impatient", [object], "slow"),
                     );
                  },
                  () => keyed(admin, "impatient", [object], "slow"),
               );
               expect(
                  await harness.collectCounter(
                     "publisher_load_rejections_total",
                     { cause: "in_progress" },
                  ),
               ).toBe(1);
            } finally {
               resetInstrumentsForTesting();
               await harness.shutdown();
            }
            expect([busy?.status, busy?.reason, busy?.headers]).toEqual([
               409,
               "LOAD_IN_PROGRESS",
               { "Retry-After": "10" },
            ]);
            // The refused wait left the table's lock and the key alone: the resend replays.
            expect(
               await keyed(impatient, "impatient", [object], "slow"),
            ).toStrictEqual(first);
         });

         it("refuses a committed key's changed body as 409 IDEMPOTENCY_KEY_REUSED, not 503 LOAD_BUSY, while another write holds the table's lock", async () => {
            const object = await parquet("SELECT 1 AS id, 'x' AS v");
            await keyed(admin, "reuse_busy", [object], "k");
            const other = new CatalogAdmin({ catalogDatabase: conninfo });
            let reused: CatalogAdminError | undefined;
            let once = false;
            await beforeCommit(
               async () => {
                  if (once) return;
                  once = true;
                  reused = await refusal(
                     keyed(other, "reuse_busy", [object], "k", {
                        maxReplacedRows: 0,
                     }),
                  );
               },
               async () =>
                  merge("reuse_busy", [
                     await parquet("SELECT 2 AS id, 'y' AS v"),
                  ]),
            );
            expect([reused?.status, reused?.reason]).toEqual([
               409,
               "IDEMPOTENCY_KEY_REUSED",
            ]);
         });

         it("replays a committed key with no slot, even while every slot is held", async () => {
            const object = await parquet("SELECT 1 AS id, 'x' AS v");
            const first = await keyed(admin, "fast", [object], "k");
            const held = (await admin.slots.acquire())!;
            try {
               const before = await snapshotId();
               expect(await keyed(admin, "fast", [object], "k")).toStrictEqual(
                  first,
               );
               expect(await snapshotId()).toBe(before);
               // A changed body is refused by the same early read, with no slot either.
               const reused = await refusal(
                  keyed(admin, "fast", [object], "k", { maxReplacedRows: 0 }),
               );
               expect(reused.reason).toBe("IDEMPOTENCY_KEY_REUSED");
               // A new key still needs one.
               const busy = await refusal(
                  keyed(admin, "fast", [object], "other-key"),
               );
               expect(busy.detail).toEqual({ cause: "slot" });
            } finally {
               held.release();
            }
         });

         it("replays what an in-doubt first send committed after the early read, instead of running again", async () => {
            const object = await parquet(
               "SELECT i AS id, 'v' || i AS v FROM range(1, 4) t(i)",
            );
            // The first send commits with the key outside the arrival lock this request holds.
            const lone = new CatalogAdmin({ catalogDatabase: conninfo });
            const unlocked = spyOn(lone, "withTableLock");
            unlocked.mockImplementation(
               (catalog, schema, table, fn) =>
                  CatalogAdmin.prototype.withTableLock.call(
                     lone,
                     catalog,
                     schema,
                     table,
                     fn,
                  ) as ReturnType<typeof fn>,
            );
            let committed: Awaited<ReturnType<typeof keyed>> | undefined;
            const lock = spyOn(admin, "withTableLock");
            lock.mockImplementation(
               (catalog, schema, table, fn, arrival) =>
                  CatalogAdmin.prototype.withTableLock.call(
                     admin,
                     catalog,
                     schema,
                     table,
                     fn,
                     arrival && {
                        ...arrival,
                        find: async (pg) => {
                           const found = await arrival.find(pg);
                           // The key is not there when the early read looks, and is by the fence.
                           committed = await keyed(
                              lone,
                              "raced_key",
                              [object],
                              "doubt",
                           );
                           return found;
                        },
                     },
                  ) as ReturnType<typeof fn>,
            );
            let second: Awaited<ReturnType<typeof keyed>>;
            try {
               second = await keyed(admin, "raced_key", [object], "doubt");
            } finally {
               lock.mockRestore();
               unlocked.mockRestore();
            }
            expect(committed?.created).toBe(true);
            expect(second).toStrictEqual(committed!);
         });
      });
   });

   describe("metering", () => {
      it("meters the rows a load wrote, none for a no-op, and an error for a refusal", async () => {
         const object = await parquet(
            "SELECT i AS id, 'v' || i AS v FROM range(1, 4) t(i)",
         );
         const wrote = await metered(() => merge("meter", [object]));
         expect(wrote).toHaveLength(1);
         expect(wrote[0]).toMatchObject({
            surface: "load",
            connection: CATALOG,
            catalog: CATALOG,
            rows: 3,
            status: "ok",
         });
         const changed = await parquet(
            "SELECT * FROM (VALUES (1, 'x'), (9, 'y')) t(id, v)",
         );
         expect((await metered(() => merge("meter", [changed])))[0].rows).toBe(
            2,
         );
         expect(
            (await metered(() => merge("meter", [changed])))[0],
         ).toMatchObject({
            rows: 0,
            status: "ok",
         });
         const refused = await metered(() =>
            load("meter", {
               mode: "replace",
               key: ["id"],
               maxDeletedRows: 0,
               objects: [changed],
            }),
         );
         expect(refused).toHaveLength(1);
         expect(refused[0]).toMatchObject({ status: "error" });
         expect(refused[0].rows).toBeUndefined();
         // A request refused before it ran is not metered.
         expect(
            await metered(() =>
               load("meter", { mode: "merge", objects: [object] }),
            ),
         ).toEqual([]);
      });
   });

   describe("the plan", () => {
      it.each(["merge", "replace"] as const)(
         "plans every %s statement as hash joins, never a nested loop, and a group pass reads only its own columns",
         async (mode) => {
            const table = `plan_${mode}`;
            await merge(table, [
               await parquet(
                  "SELECT i AS id, 'v' || i AS v, 'w' || i AS w FROM range(1, 5001) t(i)",
               ),
            ]);
            const target = `"${CATALOG}"."s"."${table}"`;
            await sql(
               writer,
               "CREATE OR REPLACE TEMP TABLE \"__publisher_stage\" AS SELECT i AS id, 'x' || i AS v, 'y' || i AS w, 0 AS __publisher_pos, 0 AS __publisher_row FROM range(1, 100) t(i)",
            );
            await sql(writer, 'DROP TABLE IF EXISTS "__publisher_changes"');
            const column = (name: string) => ({
               name,
               type: "VARCHAR",
               inStage: true,
               inTable: true,
            });
            const statements = mergeStatements({
               target,
               mode,
               keys: ["id"],
               columns: [column("v"), column("w")],
               groups: [[column("v")], [column("w")]],
            });
            const plan = async (statement: string) =>
               (await sql(writer, `EXPLAIN ${statement}`))
                  .map((r) => String(r.explain_value))
                  .join("\n");
            const planned: string[] = [];
            // The keys pass, then a pass per group straight into the changes.
            expect(statements.changes).toHaveLength(3);
            for (const statement of statements.changes) {
               planned.push(await plan(statement));
               await sql(writer, statement);
            }
            planned.push(
               await plan(statements.delete),
               await plan(statements.insert),
            );
            for (const text of planned) {
               expect(text).toContain("HASH_JOIN");
               expect(text).not.toContain("NL_JOIN");
               expect(text).not.toContain("CROSS_PRODUCT");
            }
            const [keysPass, vPass, wPass, , insert] = planned;
            // A delim join holds every column of its left side; the delete's is over the table's row ids alone.
            for (const text of [keysPass, vPass, wPass, insert]) {
               expect(text).not.toContain("DELIM_JOIN");
            }
            // A group pass anti joins the changes, hashing their keys, so a key several groups change lands once.
            for (const text of [vPass, wPass]) {
               expect(text).toMatch(/Join Type:\s+(RIGHT_)?ANTI/);
            }
            expect(keysPass).not.toMatch(/\b[vw]\b/);
            expect(vPass).toMatch(/\bv\b/);
            expect(vPass).not.toMatch(/\bw\b/);
            expect(wPass).toMatch(/\bw\b/);
            expect(wPass).not.toMatch(/\bv\b/);
         },
      );
   });

   describe("a session that cannot finish its transaction", () => {
      /** The first rejection of `run`, or undefined when it resolves. */
      const failure = (run: Promise<unknown>) =>
         run.then(
            () => undefined,
            (e: unknown) => e as Error,
         );

      /**
       * Runs the Postgres scenario of the fatal-session fixture in a child
       * process, which DuckDB aborts when a session is not contained, so a
       * regression fails this case alone. `whenOpen` runs once the child
       * reports its transaction open, and the child proceeds after it.
       */
      function fixture(
         scenario: "fatal" | "dead",
         connectionString: string,
         table: string,
         whenOpen?: () => Promise<void>,
      ) {
         return new Promise<{
            status: number | null;
            signal: NodeJS.Signals | null;
            stdout: string;
            stderr: string;
            result?: Record<string, unknown>;
         }>((resolve, reject) => {
            const child = spawn(
               process.execPath,
               [
                  join(
                     __dirname,
                     "../../../src/test_helpers/fatal_session_fixture.ts",
                  ),
                  "postgres",
                  scenario,
                  table,
               ],
               {
                  cwd: join(__dirname, "../../.."),
                  env: {
                     ...process.env,
                     FATAL_FIXTURE_CONNINFO: connectionString,
                  },
               },
            );
            let stdout = "";
            let stderr = "";
            let opened = false;
            const timer = setTimeout(() => {
               child.kill("SIGKILL");
               reject(new Error(`The fixture timed out:\n${stderr}`));
            }, 120_000);
            child.stderr.on("data", (chunk) => (stderr += chunk));
            child.stdout.on("data", (chunk) => {
               stdout += chunk;
               if (!whenOpen || opened || !stdout.includes("OPEN\n")) return;
               opened = true;
               whenOpen().then(
                  () => child.stdin.write("go\n"),
                  (error) => {
                     child.kill("SIGKILL");
                     reject(error);
                  },
               );
            });
            child.on("close", (status, signal) => {
               clearTimeout(timer);
               const line = stdout
                  .split("\n")
                  .find((l) => l.startsWith("RESULT "));
               try {
                  resolve({
                     status,
                     signal,
                     stdout,
                     stderr,
                     result: line && JSON.parse(line.slice("RESULT ".length)),
                  });
               } catch (error) {
                  reject(error);
               }
            });
         });
      }

      /** Terminates every other backend of `database` and waits for each to exit (the signal alone returns before it has); whether each did. */
      async function killBackends(database: string): Promise<boolean[]> {
         const rows = await superuser(
            "SELECT pg_terminate_backend(pid, 5000) AS terminated FROM pg_stat_activity " +
               `WHERE datname = '${database}' AND pid <> pg_backend_pid()`,
            database,
         );
         return rows.map((row) => row.terminated === true);
      }

      /** Asserted outside any transaction body, where a failed expectation would pass as the expected error. */
      function expectKilled(killed: boolean[]) {
         expect(killed.length).toBeGreaterThan(0);
         expect(killed.every(Boolean)).toBe(true);
      }

      /**
       * A catalog on its own database holding `s.dead` (1, 2, 3), dropped after
       * `run`: a case that kills the metadata connections cannot share the suite's.
       */
      async function withDeadCatalog(
         suffix: string,
         run: (catalog: {
            conninfo: string;
            database: string;
            dataPath: string;
            admin: CatalogAdmin;
            rowsAfter: () => Promise<Record<string, unknown>[]>;
         }) => Promise<void>,
      ) {
         const database = `loads_dead${suffix}_${process.pid}`;
         const deadConninfo = `${SUPERUSER} dbname=${database}`;
         const deadPath = join(root, `dead${suffix}-data`);
         await superuser(`DROP DATABASE IF EXISTS ${database} WITH (FORCE)`);
         await superuser(`CREATE DATABASE ${database}`);
         try {
            const deadAdmin = new CatalogAdmin({
               catalogDatabase: deadConninfo,
            });
            await deadAdmin.createCatalog({
               name: CATALOG,
               dataPath: deadPath,
               encrypted: true,
               schemas: ["s"],
            });
            await deadAdmin.loadTable(CATALOG, "s", "dead", {
               mode: "merge",
               key: ["id"],
               objects: [
                  await parquet(
                     "SELECT i AS id, 'v' || i AS v FROM range(1, 4) t(i)",
                     deadPath,
                  ),
               ],
            });
            await run({
               conninfo: deadConninfo,
               database,
               dataPath: deadPath,
               admin: deadAdmin,
               rowsAfter: async () =>
                  sql(
                     (
                        await openSession(
                           `loads_dead${suffix}_read`,
                           "read",
                           CATALOG,
                           deadConninfo,
                        )
                     ).session,
                     `SELECT id::INTEGER AS id FROM ${CATALOG}.s.dead ORDER BY id`,
                  ),
            });
         } finally {
            await superuser(`DROP DATABASE IF EXISTS ${database} WITH (FORCE)`);
         }
      }

      it("fails on a fatal DuckDB error, rolls back through Postgres, and leaves the table to the next merge", async () => {
         const first = await parquet(
            "SELECT i AS id, 'v' || i AS v FROM range(1, 4) t(i)",
         );
         await merge("fatal", [first]);
         expect(await dataFiles("fatal")).toBeGreaterThan(0);
         const run = await fixture("fatal", conninfo, `${CATALOG}.s.fatal`);
         // Exit 134 is the abort of DuckDB 1.5's destructor, which the session contains.
         expect({ status: run.status, stderr: run.stderr }).toMatchObject({
            status: 0,
         });
         expect(
            run.result?.transaction,
            "The second read no longer fails: DuckDB fixed duckdb#24311 (v2.0.0), so this case needs another fatal trigger",
         ).toContain("INTERNAL Error");
         expect(await rowsOf("fatal")).toEqual([
            { id: 1, v: "v1" },
            { id: 2, v: "v2" },
            { id: 3, v: "v3" },
         ]);
         const second = await parquet(
            "SELECT * FROM (VALUES (3, 'changed'), (4, 'v4')) t(id, v)",
         );
         expect(await merge("fatal", [second])).toMatchObject({
            rowsInserted: 1,
            rowsReplaced: 1,
            rowCount: 4,
         });
      });

      it("fails when the catalog's metadata connection dies mid-transaction, and the catalog serves the next operation", async () => {
         await withDeadCatalog("", async (dead) => {
            const { session, dispose } = await openSession(
               "loads_dead",
               "write",
               CATALOG,
               dead.conninfo,
            );
            const table = `${CATALOG}.s.dead`;
            let killed: boolean[] = [];
            const error = await failure(
               inTransaction(session, table, async () => {
                  await session.runSQL(`INSERT INTO ${table} VALUES (99, 'x')`);
                  killed = await killBackends(dead.database);
                  await session.runSQL(
                     `INSERT INTO ${table} VALUES (100, 'y')`,
                  );
               }),
            );
            expectKilled(killed);
            expect(error).toBeInstanceOf(Error);
            await dispose();
            expect(await dead.rowsAfter()).toEqual([
               { id: 1 },
               { id: 2 },
               { id: 3 },
            ]);
            const next = await dead.admin.loadTable(CATALOG, "s", "dead", {
               mode: "merge",
               key: ["id"],
               objects: [
                  await parquet(
                     "SELECT * FROM (VALUES (4, 'v4')) t(id, v)",
                     dead.dataPath,
                  ),
               ],
            });
            expect(next.load).toMatchObject({ rowsInserted: 1 });
         });
      });

      it("disposes a session whose transaction is still open when its metadata connection is dead, without aborting the process", async () => {
         await withDeadCatalog("_open", async (dead) => {
            const run = await fixture(
               "dead",
               dead.conninfo,
               `${CATALOG}.s.dead`,
               async () => expectKilled(await killBackends(dead.database)),
            );
            // Exit 134 is DuckLake's destructor rollback throwing past the disconnect.
            expect({
               status: run.status,
               signal: run.signal,
               stderr: run.stderr,
            }).toMatchObject({ status: 0 });
            expect(run.result).toEqual({ disposed: true });
            expect(await dead.rowsAfter()).toEqual([
               { id: 1 },
               { id: 2 },
               { id: 3 },
            ]);
            const next = await dead.admin.loadTable(CATALOG, "s", "dead", {
               mode: "merge",
               key: ["id"],
               objects: [
                  await parquet(
                     "SELECT * FROM (VALUES (4, 'v4')) t(id, v)",
                     dead.dataPath,
                  ),
               ],
            });
            expect(next.load).toMatchObject({ rowsInserted: 1 });
         });
      });

      /**
       * A DuckLake commit whose reply is lost (DuckLake issue 1985) deletes the
       * files it wrote though Postgres committed. Each case breaks a commit
       * through a proxy in front of the catalog database, and asserts what the
       * table reads and how many snapshots the load added.
       */
      describe("a COMMIT whose reply is lost", () => {
         const pgHost = /host=(\S+)/.exec(SUPERUSER!)?.[1] ?? "127.0.0.1";
         const pgPort = Number(/port=(\d+)/.exec(SUPERUSER!)?.[1] ?? 5432);
         let proxy: FaultProxy;
         /** The admin whose catalog connections, its lock's too, go through the proxy. */
         let proxied: CatalogAdmin;
         let proxiedConninfo: string;
         const BASE = [
            { id: 1, v: "a" },
            { id: 2, v: "b" },
            { id: 3, v: "c" },
         ];
         const ALL = [...BASE, { id: 4, v: "d" }, { id: 5, v: "e" }];

         beforeAll(async () => {
            proxy = await startFaultProxy({ host: pgHost, port: pgPort });
            proxiedConninfo = conninfo.replace(
               /port=\d+/,
               `port=${proxy.port}`,
            );
            proxied = new CatalogAdmin({ catalogDatabase: proxiedConninfo });
         });
         afterAll(async () => {
            await proxy.close();
         });

         const sleep = (ms: number) =>
            new Promise((resolve) => setTimeout(resolve, ms));

         /** Waits for `ready`; the case's own synchronization with a backend. */
         async function until(
            what: string,
            ready: () => boolean | Promise<boolean>,
         ) {
            const deadline = Date.now() + 30_000;
            while (!(await ready())) {
               if (Date.now() > deadline) throw new Error(`Timed out: ${what}`);
               await sleep(50);
            }
         }

         const body = (objects: string[], extra = {}) => ({
            mode: "merge",
            key: ["id"],
            objects,
            ...extra,
         });

         /** The table holding BASE, and the snapshot it stood at. */
         async function seeded(
            table: string,
            catalog = CATALOG,
            base?: string,
         ) {
            const object = await parquet(
               "SELECT * FROM (VALUES (1, 'a'), (2, 'b'), (3, 'c')) t(id, v)",
               base,
            );
            await admin.loadTable(catalog, "s", table, body([object]));
            return Number(
               (
                  await superuser(
                     `select max(snapshot_id)::int as m from ${catalog}.ducklake_snapshot`,
                     DB,
                  )
               )[0].m,
            );
         }

         /** What each snapshot after `above` changed, as kinds: one entry per snapshot. */
         async function changesSince(
            above: number,
            catalog = CATALOG,
            database = DB,
         ) {
            return (
               await superuser(
                  `select changes_made from ${catalog}.ducklake_snapshot_changes where snapshot_id > ${above} order by snapshot_id`,
                  database,
               )
            ).map((row) => String(row.changes_made).replace(/:\d+/g, ""));
         }

         /** A commit that takes `ms` once it reaches the catalog database, which holds a load's backend in doubt. */
         async function slowCommits(ms: number, database = DB) {
            await superuser(
               `CREATE OR REPLACE FUNCTION public.lost_commit_sleep() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_sleep(${ms / 1000}); RETURN NULL; END $$; ` +
                  `DROP TRIGGER IF EXISTS lost_commit_sleep ON ${CATALOG}.ducklake_snapshot; ` +
                  `CREATE CONSTRAINT TRIGGER lost_commit_sleep AFTER INSERT ON ${CATALOG}.ducklake_snapshot DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION public.lost_commit_sleep()`,
               database,
            );
            return () =>
               superuser(
                  `DROP TRIGGER IF EXISTS lost_commit_sleep ON ${CATALOG}.ducklake_snapshot`,
                  database,
               );
         }

         /** The load backends of `database` in a COMMIT, and the lock backends. */
         const committing = async (database = DB) =>
            (
               await superuser(
                  "SELECT application_name AS app FROM pg_stat_activity WHERE application_name LIKE 'publisher-load:%' " +
                     `AND datname = '${database}' AND state = 'active' AND query ILIKE 'commit%'`,
                  database,
               )
            ).map((row) => String(row.app));
         // `connectPgClient` names every client as a lock's, this helper's own among them.
         const lockHolders = async (database = DB) =>
            (
               await superuser(
                  "SELECT pid FROM pg_stat_activity WHERE application_name = 'publisher-load-lock' AND pid <> pg_backend_pid() " +
                     `AND datname = '${database}'`,
                  database,
               )
            ).length;

         /** One load of `table` in a child process, which a case can kill mid-COMMIT; this process runs one load at a time. */
         function loadInChild(
            connection: string,
            table: string,
            request: unknown,
            key?: string,
         ) {
            const child = spawn(
               process.execPath,
               [join(__dirname, "../../../src/test_helpers/load_fixture.ts")],
               {
                  cwd: join(__dirname, "../../.."),
                  env: {
                     ...process.env,
                     LOAD_FIXTURE_CONNINFO: connection,
                     LOAD_FIXTURE_REQUEST: JSON.stringify({
                        catalog: CATALOG,
                        schema: "s",
                        table,
                        body: request,
                        key,
                     }),
                  },
               },
            );
            let stdout = "";
            child.stdout.on("data", (chunk) => (stdout += chunk));
            const closed = new Promise<{
               signal: NodeJS.Signals | null;
               stdout: string;
            }>((resolve) =>
               child.on("close", (_status, signal) =>
                  resolve({ signal, stdout }),
               ),
            );
            return { closed, kill: () => child.kill("SIGKILL") };
         }

         const lost = (error: unknown) => {
            expect(error).toBeInstanceOf(CatalogAdminError);
            const lostFiles = error as CatalogAdminError;
            expect([lostFiles.status, lostFiles.reason]).toEqual([
               424,
               "LOAD_FILES_LOST",
            ]);
            return lostFiles;
         };

         it("a: answers LOAD_FILES_LOST for a commit whose reply was lost, answers it again to a keyed retry and to any load of the table, and a rebuild repairs it", async () => {
            const table = "lc_a";
            const above = await seeded(table);
            const more = await parquet(
               "SELECT * FROM (VALUES (4, 'd'), (5, 'e')) t(id, v)",
            );
            proxy.arm({ action: "lose-reply" });
            const first = lost(
               await failure(
                  proxied.loadTable(CATALOG, "s", table, body([more]), "K1"),
               ),
            );
            // The commit landed, in the one snapshot after the baseline, and its files are gone.
            expect(await changesSince(above)).toEqual(["inserted_into_table"]);
            const committed = await snapshotId();
            expect(first.detail).toEqual({
               id: expect.stringMatching(/^[0-9a-f-]{36}$/),
               snapshotId: committed,
               lastGoodSnapshotId: committed - 1,
            });
            expect(
               (
                  await admin.getLoad(
                     CATALOG,
                     "s",
                     table,
                     String(first.detail!.id),
                  )
               ).snapshotId,
            ).toBe(Number(first.detail!.snapshotId));
            await expect(rowsOf(table)).rejects.toThrow(
               /No such file or directory/,
            );
            const retry = lost(
               await failure(
                  admin.loadTable(CATALOG, "s", table, body([more]), "K1"),
               ),
            );
            expect(retry.detail).toEqual(first.detail);
            const unkeyed = lost(
               await failure(
                  admin.loadTable(CATALOG, "s", table, body([more])),
               ),
            );
            expect(unkeyed.detail).toBeUndefined();
            expect(await changesSince(above)).toEqual(["inserted_into_table"]);
            // The rebuild: DELETE, then load it again from its sources, under a new key.
            await admin.deleteTable(CATALOG, "s", table);
            const base = await parquet(
               "SELECT * FROM (VALUES (1, 'a'), (2, 'b'), (3, 'c')) t(id, v)",
            );
            const rebuilt = await admin.loadTable(
               CATALOG,
               "s",
               table,
               body([base, more]),
               "K2",
            );
            expect(rebuilt).toMatchObject({
               created: true,
               load: { rowsInserted: 5 },
            });
            expect(await rowsOf(table)).toEqual(ALL);
         }, 60_000);

         it("a compaction whose COMMIT reply was lost answers LOAD_FILES_LOST naming the snapshot, as a load does, and a later load of the table answers it too", async () => {
            const table = "lc_compact";
            await seeded(table);
            await admin.loadTable(
               CATALOG,
               "s",
               table,
               body([
                  await parquet(
                     "SELECT * FROM (VALUES (4, 'd'), (5, 'e')) t(id, v)",
                  ),
               ]),
            );
            const above = await snapshotId();
            // The pinned DuckLake leaves a compaction's file when its reply is lost, so the loss DuckLake issue 1985 makes of a load's is made in the window the fence opens.
            const gone = spyOn(proxied, "withTableLock");
            gone.mockImplementation(
               (catalog, schema, name, fn, arrival) =>
                  CatalogAdmin.prototype.withTableLock.call(
                     proxied,
                     catalog,
                     schema,
                     name,
                     (held) => {
                        let fences = 0;
                        return fn({
                           ...held,
                           fence: async () => {
                              if (fences++ === 1) {
                                 for (const row of await superuser(
                                    `select f.path from ${CATALOG}.ducklake_data_file f join ${CATALOG}.ducklake_table t on f.table_id = t.table_id ` +
                                       `where t.table_name = '${table}' and t.end_snapshot is null and f.end_snapshot is null`,
                                    DB,
                                 )) {
                                    rmSync(
                                       join(
                                          dataPath,
                                          "s",
                                          table,
                                          String(row.path),
                                       ),
                                    );
                                 }
                              }
                              return held.fence();
                           },
                        });
                     },
                     arrival,
                  ) as ReturnType<typeof fn>,
            );
            proxy.arm({ action: "lose-reply" });
            let error: CatalogAdminError;
            try {
               error = lost(
                  await failure(
                     proxied.compactTable(CATALOG, "s", table, undefined),
                  ),
               );
            } finally {
               gone.mockRestore();
            }
            // The merge committed, in the one snapshot after the loads.
            expect(await changesSince(above)).toEqual(["merge_adjacent"]);
            const snapshot = await snapshotId();
            expect(error.detail).toEqual({
               snapshotId: snapshot,
               lastGoodSnapshotId: snapshot - 1,
            });
            expect(error.message).toContain(`committed snapshot ${snapshot}`);
            expect(error.message).toContain(
               `exported from snapshot ${snapshot - 1}, the last known good`,
            );
            await expect(rowsOf(table)).rejects.toThrow(
               /No such file or directory/,
            );
            lost(
               await failure(
                  admin.loadTable(
                     CATALOG,
                     "s",
                     table,
                     body([
                        await parquet(
                           "SELECT * FROM (VALUES (6, 'f')) t(id, v)",
                        ),
                     ]),
                  ),
               ),
            );
         }, 60_000);

         it("a compaction whose COMMIT reply was lost, with its files present, stays a plain 500, and a retry compacts nothing more", async () => {
            const table = "lc_compact_kept";
            await seeded(table);
            await admin.loadTable(
               CATALOG,
               "s",
               table,
               body([
                  await parquet(
                     "SELECT * FROM (VALUES (4, 'd'), (5, 'e')) t(id, v)",
                  ),
               ]),
            );
            const above = await snapshotId();
            proxy.arm({ action: "lose-reply" });
            const error = await failure(
               proxied.compactTable(CATALOG, "s", table, undefined),
            );
            expect(error).toBeInstanceOf(Error);
            expect(error).not.toBeInstanceOf(CatalogAdminError);
            expect(await changesSince(above)).toEqual(["merge_adjacent"]);
            expect(await rowsOf(table)).toEqual(ALL);
            expect(
               await admin.compactTable(CATALOG, "s", table, undefined),
            ).toEqual({ filesRewritten: 0, filesMerged: 0, snapshotIds: [] });
         }, 60_000);

         it("b: answers a plain 500 for a COMMIT that never arrived, and leaves the table as it was", async () => {
            const table = "lc_b";
            const above = await seeded(table);
            const more = await parquet(
               "SELECT * FROM (VALUES (4, 'd'), (5, 'e')) t(id, v)",
            );
            proxy.arm({ action: "drop-before" });
            const error = await failure(
               proxied.loadTable(CATALOG, "s", table, body([more])),
            );
            expect(error).toBeInstanceOf(Error);
            expect(error).not.toBeInstanceOf(CatalogAdminError);
            expect(await changesSince(above)).toEqual([]);
            expect(await rowsOf(table)).toEqual(BASE);
         }, 60_000);

         it("c: answers a definitive 500 for a COMMIT held back from the catalog database, which never commits after it", async () => {
            const table = "lc_c";
            const above = await seeded(table);
            const more = await parquet(
               "SELECT * FROM (VALUES (4, 'd'), (5, 'e')) t(id, v)",
            );
            proxy.arm({ action: "drop-after-forward", forwardDelayMs: 1500 });
            const error = await failure(
               proxied.loadTable(CATALOG, "s", table, body([more])),
            );
            expect(error).not.toBeInstanceOf(CatalogAdminError);
            // Past the hold: the held COMMIT would have landed by now had its backend lived.
            await sleep(2500);
            expect(await changesSince(above)).toEqual([]);
            expect(await rowsOf(table)).toEqual(BASE);
         }, 60_000);

         for (const key of [undefined, "dc"]) {
            it(`double commit: one commit, never two, for ${key ? "a keyed" : "an unkeyed"} retry that runs while the first load's COMMIT is still held back`, async () => {
               const table = `lc_dc_${key ?? "unkeyed"}`;
               const above = await seeded(table);
               const more = await parquet(
                  "SELECT * FROM (VALUES (4, 'd'), (5, 'e')) t(id, v)",
               );
               const HOLD_MS = 4000;
               proxy.log.length = 0;
               // The first load runs in a child, whose lock the fault drops, so only the retry's acquire fence can end the backend whose COMMIT is held.
               proxy.arm({
                  action: "drop-after-forward",
                  forwardDelayMs: HOLD_MS,
                  dropAllConnections: true,
               });
               const first = loadInChild(
                  proxiedConninfo,
                  table,
                  body([more]),
                  key,
               );
               await until("the fault", () =>
                  proxy.log.some((l) => l.entry.includes("FIRED")),
               );
               const firedAt = proxy.log.find((l) =>
                  l.entry.includes("FIRED"),
               )!.at;
               await until("the first load's lock to go", async () => {
                  return (await lockHolders()) === 0;
               });
               // The retry's own fence ending the first load's backend is what keeps its held COMMIT from landing.
               const endedAt: number[] = [];
               const logWarn = logger.warn.bind(logger);
               const warn = spyOn(logger, "warn");
               warn.mockImplementation(((message: string, meta?: unknown) => {
                  if (
                     message === "Ended an earlier load's catalog connection" &&
                     (meta as { ended: number }).ended >= 1
                  ) {
                     endedAt.push(Date.now());
                  }
                  return logWarn(message, meta);
               }) as never);
               let retry;
               try {
                  retry = await admin.loadTable(
                     CATALOG,
                     "s",
                     table,
                     body([more]),
                     key,
                  );
               } finally {
                  warn.mockRestore();
               }
               expect(retry).toMatchObject({
                  created: true,
                  load: { rowsInserted: 2 },
               });
               // Ended before the held COMMIT could reach Postgres.
               expect(endedAt).toHaveLength(1);
               expect(endedAt[0]).toBeLessThan(firedAt + HOLD_MS);
               const { stdout } = await first.closed;
               expect(stdout).toMatch(/^FAILED /m);
               await sleep(Math.max(0, firedAt + HOLD_MS + 1500 - Date.now()));
               expect(await rowsOf(table)).toEqual(ALL);
               expect(await changesSince(above)).toEqual([
                  "inserted_into_table",
               ]);
            }, 60_000);
         }

         it("process death mid-COMMIT, then a retry: one commit, the exact rows", async () => {
            const table = "lc_death";
            const above = await seeded(table);
            const more = await parquet(
               "SELECT * FROM (VALUES (4, 'd'), (5, 'e')) t(id, v)",
            );
            const restore = await slowCommits(4000);
            try {
               const writer = loadInChild(conninfo, table, body([more]));
               await until("the writer's COMMIT", async () => {
                  return (await committing()).length > 0;
               });
               writer.kill();
               expect((await writer.closed).signal).toBe("SIGKILL");
               await until("the writer's lock to go", async () => {
                  return (await lockHolders()) === 0;
               });
               const retry = await admin.loadTable(
                  CATALOG,
                  "s",
                  table,
                  body([more]),
               );
               expect(retry).toMatchObject({
                  created: true,
                  load: { rowsInserted: 2 },
               });
               // Past the COMMIT the dead writer had in flight.
               await sleep(4500);
               expect(await rowsOf(table)).toEqual(ALL);
               expect(await changesSince(above)).toEqual([
                  "inserted_into_table",
               ]);
            } finally {
               await restore();
            }
         }, 60_000);

         it("d2: answers a 500 when every connection dropped mid-COMMIT, then answers its keyed retry definitively, with one commit", async () => {
            const table = "lc_d2";
            const above = await seeded(table);
            const more = await parquet(
               "SELECT * FROM (VALUES (4, 'd'), (5, 'e')) t(id, v)",
            );
            const restore = await slowCommits(4000);
            try {
               proxy.log.length = 0;
               proxy.arm({ action: "lose-reply", dropAllConnections: true });
               const first = loadInChild(
                  proxiedConninfo,
                  table,
                  body([more]),
                  "K",
               );
               await until("the fault", () =>
                  proxy.log.some((l) => l.entry.includes("FIRED")),
               );
               await until("the dropped lock to go", async () => {
                  return (await lockHolders()) === 0;
               });
               const retry = await admin.loadTable(
                  CATALOG,
                  "s",
                  table,
                  body([more]),
                  "K",
               );
               expect(retry).toMatchObject({
                  created: true,
                  load: { rowsInserted: 2 },
               });
               const { stdout } = await first.closed;
               expect(stdout).toMatch(/^FAILED /m);
               expect(stdout).not.toContain("LOAD_FILES_LOST");
               await sleep(4500);
               expect(await rowsOf(table)).toEqual(ALL);
               expect(await changesSince(above)).toEqual([
                  "inserted_into_table",
               ]);
            } finally {
               await restore();
            }
         }, 60_000);

         it("answers LOAD_FILES_LOST for a second delete on one data file whose reply was lost", async () => {
            const table = "lc_del";
            await seeded(table);
            const kept = await parquet(
               "SELECT * FROM (VALUES (1, 'a'), (2, 'b')) t(id, v)",
            );
            const replace = (objects: string[]) =>
               body(objects, { mode: "replace", maxDeletedRows: 1 });
            // The first delete commits; the second rewrites its delete file, which keeps the first one's begin_snapshot.
            await admin.loadTable(CATALOG, "s", table, replace([kept]));
            expect(await rowsOf(table)).toEqual(BASE.slice(0, 2));
            const above = await snapshotId();
            const last = await parquet(
               "SELECT * FROM (VALUES (1, 'a')) t(id, v)",
            );
            proxy.arm({ action: "lose-reply" });
            lost(
               await failure(
                  proxied.loadTable(CATALOG, "s", table, replace([last])),
               ),
            );
            expect(await changesSince(above)).toEqual(["deleted_from_table"]);
            await expect(rowsOf(table)).rejects.toThrow(
               /No such file or directory/,
            );
         }, 60_000);

         it("g: answers LOAD_FILES_LOST when an inlining catalog's flush lost its reply", async () => {
            const inlining = join(root, "lc_inl");
            await admin.createCatalog({
               name: "lc_inl",
               dataPath: inlining,
               encrypted: false,
               dataInliningRowLimit: 100,
               schemas: ["s"],
            });
            const above = await seeded("g", "lc_inl", inlining);
            const more = await parquet(
               "SELECT * FROM (VALUES (4, 'd'), (5, 'e')) t(id, v)",
               inlining,
            );
            // The load's own commit goes through; the flush's is the second.
            proxy.arm({ action: "lose-reply", skip: 1 });
            const error = lost(
               await failure(
                  proxied.loadTable("lc_inl", "s", "g", body([more])),
               ),
            );
            expect(error.detail).toEqual({
               id: expect.stringMatching(/^[0-9a-f-]{36}$/),
               snapshotId: above + 1,
               lastGoodSnapshotId: above,
            });
            expect(await changesSince(above, "lc_inl")).toEqual([
               "inlined_insert",
               "inline_flush",
            ]);
            const session = await attached("loads_lc_inl", "read", "lc_inl");
            await expect(
               sql(
                  session,
                  "SELECT id::INTEGER AS id, v FROM lc_inl.s.g ORDER BY id",
               ),
            ).rejects.toThrow(/No such file or directory/);
         }, 60_000);

         it("a flush that failed with its files present stays a 500, and the keyed retry flushes the rows it left inlined", async () => {
            const inlining = join(root, "lc_flush");
            await admin.createCatalog({
               name: "lc_flush",
               dataPath: inlining,
               encrypted: false,
               dataInliningRowLimit: 100,
               schemas: ["s"],
            });
            const above = await seeded("f", "lc_flush", inlining);
            const more = await parquet(
               "SELECT * FROM (VALUES (4, 'd'), (5, 'e')) t(id, v)",
               inlining,
            );
            const original = DuckDBConnection.prototype.runSQL;
            const spy = spyOn(
               DuckDBConnection.prototype,
               "runSQL",
            ).mockImplementation(function (
               this: DuckDBConnection,
               ...args: Parameters<typeof original>
            ) {
               return args[0].startsWith("CALL ducklake_flush_inlined_data")
                  ? Promise.reject(new Error("IO Error: flush failed"))
                  : original.apply(this, args);
            });
            const first = await failure(
               admin.loadTable("lc_flush", "s", "f", body([more]), "K"),
            );
            spy.mockRestore();
            expect(first).toBeInstanceOf(CommittedLoadError);
            expect(first).not.toBeInstanceOf(CatalogAdminError);
            expect(first!.message).toContain("flush failed");
            expect(await changesSince(above, "lc_flush")).toEqual([
               "inlined_insert",
            ]);
            expect(await inlinedRows("lc_flush", "f")).toBe(2);
            const retry = await admin.loadTable(
               "lc_flush",
               "s",
               "f",
               body([more]),
               "K",
            );
            expect(retry.created).toBe(true);
            expect(await inlinedRows("lc_flush", "f")).toBe(0);
            const session = await attached(
               "loads_lc_flush",
               "read",
               "lc_flush",
            );
            expect(
               await sql(
                  session,
                  "SELECT id::INTEGER AS id, v FROM lc_flush.s.f ORDER BY id",
               ),
            ).toEqual(ALL);
         }, 60_000);

         it("two databases with same-named catalogs: a fence in one leaves the other's load running", async () => {
            await withDeadCatalog("_fence", async (other) => {
               const tag = await admin.withTableLock(
                  CATALOG,
                  "s",
                  "dead",
                  async (lock) => lock.tag,
               );
               const restore = await slowCommits(3000, other.database);
               try {
                  const running = loadInChild(
                     other.conninfo,
                     "dead",
                     body([
                        await parquet(
                           "SELECT * FROM (VALUES (4, 'v4')) t(id, v)",
                           other.dataPath,
                        ),
                     ]),
                  );
                  await until("the other database's COMMIT", async () => {
                     return (await committing(other.database)).includes(tag);
                  });
                  // The same table name in this database fences the same tag.
                  const here = await admin.loadTable(
                     CATALOG,
                     "s",
                     "dead",
                     body([
                        await parquet(
                           "SELECT * FROM (VALUES (1, 'a')) t(id, v)",
                        ),
                     ]),
                  );
                  expect(here.created).toBe(true);
                  const { stdout } = await running.closed;
                  expect(stdout).toMatch(/^DONE .*"rowsInserted":1/m);
               } finally {
                  await restore();
               }
               expect(await other.rowsAfter()).toEqual([
                  { id: 1 },
                  { id: 2 },
                  { id: 3 },
                  { id: 4 },
               ]);
               expect(await rowsOf("dead")).toEqual([{ id: 1, v: "a" }]);
            });
         }, 60_000);
      });
   });

   describe("the compare passes", () => {
      const destination = {
         name: CATALOG,
         type: "ducklake",
         ducklakeConnection: {
            catalog: {
               postgresConnection: { connectionString: conninfo },
               metadataSchema: CATALOG,
            },
         },
      } as components["schemas"]["Connection"];

      /** A load that skips the endpoint's lock and slot, so a test can set the compare budget. */
      const direct = (
         table: string,
         body: {
            mode: "merge" | "replace";
            key?: string[];
            objects: string[];
            maxDeletedRows?: number;
         },
         columnGroupBudget?: number,
      ) =>
         mergeStorageTable({
            destinationName: CATALOG,
            destinationConnection: destination,
            schemaName: "s",
            tableName: table,
            key: [],
            record: { id: table, table: `s.${table}`, requestDigest: "" },
            assertLockHeld: async () => undefined,
            columnGroupBudget,
            ...body,
         }).then((outcome) => outcome.result);

      const passesOf = (seen: string[]) =>
         seen.filter((s) => s.startsWith('INSERT INTO "__publisher_changes"'))
            .length;

      // A budget of one byte puts every compared column in a group of its own.
      describe.each([
         ["one group", undefined, 1],
         ["a group a column", 1, 4],
      ] as const)("%s", (_, budget, passes) => {
         const tag = budget === undefined ? "one" : "each";

         it("merges changes that land in different groups, counting a row changed in two once", async () => {
            const table = `grp_merge_${tag}`;
            await direct(
               table,
               {
                  mode: "merge",
                  key: ["id"],
                  objects: [
                     await parquet(
                        "SELECT i AS id, i AS a, CASE WHEN i = 6 THEN NULL ELSE 'b' || i END AS b, " +
                           "i::DOUBLE / 2 AS c, DATE '2026-01-01' + i::INTEGER AS d FROM range(1, 7) t(i)",
                     ),
                  ],
               },
               budget,
            );
            const object = await parquet(
               "SELECT i AS id, CASE WHEN i IN (2, 5) THEN i + 100 ELSE i END AS a, " +
                  "CASE WHEN i IN (3, 6) THEN NULL ELSE 'b' || i END AS b, " +
                  "CASE WHEN i = 4 THEN 99.5 ELSE i::DOUBLE / 2 END AS c, " +
                  "CASE WHEN i = 5 THEN DATE '2030-01-01' ELSE DATE '2026-01-01' + i::INTEGER END AS d FROM range(1, 9) t(i)",
            );
            const { value, seen } = await recorded(() =>
               direct(
                  table,
                  { mode: "merge", key: ["id"], objects: [object] },
                  budget,
               ),
            );
            expect(value).toMatchObject({
               rowsInserted: 2,
               rowsReplaced: 4,
               rowsUnchanged: 2,
               rowsDeleted: 0,
               rowCount: 8,
               cursorMax: null,
            });
            expect(passesOf(seen)).toBe(passes);
            expect(
               await rowsOf(
                  table,
                  "id::INTEGER AS id, a::INTEGER AS a, b, c, d::VARCHAR AS d",
               ),
            ).toEqual([
               { id: 1, a: 1, b: "b1", c: 0.5, d: "2026-01-02" },
               { id: 2, a: 102, b: "b2", c: 1, d: "2026-01-03" },
               { id: 3, a: 3, b: null, c: 1.5, d: "2026-01-04" },
               { id: 4, a: 4, b: "b4", c: 99.5, d: "2026-01-05" },
               { id: 5, a: 105, b: "b5", c: 2.5, d: "2030-01-01" },
               { id: 6, a: 6, b: null, c: 3, d: "2026-01-07" },
               { id: 7, a: 7, b: "b7", c: 3.5, d: "2026-01-08" },
               { id: 8, a: 8, b: "b8", c: 4, d: "2026-01-09" },
            ]);
         });

         it("heals a key stored twice that a column also changes, compares a column the objects lack as NULL, widens, and adds a column", async () => {
            const table = `grp_shape_${tag}`;
            await direct(
               table,
               {
                  mode: "merge",
                  key: ["id"],
                  objects: [
                     await parquet(
                        "SELECT i AS id, i AS a, 'b' || i AS b, CASE WHEN i = 3 THEN 7.5 END AS c, " +
                           "CASE WHEN i = 4 THEN 'x' END AS d FROM range(1, 6) t(i)",
                     ),
                  ],
               },
               budget,
            );
            await sql(
               writer,
               `INSERT INTO ${CATALOG}.s.${table} VALUES (1, 1, 'b1', NULL, NULL)`,
            );
            const object = await parquet(
               "SELECT i AS id, (CASE WHEN i = 1 THEN 11 ELSE i END)::INTEGER AS a, 'b' || i AS b, " +
                  "CASE WHEN i = 5 THEN 'new' END AS e FROM range(1, 7) t(i)",
            );
            expect(
               await direct(
                  table,
                  {
                     mode: "merge",
                     key: ["id"],
                     maxDeletedRows: 1,
                     objects: [object],
                  },
                  budget,
               ),
            ).toMatchObject({
               rowsInserted: 1,
               rowsReplaced: 4,
               rowsUnchanged: 1,
               rowsDeleted: 1,
               rowCount: 6,
               cursorMax: null,
            });
            expect(
               await rowsOf(
                  table,
                  "id::INTEGER AS id, a::INTEGER AS a, b, c, d, e",
               ),
            ).toEqual([
               { id: 1, a: 11, b: "b1", c: null, d: null, e: null },
               { id: 2, a: 2, b: "b2", c: null, d: null, e: null },
               { id: 3, a: 3, b: "b3", c: null, d: null, e: null },
               { id: 4, a: 4, b: "b4", c: null, d: null, e: null },
               { id: 5, a: 5, b: "b5", c: null, d: null, e: "new" },
               { id: 6, a: 6, b: "b6", c: null, d: null, e: null },
            ]);
         });

         it("replaces by key when the absent keys and the changed columns land in different groups", async () => {
            const table = `grp_replace_${tag}`;
            await direct(
               table,
               {
                  mode: "merge",
                  key: ["id"],
                  objects: [
                     await parquet(
                        "SELECT i AS id, i AS a, 'b' || i AS b, i::DOUBLE AS c FROM range(1, 9) t(i)",
                     ),
                  ],
               },
               budget,
            );
            await sql(
               writer,
               `INSERT INTO ${CATALOG}.s.${table} VALUES (NULL, 0, 'orphan', 0)`,
            );
            const object = await parquet(
               "SELECT i AS id, CASE WHEN i = 2 THEN 200 ELSE i END AS a, 'b' || i AS b, " +
                  "CASE WHEN i = 4 THEN 44.5 ELSE i::DOUBLE END AS c FROM range(1, 10) t(i) WHERE i IN (1, 2, 3, 4, 5, 9)",
            );
            expect(
               await direct(
                  table,
                  {
                     mode: "replace",
                     key: ["id"],
                     maxDeletedRows: 4,
                     objects: [object],
                  },
                  budget,
               ),
            ).toMatchObject({
               rowsInserted: 1,
               rowsReplaced: 2,
               rowsUnchanged: 3,
               rowsDeleted: 4,
               rowCount: 6,
               cursorMax: null,
            });
            expect(
               await rowsOf(table, "id::INTEGER AS id, a::INTEGER AS a, c"),
            ).toEqual([
               { id: 1, a: 1, c: 1 },
               { id: 2, a: 200, c: 2 },
               { id: 3, a: 3, c: 3 },
               { id: 4, a: 4, c: 44.5 },
               { id: 5, a: 5, c: 5 },
               { id: 9, a: 9, c: 9 },
            ]);
         });
      });

      it.each(["merge", "replace"] as const)(
         "builds the %s changes the single wide statement built, whatever the groups",
         async (mode) => {
            const table = `grp_equal_${mode}`;
            await direct(table, {
               mode: "merge",
               key: ["id"],
               objects: [
                  await parquet(
                     "SELECT i AS id, i AS a, CASE WHEN i % 3 = 0 THEN NULL ELSE 'b' || i END AS b, i::DOUBLE AS c " +
                        "FROM range(1, 13) t(i)",
                  ),
               ],
            });
            await sql(
               writer,
               `INSERT INTO ${CATALOG}.s.${table} VALUES (2, 2, 'b2', 2), (3, 3, NULL, 3), (NULL, 0, 'orphan', 0)`,
            );
            // Against the stored rows: 1 and 6 unchanged; 4 (a), 5 and 7 (b), 8 (c) and 9 (a and c) changed; 2 and 3 stored twice; 10 to 12 and the NULL key absent; 13 and 14 new.
            await sql(
               writer,
               'CREATE OR REPLACE TEMP TABLE "__publisher_stage" AS SELECT i AS id, ' +
                  "CASE WHEN i IN (4, 9) THEN i + 100 ELSE i END AS a, " +
                  "CASE WHEN i % 3 = 0 THEN NULL WHEN i IN (5, 7) THEN 'changed' ELSE 'b' || i END AS b, " +
                  "CASE WHEN i IN (8, 9) THEN -1.0 ELSE i::DOUBLE END AS c, " +
                  "0 AS __publisher_pos, 0 AS __publisher_row FROM range(1, 15) t(i) WHERE i < 10 OR i > 12",
            );
            const target = `"${CATALOG}"."s"."${table}"`;
            const replace = mode === "replace";
            const key = replace ? 'coalesce(__s."id", __t."id")' : '__s."id"';
            const touched = [
               replace ? "count(__s.__publisher_pos) = 0" : undefined,
               "count(__t.__publisher_present) <> 1",
               'bool_or(__t."a" IS DISTINCT FROM __s."a" OR __t."b" IS DISTINCT FROM __s."b" OR __t."c" IS DISTINCT FROM __s."c")',
            ]
               .filter(Boolean)
               .join(" OR ");
            await sql(writer, 'DROP TABLE IF EXISTS "__reference"');
            await sql(
               writer,
               `CREATE TEMP TABLE "__reference" AS SELECT ${key} AS "id", ` +
                  (replace
                     ? "CASE WHEN count(__s.__publisher_pos) = 0 THEN 'deleted' WHEN count(__t.__publisher_present) = 0 THEN 'new' ELSE 'changed' END"
                     : "CASE WHEN count(__t.__publisher_present) = 0 THEN 'new' ELSE 'changed' END") +
                  " AS __publisher_status, count(__t.__publisher_present) AS __publisher_stored " +
                  `FROM "__publisher_stage" AS __s ${replace ? "FULL" : "LEFT"} JOIN (SELECT *, TRUE AS __publisher_present FROM ${target}) AS __t ` +
                  `ON __s."id" = __t."id" GROUP BY ${key} HAVING ${touched}`,
            );
            const kinds = (
               await sql(
                  writer,
                  'SELECT __publisher_status AS status, __publisher_stored AS stored, count(*) AS n FROM "__reference" GROUP BY ALL ORDER BY ALL',
               )
            ).map((r) => [r.status, Number(r.stored), Number(r.n)]);
            expect(kinds).toEqual([
               ["changed", 1, 5],
               ["changed", 2, 2],
               ...(replace ? [["deleted", 1, 4]] : []),
               ["new", 0, 2],
            ]);
            const column = (name: string) => ({
               name,
               type: "VARCHAR",
               inStage: true,
               inTable: true,
            });
            const [a, b, c] = ["a", "b", "c"].map(column);
            for (const groups of [
               [[a, b, c]],
               [[a], [b], [c]],
               [[b, c], [a]],
            ]) {
               await sql(writer, 'DROP TABLE IF EXISTS "__publisher_changes"');
               for (const statement of mergeStatements({
                  target,
                  mode,
                  keys: ["id"],
                  columns: [a, b, c],
                  groups,
               }).changes) {
                  await sql(writer, statement);
               }
               for (const [left, right] of [
                  ['"__publisher_changes"', '"__reference"'],
                  ['"__reference"', '"__publisher_changes"'],
               ]) {
                  expect(
                     await sql(
                        writer,
                        `SELECT count(*)::INTEGER AS n FROM (SELECT * FROM ${left} EXCEPT SELECT * FROM ${right})`,
                     ),
                  ).toEqual([{ n: 0 }]);
               }
               expect(
                  await sql(
                     writer,
                     'SELECT count(*)::INTEGER AS n FROM "__publisher_changes"',
                  ),
               ).toEqual([
                  { n: kinds.reduce((sum, k) => sum + Number(k[2]), 0) },
               ]);
            }
         },
      );

      it("sizes the groups by the smaller of the stage and the table, the side a hash join builds on", async () => {
         const table = "grp_smaller_side";
         await direct(table, {
            mode: "merge",
            key: ["id"],
            objects: [
               await parquet(
                  "SELECT i AS id, i + 100 AS a, 2 AS b, 3 AS c FROM range(1, 2) t(i)",
               ),
            ],
         });
         // Over budget at the stage's 2000 rows, within it at the table's one.
         const { value, seen } = await recorded(async () =>
            direct(
               table,
               {
                  mode: "merge",
                  key: ["id"],
                  objects: [
                     await parquet(
                        "SELECT i AS id, i AS a, 2 AS b, 3 AS c FROM range(1, 2001) t(i)",
                     ),
                  ],
               },
               10_000,
            ),
         );
         expect(value).toMatchObject({ rowsInserted: 1999, rowsReplaced: 1 });
         expect(passesOf(seen)).toBe(1);
      });

      it("keyless: always compares the bags, and guards the rows that leave", async () => {
         const replace = async (
            rows: number,
            maxDeletedRows: number,
            edit = false,
         ) =>
            load("kl_shortcut", {
               mode: "replace",
               maxDeletedRows,
               objects: [
                  await parquet(
                     `SELECT i AS id, CASE WHEN i = 3 AND ${edit} THEN 'edited' ELSE 'v' || i END AS v FROM range(1, ${rows + 1}) t(i)`,
                  ),
               ],
            });
         const compares = (seen: string[]) =>
            seen.filter((s) => s.includes("__publisher_side")).length;
         await merge("kl_shortcut", [
            await parquet(
               "SELECT i AS id, 'v' || i AS v FROM range(1, 6) t(i)",
            ),
         ]);
         const snapshot = await snapshotId();
         const same = await recorded(() => replace(5, 0));
         expect(same.value.rowsUnchanged).toBe(5);
         expect(compares(same.seen)).toBe(1);
         expect(await snapshotId()).toBe(snapshot);
         const edited = await recorded(() => replace(5, 1, true));
         expect([
            edited.value.rowsInserted,
            edited.value.rowsDeleted,
            edited.value.rowsUnchanged,
            edited.value.rowsReplaced,
            compares(edited.seen),
         ]).toEqual([1, 1, 4, 0, 1]);
         const grown = await recorded(() => replace(7, 1));
         expect(grown.value).toMatchObject({
            rowsInserted: 3,
            rowsReplaced: 0,
            rowsUnchanged: 4,
            rowsDeleted: 1,
            rowCount: 7,
         });
         expect(compares(grown.seen)).toBe(1);
         const shrunk = await recorded(() => replace(2, 6));
         expect(shrunk.value).toMatchObject({
            rowsInserted: 0,
            rowsReplaced: 0,
            rowsUnchanged: 2,
            rowsDeleted: 5,
            rowCount: 2,
         });
         expect(compares(shrunk.seen)).toBe(1);
         const refused = await recorded(() => refusal(replace(1, 0)));
         expect(refused.value.reason).toBe("LOAD_DELETE_LIMIT_EXCEEDED");
         expect(refused.value.detail).toEqual({
            wouldDelete: 1,
            rowsBefore: 2,
            maxDeletedRows: 0,
         });
         expect(compares(refused.seen)).toBe(1);
         expect(await rowsOf("kl_shortcut")).toEqual([
            { id: 1, v: "v1" },
            { id: 2, v: "v2" },
         ]);
      });

      describe("a keyless replace", () => {
         const compares = (seen: string[]) =>
            seen.filter((s) => s.includes("__publisher_side"));
         const attempt = async (
            table: string,
            select: string,
            budget?: number,
            maxDeletedRows = 100_000,
         ) =>
            direct(
               table,
               {
                  mode: "replace",
                  maxDeletedRows,
                  objects: [await parquet(select)],
               },
               budget,
            );
         const keyless = (...args: Parameters<typeof attempt>) =>
            recorded(() => attempt(...args));

         it("compares in as many passes as its bytes need, and counts what one pass counts", async () => {
            const seed =
               "SELECT i AS id, 'v' || i AS v FROM range(1, 201) t(i) UNION ALL SELECT 1, 'v1'";
            const next =
               "SELECT i AS id, CASE WHEN i % 10 = 0 THEN 'edited' ELSE 'v' || i END AS v FROM range(1, 221) t(i)";
            const counts = {
               rowsInserted: 40,
               rowsReplaced: 0,
               rowsUnchanged: 180,
               rowsDeleted: 21,
               rowCount: 220,
            };
            await keyless("kp_one", seed);
            await keyless("kp_many", seed);
            const one = await keyless("kp_one", next);
            expect(one.value).toMatchObject(counts);
            expect(compares(one.seen)).toHaveLength(1);
            expect(compares(one.seen)[0]).not.toContain("hash(");
            const many = await keyless("kp_many", next, 64);
            expect(many.value).toEqual(one.value);
            expect(compares(many.seen).length).toBeGreaterThan(1);
            for (const pass of compares(many.seen)) {
               expect(pass).toContain("hash(");
            }
            expect(await rowsOf("kp_many")).toEqual(await rowsOf("kp_one"));
         });

         it("counts exactly across passes when the stage and the table type a column differently, whatever its NaN and -0.0", async () => {
            const row = (stage: boolean, from: number, to: number) => {
               const zero = stage ? "'-0.0'::DOUBLE" : "0.0::DOUBLE";
               const nan = stage ? "'nan'::DOUBLE" : "-('nan'::DOUBLE)";
               const d = stage ? "DECIMAL(6,1)" : "DECIMAL(9,2)";
               const f = stage ? "FLOAT" : "DOUBLE";
               // The load widens a scalar column, not a list: both sides type it alike.
               const l = "INT[]";
               return (
                  `SELECT (i % 1000)::${d} AS d, CASE WHEN i % 7 = 0 THEN NULL ELSE (i % 13)::${f} END AS f, ` +
                  `[i % 5, NULL]::${l} AS l, {'a': CASE WHEN i % 11 = 0 THEN ${zero} ELSE (i % 3)::DOUBLE END, 'b': 'x' || (i % 17)} AS s, ` +
                  `CASE WHEN i % 19 = 0 THEN ${nan} ELSE (i % 23)::DOUBLE END AS n FROM range(${from}, ${to}) t(i)`
               );
            };
            for (const table of ["mixed_one", "mixed_many"]) {
               await sql(
                  writer,
                  `CREATE TABLE ${CATALOG}.s.${table} AS ${row(false, 300, 2300)}`,
               );
            }
            const stage = row(true, 0, 2000);
            const one = await keyless("mixed_one", stage);
            const many = await keyless("mixed_many", stage, 50_000);
            expect(compares(one.seen)).toHaveLength(1);
            expect(compares(many.seen).length).toBeGreaterThan(1);
            expect(many.value).toEqual(one.value);
            // Rows 300..1999 are on both sides; -0.0 equals 0.0 and NaN equals NaN, as an EXCEPT ALL of the two bags counts them.
            expect(one.value).toMatchObject({
               rowsInserted: 300,
               rowsReplaced: 0,
               rowsUnchanged: 1700,
               rowsDeleted: 300,
               rowCount: 2000,
            });
         });

         it("deletes everything for an empty stage and inserts everything into an empty table, with no compare", async () => {
            await keyless(
               "kp_empty",
               "SELECT i AS id, 'v' AS v FROM range(1, 6) t(i)",
            );
            const before = await snapshotId();
            const refused = await recorded(() =>
               attempt(
                  "kp_empty",
                  "SELECT 1 AS id, 'x' AS v WHERE false",
                  undefined,
                  4,
               ).catch((e: unknown) => e),
            );
            const error = refused.value as LoadRefusalError;
            expect(error.reason).toBe("LOAD_DELETE_LIMIT_EXCEEDED");
            expect(error.detail).toEqual({
               wouldDelete: 5,
               rowsBefore: 5,
               maxDeletedRows: 4,
            });
            expect(compares(refused.seen)).toHaveLength(0);
            expect(await snapshotId()).toBe(before);
            const emptied = await keyless(
               "kp_empty",
               "SELECT 1 AS id, 'x' AS v WHERE false",
               undefined,
               5,
            );
            expect(emptied.value).toMatchObject({
               rowsInserted: 0,
               rowsReplaced: 0,
               rowsUnchanged: 0,
               rowsDeleted: 5,
               rowCount: 0,
            });
            expect(compares(emptied.seen)).toHaveLength(0);
            const filled = await keyless(
               "kp_empty",
               "SELECT i AS id, 'v' AS v FROM range(1, 4) t(i)",
               undefined,
               0,
            );
            expect(filled.value).toMatchObject({
               rowsInserted: 3,
               rowsReplaced: 0,
               rowsUnchanged: 0,
               rowsDeleted: 0,
               rowCount: 3,
            });
            expect(compares(filled.seen)).toHaveLength(0);
         });
      });

      it("answers an out-of-memory in the flush after the commit as a 500, not as a load that wrote nothing", async () => {
         const original = DuckDBConnection.prototype.runSQL;
         const spy = spyOn(
            DuckDBConnection.prototype,
            "runSQL",
         ).mockImplementation(function (
            this: DuckDBConnection,
            ...args: Parameters<typeof original>
         ) {
            return args[0].startsWith("CALL ducklake_flush_inlined_data")
               ? Promise.reject(
                    new Error(
                       "Out of Memory Error: failed to pin block of size 256.0 KiB",
                    ),
                 )
               : original.apply(this, args);
         });
         const error = await merge("oom_flush", [
            await parquet("SELECT 1 AS id, 'a' AS v"),
         ]).then(
            () => undefined,
            (e) => e,
         );
         spy.mockRestore();
         expect(error).toBeInstanceOf(CommittedLoadError);
         expect(error).not.toBeInstanceOf(CatalogAdminError);
         expect(error.message).toContain("failed to pin block");
         expect(await rowsOf("oom_flush")).toEqual([{ id: 1, v: "a" }]);
      });

      it("does not call a flush failure after a load that changed nothing a failure after its commit, and still fails it", async () => {
         const object = await parquet("SELECT 1 AS id, 'a' AS v");
         await merge("noop_flush", [object]);
         const original = DuckDBConnection.prototype.runSQL;
         const spy = spyOn(
            DuckDBConnection.prototype,
            "runSQL",
         ).mockImplementation(function (
            this: DuckDBConnection,
            ...args: Parameters<typeof original>
         ) {
            return args[0].startsWith("CALL ducklake_flush_inlined_data")
               ? Promise.reject(new Error("IO Error: flush failed"))
               : original.apply(this, args);
         });
         const snapshot = await snapshotId();
         const error = await merge("noop_flush", [object]).then(
            () => undefined,
            (e) => e,
         );
         spy.mockRestore();
         expect(error).toBeInstanceOf(Error);
         expect(error).not.toBeInstanceOf(CommittedLoadError);
         expect(error).not.toBeInstanceOf(CatalogAdminError);
         expect(error.message).toContain("flush failed");
         expect(await snapshotId()).toBe(snapshot);
      });

      it("carries the snapshot a load that changed nothing read, as the floor of the check of its flush", async () => {
         const object = await parquet("SELECT 1 AS id, 'a' AS v");
         await merge("noop_floor", [object]);
         const original = DuckDBConnection.prototype.runSQL;
         const spy = spyOn(
            DuckDBConnection.prototype,
            "runSQL",
         ).mockImplementation(function (
            this: DuckDBConnection,
            ...args: Parameters<typeof original>
         ) {
            return args[0].startsWith("CALL ducklake_flush_inlined_data")
               ? Promise.reject(new Error("IO Error: flush failed"))
               : original.apply(this, args);
         });
         const read = await snapshotId();
         const error = await direct("noop_floor", {
            mode: "merge",
            key: ["id"],
            objects: [object],
         }).then(
            () => undefined,
            (e) => e,
         );
         spy.mockRestore();
         expect(error).toBeInstanceOf(FlushOutcomeUnknownError);
         expect(error.outcome.committedAfter).toBeUndefined();
         expect(error.fromSnapshot).toBe(read);
      });

      it("answers an out-of-memory in the flush after a load that changed nothing as a 500, not a 422 whose advice is for the load", async () => {
         const object = await parquet("SELECT 1 AS id, 'a' AS v");
         await merge("noop_oom_flush", [object]);
         const original = DuckDBConnection.prototype.runSQL;
         const spy = spyOn(
            DuckDBConnection.prototype,
            "runSQL",
         ).mockImplementation(function (
            this: DuckDBConnection,
            ...args: Parameters<typeof original>
         ) {
            return args[0].startsWith("CALL ducklake_flush_inlined_data")
               ? Promise.reject(
                    new Error(
                       "Out of Memory Error: failed to pin block of size 256.0 KiB",
                    ),
                 )
               : original.apply(this, args);
         });
         const error = await merge("noop_oom_flush", [object]).then(
            () => undefined,
            (e) => e,
         );
         spy.mockRestore();
         expect(error).toBeInstanceOf(Error);
         expect(error).not.toBeInstanceOf(CatalogAdminError);
         expect(error.message).toContain("failed to pin block");
      });

      it("answers a load that runs out of memory or spill with a 422 LOAD_TOO_LARGE, and writes nothing", async () => {
         await merge("oom", [
            await parquet(
               "SELECT i AS id, 'v' || i AS v FROM range(1, 4) t(i)",
            ),
         ]);
         const changed = await parquet("SELECT 1 AS id, 'changed' AS v");
         const original = DuckDBConnection.prototype.runSQL;
         const spy = spyOn(
            DuckDBConnection.prototype,
            "runSQL",
         ).mockImplementation(function (
            this: DuckDBConnection,
            ...args: Parameters<typeof original>
         ) {
            return args[0].startsWith('INSERT INTO "__publisher_changes"')
               ? Promise.reject(
                    new Error(
                       "Out of Memory Error: failed to offload data block of size 256.0 KiB (5.9 GiB/6.0 GiB used).",
                    ),
                 )
               : original.apply(this, args);
         });
         const snapshot = await snapshotId();
         const failed = await refusal(
            merge("oom", [changed]).finally(() => spy.mockRestore()),
         );
         expect([failed.status, failed.reason]).toEqual([
            422,
            "LOAD_TOO_LARGE",
         ]);
         expect(failed.message).toContain("failed to offload");
         expect(await snapshotId()).toBe(snapshot);
         expect(await rowsOf("oom")).toHaveLength(3);
      });
   });

   describe("compaction", () => {
      const compact = (table: string, over: CatalogAdmin = admin) =>
         over.compactTable(CATALOG, "s", table, undefined);
      const summary = async (table: string) =>
         (await admin.listTables(CATALOG, "s")).find((t) => t.name === table)!;
      const deleteFiles = async (table: string) =>
         Number(
            (
               await superuser(
                  `select count(*)::int as n from ${CATALOG}.ducklake_delete_file f join ${CATALOG}.ducklake_table t ` +
                     `on f.table_id = t.table_id where t.table_name = '${table}' and t.end_snapshot is null and f.end_snapshot is null ` +
                     `and f.data_file_id in (select data_file_id from ${CATALOG}.ducklake_data_file where end_snapshot is null)`,
                  DB,
               )
            )[0].n,
         );

      /** Six loads of 1000 new keys, then one replacing 990 of the first file's rows (past the rewrite threshold) and one replacing 10 of another's (under it). */
      async function pileUp(table: string) {
         for (let i = 0; i < 6; i++) {
            await merge(table, [
               await parquet(
                  `SELECT ${i * 1000} + i AS id, 'a' AS v FROM range(1000) t(i)`,
               ),
            ]);
         }
         await merge(table, [
            await parquet("SELECT i AS id, 'b' AS v FROM range(990) t(i)"),
         ]);
         await merge(table, [
            await parquet(
               "SELECT 2000 + i AS id, 'c' AS v FROM range(10) t(i)",
            ),
         ]);
      }

      it("lists a table's file counts, which a compaction reduces without changing a row", async () => {
         await pileUp("cp_counts");
         const rowsBefore = await rowsOf("cp_counts");
         const before = await summary("cp_counts");
         expect([before.fileCount, before.deleteFileCount]).toEqual([
            await dataFiles("cp_counts"),
            await deleteFiles("cp_counts"),
         ]);
         expect(before.deleteFileCount).toBe(2);
         expect(before.fileCount).toBeGreaterThan(2);

         const done = await compact("cp_counts");

         const after = await summary("cp_counts");
         expect(done.filesRewritten).toBe(1);
         expect(done.filesMerged).toBeGreaterThan(1);
         // The rewrite and the merge each commit one snapshot, which the catalog lists oldest first under the plain message.
         const compactions = (await admin.listSnapshots(CATALOG, 1000))
            .filter((s) => s.commitMessage === "compact s.cp_counts")
            .map((s) => s.id)
            .reverse();
         expect(compactions).toHaveLength(2);
         expect(done.snapshotIds).toEqual(compactions);
         expect([after.fileCount, after.deleteFileCount]).toEqual([
            await dataFiles("cp_counts"),
            await deleteFiles("cp_counts"),
         ]);
         // The rewrite absorbed one delete file; the merge swapped what it processed for one file.
         expect(after.deleteFileCount).toBe(1);
         expect(before.fileCount - after.fileCount).toBe(done.filesMerged - 1);
         expect(await rowsOf("cp_counts")).toEqual(rowsBefore);
         expect(rowsBefore).toHaveLength(6000);
         // The catalog-wide listing carries the same counts.
         expect(
            (await admin.listTables(CATALOG)).find(
               (t) => t.schema === "s" && t.name === "cp_counts",
            ),
         ).toMatchObject({
            fileCount: after.fileCount,
            deleteFileCount: after.deleteFileCount,
         });
         // Nothing is left for the next one.
         const snapshot = await snapshotId();
         expect(await compact("cp_counts")).toEqual({
            filesRewritten: 0,
            filesMerged: 0,
            snapshotIds: [],
         });
         expect(await snapshotId()).toBe(snapshot);
      }, 60_000);

      it("commits as publisher-admin with the plain message, and is never listed as a load", async () => {
         await pileUp("cp_listed");
         const loads = async () =>
            (await admin.listLoads(CATALOG, "s", "cp_listed", 100)).items;
         const before = await loads();
         await compact("cp_listed");
         const [last] = await admin.listSnapshots(CATALOG, 1);
         expect([last.author, last.commitMessage]).toEqual([
            "publisher-admin",
            "compact s.cp_listed",
         ]);
         expect(await loads()).toEqual(before);
         expect(before).toHaveLength(8);
         await expect(
            admin.getLoad(CATALOG, "s", "cp_listed", "not-a-load"),
         ).rejects.toMatchObject({ reason: "LOAD_NOT_FOUND" });
      }, 60_000);

      it("answers a keyed resend of a load whose files a compaction merged away: a replay while the compaction's files stand, and 424 naming the compaction when they are gone", async () => {
         const table = "cp_replay";
         const sent = {
            mode: "merge",
            key: ["id"],
            objects: [
               await parquet("SELECT i AS id, 'a' AS v FROM range(1000) t(i)"),
            ],
         };
         const first = await admin.loadTable(CATALOG, "s", table, sent, "cp-k");
         for (const from of [1000, 2000]) {
            await merge(table, [
               await parquet(
                  `SELECT ${from} + i AS id, 'b' AS v FROM range(1000) t(i)`,
               ),
            ]);
         }
         expect((await compact(table)).filesMerged).toBeGreaterThan(1);
         const compaction = await snapshotId();
         const files = await superuser(
            `select f.path from ${CATALOG}.ducklake_data_file f join ${CATALOG}.ducklake_table t on f.table_id = t.table_id ` +
               `where t.table_name = '${table}' and t.end_snapshot is null and f.end_snapshot is null`,
            DB,
         );
         expect(files).toHaveLength(1);

         const replayed = await admin.loadTable(
            CATALOG,
            "s",
            table,
            sent,
            "cp-k",
         );
         expect((replayed as { load: Load }).load.id).toBe(
            (first as { load: Load }).load.id,
         );

         rmSync(join(dataPath, "s", table, String(files[0].path)));
         const lost = await refusal(
            admin.loadTable(CATALOG, "s", table, sent, "cp-k"),
         );
         expect([lost.status, lost.reason]).toEqual([424, "LOAD_FILES_LOST"]);
         expect(lost.detail).toEqual({
            snapshotId: compaction,
            lastGoodSnapshotId: compaction - 1,
         });
         expect(lost.message).toContain(
            `a compaction committed snapshot ${compaction}`,
         );
      }, 60_000);

      it("answers 404 for a table, a schema or a catalog that is not there, writing nothing", async () => {
         const snapshot = await snapshotId();
         expect(
            await refusal(compact("cp_nowhere")).then((e) => [
               e.status,
               e.reason,
            ]),
         ).toEqual([404, "TABLE_NOT_FOUND"]);
         expect(
            await refusal(
               admin.compactTable(CATALOG, "nowhere", "t", undefined),
            ).then((e) => [e.status, e.reason]),
         ).toEqual([404, "SCHEMA_NOT_FOUND"]);
         expect(
            await refusal(
               admin.compactTable("nowhere", "s", "t", undefined),
            ).then((e) => [e.status, e.reason]),
         ).toEqual([404, "CATALOG_NOT_FOUND"]);
         expect(await snapshotId()).toBe(snapshot);
      });

      it("waits for a load slot, and answers 503 LOAD_BUSY slot when none frees", async () => {
         await merge("cp_slot", [await parquet("SELECT 1 AS id, 'v' AS v")]);
         const held = (await admin.slots.acquire())!;
         try {
            const busy = await refusal(compact("cp_slot"));
            expect([busy.status, busy.reason, busy.detail]).toEqual([
               503,
               "LOAD_BUSY",
               { cause: "slot" },
            ]);
         } finally {
            held.release();
         }
         expect(await compact("cp_slot")).toEqual({
            filesRewritten: 0,
            filesMerged: 0,
            snapshotIds: [],
         });
      });
   });

   describe("a define (PUT … columnsFrom)", () => {
      const define = (
         table: string,
         objects: string[],
         key: string[] = ["id"],
      ) =>
         admin.putTable(
            CATALOG,
            "s",
            table,
            { columnsFrom: { objects, key } },
            true,
         );

      const columnsOf = async (table: string) =>
         (await admin.getTable(CATALOG, "s", table)).columns.map(
            (c) => `${c.name} ${c.type}`,
         );

      /** The latest snapshot that carries a record (a flush after a copy writes one that does not). */
      async function latestRecord() {
         const [row] = await superuser(
            `select author, commit_message, commit_extra_info from ${CATALOG}.ducklake_snapshot_changes where commit_extra_info is not null order by snapshot_id desc limit 1`,
            DB,
         );
         return row;
      }

      it("answers 201 with the table empty and readable, takes a load into it, and refuses a second define as 412 in any case", async () => {
         const a = await parquet(
            "SELECT i AS id, 'v' || i AS v FROM range(1, 4) t(i)",
         );
         const { table, created } = await define("dfn", [a]);
         expect(created).toBe(true);
         expect(table.columns.map((c) => `${c.name} ${c.type}`)).toEqual([
            "id BIGINT",
            "v VARCHAR",
         ]);
         expect(table.rowCount).toBe(0);
         expect(await latestRecord()).toMatchObject({
            author: "publisher-admin",
            commit_extra_info: '{"publisherTable":1,"kind":"define"}',
         });
         expect(await rowsOf("dfn")).toEqual([]);
         expect(await merge("dfn", [a])).toMatchObject({
            rowsInserted: 3,
            rowCount: 3,
         });
         expect(await rowsOf("dfn")).toHaveLength(3);
         for (const name of ["dfn", "DFN"]) {
            const again = await refusal(define(name, [a]));
            expect([again.status, again.reason]).toEqual([412, "TABLE_EXISTS"]);
         }
      });

      it("is no contract until a load writes it: a first load that fails does not pin its layout, and a corrected file with a changed type loads", async () => {
         const first = await parquet(
            "SELECT i AS id, i AS price FROM range(1, 4) t(i)",
         );
         await define("pin", [first]);
         const nullKey = await parquet(
            "SELECT * FROM (VALUES (NULL::BIGINT, 5::BIGINT), (2::BIGINT, 6::BIGINT)) t(id, price)",
         );
         const failed = await refusal(merge("pin", [nullKey]));
         expect([
            failed.status,
            failed.reason,
            failed.detail?.violation,
         ]).toEqual([422, "LOAD_COLUMN_MISMATCH", "null_key"]);
         const corrected = await parquet(
            "SELECT i AS id, 'p' || i AS price FROM range(1, 4) t(i)",
         );
         expect(await merge("pin", [corrected])).toMatchObject({
            rowsInserted: 3,
            rowCount: 3,
         });
         expect(await columnsOf("pin")).toEqual(["id BIGINT", "price VARCHAR"]);
      });

      it("leaves a table DDL made, and one a load emptied, to the contract they have", async () => {
         const typed = await parquet(
            "SELECT i AS id, 'p' || i AS price FROM range(1, 4) t(i)",
         );
         await sql(
            writer,
            `CREATE TABLE ${CATALOG}.s.ddl_empty (id BIGINT, price BIGINT)`,
         );
         const ddl = await refusal(merge("ddl_empty", [typed]));
         expect([ddl.status, ddl.detail?.violation]).toEqual([
            422,
            "type_change",
         ]);

         const numbers = await parquet(
            "SELECT i AS id, i AS price FROM range(1, 4) t(i)",
         );
         await merge("emptied", [numbers]);
         await load("emptied", {
            mode: "replace",
            key: ["id"],
            objects: [
               await parquet(
                  "SELECT 1::BIGINT AS id, 1::BIGINT AS price WHERE false",
               ),
            ],
            maxDeletedRows: 3,
         });
         expect(await rowsOf("emptied", "id::INTEGER AS id")).toEqual([]);
         const emptied = await refusal(merge("emptied", [typed]));
         expect([emptied.status, emptied.detail?.violation]).toEqual([
            422,
            "type_change",
         ]);
      });

      it("takes only the table's lock: busy while a load holds it, and not blocked by the load slot", async () => {
         const a = await parquet("SELECT 1::BIGINT AS id");
         await admin.withTableLock(CATALOG, "s", "busy", async () => {
            const error = await refusal(define("busy", [a]));
            expect([error.status, error.reason]).toEqual([503, "LOAD_BUSY"]);
         });
         const held = (await admin.slots.acquire())!;
         try {
            expect((await define("busy", [a])).created).toBe(true);
         } finally {
            held.release();
         }
      });

      it("refuses a missing schema, a reserved one, and the objects a load refuses", async () => {
         const a = await parquet("SELECT 1::BIGINT AS id");
         const put = (schema: string, objects: string[]) =>
            refusal(
               admin.putTable(
                  CATALOG,
                  schema,
                  "x",
                  { columnsFrom: { objects } },
                  true,
               ),
            );
         expect((await put("nope", [a])).reason).toBe("SCHEMA_NOT_FOUND");
         expect((await put("main", [a])).reason).toBe("SCHEMA_RESERVED");
         const outside = await put("s", [join(root, "elsewhere.parquet")]);
         expect([outside.status, outside.reason]).toEqual([
            400,
            "OBJECT_OUTSIDE_DATA_PATH",
         ]);
         const missing = await put("s", [
            join(dataPath, "staging", "absent.parquet"),
         ]);
         expect([missing.status, missing.reason]).toEqual([
            422,
            "OBJECT_UNREADABLE",
         ]);
         expect(
            (await admin.listTables(CATALOG, "s")).map((t) => t.name),
         ).not.toContain("x");
      });

      it("answers a define that lost the race to another as a conflict, in either of DuckLake's words", async () => {
         const a = await parquet("SELECT 1::BIGINT AS id");
         const params = {
            destinationName: CATALOG,
            destinationConnection: {
               name: CATALOG,
               type: "ducklake",
               ducklakeConnection: {
                  catalog: {
                     postgresConnection: { connectionString: conninfo },
                     metadataSchema: CATALOG,
                  },
               },
            } as components["schemas"]["Connection"],
            schemaName: "s",
            tableName: "defined_twice",
            key: ["id"],
            objects: [a],
            assertLockHeld: async () => undefined,
         };
         const settled = await Promise.allSettled([
            defineStorageTable(params),
            defineStorageTable(params),
         ]);
         expect(settled.map((r) => r.status).sort()).toEqual([
            "fulfilled",
            "rejected",
         ]);
         const lost = settled.find((r) => r.status === "rejected");
         expect((lost as PromiseRejectedResult).reason).toBeInstanceOf(
            ConflictError,
         );
      });

      it("lets a keyed retry of the load that replaced the empty table replay it", async () => {
         const a = await parquet(
            "SELECT i AS id, i AS price FROM range(1, 4) t(i)",
         );
         await define("replay", [a]);
         const changed = await parquet(
            "SELECT i AS id, 'p' || i AS price FROM range(1, 4) t(i)",
         );
         const body = { mode: "merge", key: ["id"], objects: [changed] };
         const first = await admin.loadTable(
            CATALOG,
            "s",
            "replay",
            body,
            "run-1",
         );
         const retry = await admin.loadTable(
            CATALOG,
            "s",
            "replay",
            body,
            "run-1",
         );
         expect(first.created).toBe(true);
         expect(retry).toMatchObject({ created: true });
         expect((retry.load as Load).id).toBe((first.load as Load).id);
         expect(
            await rowsOf("replay", "id::INTEGER AS id, price AS v"),
         ).toHaveLength(3);
      });

      it("refuses a key that a load committed on a {source} PUT of the table, and the reverse", async () => {
         const file = join(dataPath, "staging", "cross.csv");
         mkdirSync(dirname(file), { recursive: true });
         writeFileSync(file, "id,v\n1,a\n");
         const source = { uri: file, format: "csv" };
         const object = await parquet("SELECT 1::BIGINT AS id, 'a' AS v");
         const load = { mode: "merge", key: ["id"], objects: [object] };
         await admin.loadTable(CATALOG, "s", "cross_a", load, "cross-1");
         const afterLoad = await snapshotId();
         const put = await refusal(
            admin.putTable(
               CATALOG,
               "s",
               "cross_a",
               { source },
               false,
               "cross-1",
            ),
         );
         expect([put.status, put.reason]).toEqual([
            409,
            "IDEMPOTENCY_KEY_REUSED",
         ]);
         await admin.putTable(
            CATALOG,
            "s",
            "cross_b",
            { source },
            true,
            "cross-2",
         );
         const afterPut = await snapshotId();
         const loaded = await refusal(
            admin.loadTable(CATALOG, "s", "cross_b", load, "cross-2"),
         );
         expect([loaded.status, loaded.reason]).toEqual([
            409,
            "IDEMPOTENCY_KEY_REUSED",
         ]);
         // Neither refusal wrote.
         expect(await snapshotId()).toBe(afterPut);
         expect(afterPut).toBeGreaterThan(afterLoad);
      });

      it("records a {source} PUT's commit as a copy", async () => {
         const file = join(dataPath, "staging", "copy.csv");
         mkdirSync(dirname(file), { recursive: true });
         writeFileSync(file, "id,v\n1,a\n");
         const source = { uri: file, format: "csv" };
         await admin.putTable(CATALOG, "s", "copied", { source }, true);
         expect(await latestRecord()).toMatchObject({
            author: "publisher-admin",
            commit_extra_info: JSON.stringify({
               publisherTable: 1,
               kind: "copy",
               // The digest is of the source as validated: its options default to none.
               requestDigest: canonicalSha({ ...source, options: {} }),
               created: true,
            }),
         });
      });
   });
});
