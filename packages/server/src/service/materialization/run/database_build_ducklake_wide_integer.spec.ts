// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A database-tier build into a DuckLake catalog stores a column the build
// SELECT computes as a 128-bit integer (DuckDB's sum of BIGINTs) as
// DECIMAL(38,0), as an extract build does (P4-01): DuckLake writes the
// 128-bit type to Parquet as a DOUBLE, which loses every digit past 2^53 and
// leaves the column out of the served copy. Its data inlining is off here
// (DATA_INLINING_ROW_LIMIT 0): a small table inlined in the catalog keeps the
// type, and would hide the loss.
import type { PersistSource } from "@malloydata/malloy";
import { afterEach, describe, expect, it, spyOn } from "bun:test";
import { mkdtempSync, rmSync } from "fs";
import { tmpdir } from "os";
import { join } from "path";
import { logger } from "../../../logger";
import { DatabaseTier } from "./database_build_strategy";
import * as incrementalBuild from "./incremental_build";
import { buildDatabaseDelta } from "./incremental_delta_strategy";
import { IsolatedSessionConnection } from "./materialization_build_session";
import type { DatabaseBuildRequest } from "./tier";

/** Past 2^53 (9007199254740992): a DOUBLE cannot hold it. */
const BIG = "9007199254740993";
const BUILD_SQL = `SELECT k, count(*) AS n, sum(v) AS s FROM (VALUES
   ('a', ${BIG}::BIGINT), ('a', 0::BIGINT), ('b', 1::BIGINT)
) AS w(k, v) GROUP BY k`;

let open: { conn: IsolatedSessionConnection; dir: string } | undefined;

afterEach(async () => {
   if (!open) return;
   await open.conn.close();
   rmSync(open.dir, { recursive: true, force: true });
   open = undefined;
});

/** A DuckDB session with a DuckLake catalog `lake` attached, when `ducklake`. */
async function session(ducklake: boolean): Promise<IsolatedSessionConnection> {
   const dir = mkdtempSync(join(tmpdir(), "ducklake-wide-int-"));
   const conn = new IsolatedSessionConnection(
      "ducklake_wide_int",
      join(dir, "host.duckdb"),
   );
   open = { conn, dir };
   if (ducklake) {
      await conn.runSQL("INSTALL ducklake");
      await conn.runSQL("LOAD ducklake");
      await conn.runSQL(
         `ATTACH 'ducklake:${join(dir, "catalog.ducklake")}' AS lake ` +
            `(DATA_PATH '${join(dir, "data")}/', DATA_INLINING_ROW_LIMIT 0)`,
      );
   } else {
      await conn.runSQL(`ATTACH '${join(dir, "plain.duckdb")}' AS lake`);
   }
   return conn;
}

function request(
   connection: IsolatedSessionConnection,
   buildSQL: string,
): DatabaseBuildRequest {
   return {
      persistSource: {
         name: "by_k",
         connectionName: "duckdb",
         dialectName: "duckdb",
      } as unknown as PersistSource,
      instruction: {
         sourceEntityId: "00000000-0000-0000-0000-000000000001",
         physicalTableName: "lake.main.by_k",
      },
      connection,
      manifest: { update: () => {} },
      buildSQL,
      runOptions: {},
      upstreamReuse: {},
   } as unknown as DatabaseBuildRequest;
}

type Built = {
   contract: {
      columns: { name: string; nativeType: string; gateExact: boolean }[];
   };
   nativeSchema?: { name: string; type: string }[];
};

/** Each column's stored type and its value for `a`, as text. */
async function stored(conn: IsolatedSessionConnection) {
   const types = await conn.runSQL("DESCRIBE lake.main.by_k", {
      rowLimit: 1000,
   });
   const row = await conn.runSQL(
      "SELECT s::VARCHAR AS s FROM lake.main.by_k WHERE k = 'a'",
   );
   return {
      types: Object.fromEntries(
         (types.rows as Record<string, unknown>[]).map((r) => [
            r.column_name,
            r.column_type,
         ]),
      ),
      s: (row.rows[0] as { s: string }).s,
   };
}

describe("a database build's computed 128-bit integer into DuckLake", () => {
   it("is stored as DECIMAL(38,0), exactly, with a contract and native schema that agree", async () => {
      const conn = await session(true);
      const live = await conn.runSQL(
         `SELECT s::VARCHAR AS s, typeof(s) AS t FROM (${BUILD_SQL}) WHERE k = 'a'`,
      );
      expect(live.rows[0]).toEqual({ s: BIG, t: "HUGEINT" });
      const built = (await new DatabaseTier().build(
         request(conn, BUILD_SQL),
      )) as unknown as Built;
      // The stored copy answers `s` as live does, every digit kept.
      const after = await stored(conn);
      expect(after.s).toBe(BIG);
      expect(after.types).toEqual({
         k: "VARCHAR",
         n: "BIGINT",
         s: "DECIMAL(38,0)",
      });
      const s = built.contract.columns.find((c) => c.name === "s");
      expect(s).toMatchObject({ nativeType: "DECIMAL(38,0)", gateExact: true });
      expect(built.contract.columns.every((c) => c.gateExact)).toBe(true);
      expect(built.nativeSchema?.find((c) => c.name === "s")?.type).toBe(
         "DECIMAL(38,0)",
      );
   }, 120000);

   it("finds a 128-bit column past the tenth, every column described", async () => {
      const conn = await session(true);
      const pad = Array.from({ length: 12 }, (_, i) => `${i} AS c${i}`).join(
         ", ",
      );
      await new DatabaseTier().build(
         request(conn, `SELECT ${pad}, * FROM (${BUILD_SQL})`),
      );
      const after = await stored(conn);
      expect(after.types.s).toBe("DECIMAL(38,0)");
      expect(after.s).toBe(BIG);
   }, 120000);

   it("builds with the computed types, never failing, when a value has more digits than DECIMAL(38,0) keeps", async () => {
      const conn = await session(true);
      const wide = `SELECT 'a' AS k, sum(v) AS s FROM (VALUES
         (150000000000000000000000000000000000001::HUGEINT)
      ) AS w(v)`;
      const warn = spyOn(logger, "warn");
      let warned: string[];
      try {
         await new DatabaseTier().build(request(conn, wide));
         warned = warn.mock.calls.map(([message]) => String(message));
      } finally {
         warn.mockRestore();
      }
      // The cast was tried, and refused the value.
      expect(
         warned.some((m) => m.includes("more digits than DECIMAL(38,0)")),
      ).toBe(true);
      expect((await stored(conn)).types.s).toBe("HUGEINT");
   }, 120000);

   it("fails once, never retrying uncast, on a conversion error the cast did not cause", async () => {
      const conn = await session(true);
      const bad = `SELECT w AS k, sum(v) AS s, CAST(w AS INTEGER) AS n
         FROM (VALUES (1::BIGINT, 'x')) AS t(v, w) GROUP BY w`;
      const warn = spyOn(logger, "warn");
      const run = spyOn(conn, "runSQL");
      let warned: string[];
      let creates: number;
      let failure: unknown;
      try {
         failure = await new DatabaseTier()
            .build(request(conn, bad))
            .catch((e: unknown) => e);
         warned = warn.mock.calls.map(([message]) => String(message));
         creates = run.mock.calls.filter(([sql]) =>
            String(sql).startsWith("CREATE TABLE"),
         ).length;
      } finally {
         warn.mockRestore();
         run.mockRestore();
      }
      expect(String((failure as Error)?.message)).toContain(
         "Could not convert string 'x'",
      );
      expect(creates).toBe(1);
      expect(warned.some((m) => m.includes("DECIMAL(38,0)"))).toBe(false);
   }, 120000);

   it("leaves a plain DuckDB target's columns as the build computed them", async () => {
      const conn = await session(false);
      await new DatabaseTier().build(request(conn, BUILD_SQL));
      const after = await stored(conn);
      expect(after.types.s).toBe("HUGEINT");
      expect(after.s).toBe(BIG);
   }, 120000);

   it("keeps every digit of a gated delta's sum, staged as the full build stages", async () => {
      const conn = await session(true);
      await new DatabaseTier().build(request(conn, BUILD_SQL));
      const deltaSQL = `SELECT k, count(*) AS n, sum(v) AS s FROM (VALUES
         ('c', ${BIG}::BIGINT), ('c', 0::BIGINT)
      ) AS w(k, v) GROUP BY k`;
      let stagedTypes: Record<string, unknown> = {};
      // The planner is replaced by a delta that stages its rows, gates them
      // and appends them, as a merge's insert writes them.
      const refresh = spyOn(
         incrementalBuild,
         "refreshOneSourceIncrementally",
      ).mockImplementation(async ({ target }) => {
         const staged = await target.stageDelta!(deltaSQL);
         try {
            const described = await conn.runSQL(
               `DESCRIBE (${staged.rowsSQL})`,
               { rowLimit: 1000 },
            );
            stagedTypes = Object.fromEntries(
               (described.rows as Record<string, unknown>[]).map((r) => [
                  r.column_name,
                  r.column_type,
               ]),
            );
            await target.beforeApply!(staged.rowsSQL);
            await conn.runSQL(
               `INSERT INTO lake.main.by_k SELECT * FROM (${staged.rowsSQL})`,
            );
         } finally {
            await staged.drop();
         }
         return undefined;
      });
      try {
         await buildDatabaseDelta({
            ...request(conn, BUILD_SQL),
            incrementalRefresh: { context: {}, lineage: {} },
            testGate: [
               {
                  name: "by_k.k.not_null",
                  column: "k",
                  check: { kind: "not_null" },
                  maxFailures: 0,
               },
            ],
         } as unknown as DatabaseBuildRequest);
         expect(refresh).toHaveBeenCalledTimes(1);
      } finally {
         refresh.mockRestore();
      }
      expect(stagedTypes.s).toBe("DECIMAL(38,0)");
      const row = await conn.runSQL(
         "SELECT s::VARCHAR AS s FROM lake.main.by_k WHERE k = 'c'",
      );
      expect((row.rows[0] as { s: string }).s).toBe(BIG);
   }, 120000);
});
