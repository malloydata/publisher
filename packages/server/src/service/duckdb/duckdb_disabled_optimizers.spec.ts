// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Every DuckDB instance that reads data runs without the optimizers config.ts
 * names (DUCKDB_DISABLED_OPTIMIZERS), whatever its setupSQL does to the list,
 * so a cast of a CSV column casts the typed value.
 */

import { DuckDBInstance } from "@duckdb/node-api";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { SingleConnectionRuntime } from "@malloydata/malloy";
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import {
   DUCKDB_DISABLED_OPTIMIZERS,
   withDisabledOptimizers,
} from "../../config";
import { DuckDBConnection as StoreConnection } from "../../storage/duckdb/DuckDBConnection";
// Installs every patch on db-duckdb, in production's order.
import "../connections/connection";
import { withDuckDBIsolationScope } from "./duckdb_instance_sharing";
import {
   localLockedDuckDBOptions,
   lockDownDuckDBSession,
   networkedDuckDBOptions,
   runInternalSQL,
   sandboxedDuckDBOptions,
} from "./duckdb_lockdown";

let root: string;
let csv: string;
const open: DuckDBConnection[] = [];

beforeEach(() => {
   root = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), "duck-optz-")));
   csv = path.join(root, "t.csv").replace(/\\/g, "/");
   fs.writeFileSync(
      csv,
      "id,d,ts\n1,2024/01/02,2024-01-02 03:04:05\n2,2024/01/03,2024-01-03 03:04:05\n",
   );
});
afterEach(async () => {
   for (const connection of open.splice(0)) await connection.close();
   fs.rmSync(root, { recursive: true, force: true });
});

function connect(options: Record<string, unknown>): DuckDBConnection {
   const connection = withDuckDBIsolationScope(
      { owner: "package", root, kind: "sandbox" },
      () =>
         new DuckDBConnection({
            name: "duckdb",
            databasePath: ":memory:",
            ...options,
         }),
   ) as DuckDBConnection;
   open.push(connection);
   return connection;
}

async function disabledOn(connection: DuckDBConnection): Promise<string[]> {
   const { rows } = (await runInternalSQL(
      connection,
      "SELECT current_setting('disabled_optimizers') AS v",
   )) as unknown as { rows: { v: string }[] };
   return rows[0].v
      .split(",")
      .map((name) => name.trim())
      .sort();
}

const castsOf = (file: string): string =>
   `SELECT id::INTEGER AS id, ts::DATE::VARCHAR AS day, d::VARCHAR AS text FROM '${file}' ORDER BY 1`;
const TYPED_CASTS = [
   { id: 1, day: "2024-01-02", text: "2024-01-02" },
   { id: 2, day: "2024-01-03", text: "2024-01-03" },
];

describe("DUCKDB_DISABLED_OPTIMIZERS", () => {
   it("names optimizers this DuckDB has: one it dropped or renamed would refuse every open", async () => {
      const instance = await DuckDBInstance.create(":memory:");
      const connection = await instance.connect();
      try {
         const reader = await connection.runAndReadAll(
            "SELECT name FROM duckdb_optimizers()",
         );
         const names = reader.getRows().map(([name]) => String(name));
         expect(names).toEqual(
            expect.arrayContaining([...DUCKDB_DISABLED_OPTIMIZERS]),
         );
      } finally {
         connection.closeSync();
         instance.closeSync();
      }
   });

   // Fails when DuckDB fixes it: drop type_pushdown from the list then.
   it("is still needed: with type_pushdown on, a cast of a CSV column reads the file's text", async () => {
      const read = async (options: Record<string, string>) => {
         const instance = await DuckDBInstance.create(":memory:", options);
         const connection = await instance.connect();
         const rows = async (sql: string) =>
            (await connection.runAndReadAll(sql)).getRows();
         try {
            return {
               text: await rows(`SELECT d::VARCHAR FROM '${csv}'`),
               day: await rows(`SELECT ts::DATE::VARCHAR FROM '${csv}'`).catch(
                  () => "refused",
               ),
               date: await rows(`SELECT ts::DATE FROM '${csv}'`).then(
                  () => "answered",
                  () => "refused",
               ),
            };
         } finally {
            connection.closeSync();
            instance.closeSync();
         }
      };
      expect(await read({})).toMatchObject({
         text: [["2024/01/02"], ["2024/01/03"]],
         date: "refused",
      });
      expect(
         await read({ disabled_optimizers: withDisabledOptimizers() }),
      ).toEqual({
         text: [["2024-01-02"], ["2024-01-03"]],
         day: [["2024-01-02"], ["2024-01-03"]],
         date: "answered",
      });
   });

   it("is added to a list, once", () => {
      expect(withDisabledOptimizers()).toBe("type_pushdown");
      expect(withDisabledOptimizers("Projection_Pullup, type_pushdown")).toBe(
         "projection_pullup,type_pushdown",
      );
   });
});

describe("a DuckDB instance Publisher opens", () => {
   const kinds: Record<string, () => Record<string, unknown>> = {
      plain: () => ({}),
      "a database file": () => ({ databasePath: path.join(root, "f.duckdb") }),
      "a package sandbox": () => sandboxedDuckDBOptions(root),
      "a locked connection with setupSQL": () => ({
         ...localLockedDuckDBOptions(root),
         setupSQL: "CREATE TABLE IF NOT EXISTS t(a INTEGER);",
      }),
      "a networked connection": () => networkedDuckDBOptions("attached", root),
   };
   for (const [kind, options] of Object.entries(kinds)) {
      it(`casts a CSV column's typed value: ${kind}`, async () => {
         const connection = connect(options());
         expect(await disabledOn(connection)).toEqual(["type_pushdown"]);
         const { rows } = await connection.runSQL(castsOf(csv));
         expect(rows).toEqual(TYPED_CASTS);
      });
   }

   it("keeps the list through the lock of a networked connection", async () => {
      const connection = connect(networkedDuckDBOptions("attached", root));
      await lockDownDuckDBSession(connection, { allow: [root] });
      expect(await disabledOn(connection)).toEqual(["type_pushdown"]);
      const { rows } = await connection.runSQL(castsOf(csv));
      expect(rows).toEqual(TYPED_CASTS);
      expect(connection.runSQL("SET disabled_optimizers=''")).rejects.toThrow();
   });

   it("is the store's too", async () => {
      const store = new StoreConnection(path.join(root, "publisher.db"));
      await store.initialize();
      try {
         expect(
            await store.all<{ v: string }>(
               "SELECT current_setting('disabled_optimizers') AS v",
            ),
         ).toEqual([{ v: "type_pushdown" }]);
      } finally {
         await store.close();
      }
   });

   it("answers a Malloy query over CSV casts, filtered in a later stage", async () => {
      const runtime = new SingleConnectionRuntime({
         connection: connect(sandboxedDuckDBOptions(root)),
      });
      const model = `source: t is duckdb.table('${csv}') extend {
         primary_key: id
         dimension: ts_day is ts::date
         dimension: text is d::string
      }\n`;
      const rows = async (query: string) =>
         (await runtime.loadQuery(model + query).run()).data.toObject();
      expect(
         await rows("run: t -> { select: ts_day; order_by: ts_day }"),
      ).toEqual([
         { ts_day: new Date("2024-01-02") },
         { ts_day: new Date("2024-01-03") },
      ]);
      expect(
         await rows(`run: t -> {
            extend: { join_one: z is t -> { select: id, text } on id = z.id }
            where: z.text != '2024-01-02'
            select: text
         }`),
      ).toEqual([{ text: "2024-01-03" }]);
   });
});

describe("DuckDBInstance.create", () => {
   it("is called without the list only where the instance reads no data", async () => {
      const src = path.resolve(import.meta.dir, "../..");
      const without: string[] = [];
      for (const file of new Bun.Glob("**/*.ts").scanSync(src)) {
         if (/\.spec\.ts$|test_helpers/.test(file)) continue;
         const text = fs.readFileSync(path.join(src, file), "utf8");
         if (!text.includes("DuckDBInstance.create(")) continue;
         if (!text.includes("withDisabledOptimizers(")) {
            without.push(file.replace(/\\/g, "/"));
         }
      }
      // The allocator janitor, the SQL parser, and the store's file lock.
      expect(without.sort()).toEqual([
         "service/duckdb/duckdb_memory_release.ts",
         "service/duckdb/single_select.ts",
         "storage/unusable_store.ts",
      ]);
   });
});

describe("a setupSQL that sets disabled_optimizers", () => {
   const both = ["projection_pullup", "type_pushdown"];
   const cases: [string, string, string[]][] = [
      [
         "adds to the list",
         "SET disabled_optimizers='projection_pullup';",
         both,
      ],
      [
         "adds to it under any spelling",
         "set global DISABLED_OPTIMIZERS = 'projection_pullup'",
         both,
      ],
      ["cannot empty it", "SET disabled_optimizers='';", ["type_pushdown"]],
      ["cannot reset it", "RESET disabled_optimizers;", ["type_pushdown"]],
   ];
   const tiers: Record<string, () => Record<string, unknown>> = {
      unlocked: () => ({}),
      locked: () => localLockedDuckDBOptions(root),
   };
   for (const [tier, options] of Object.entries(tiers)) {
      for (const [what, setupSQL, expected] of cases) {
         it(`${what} (${tier})`, async () => {
            const connection = connect({ ...options(), setupSQL });
            expect(await disabledOn(connection)).toEqual(expected);
            const { rows } = await connection.runSQL(castsOf(csv));
            expect(rows).toEqual(TYPED_CASTS);
         });
      }
   }

   it("reads typed values in the setupSQL's own later statements", async () => {
      const connection = connect({
         ...localLockedDuckDBOptions(root),
         setupSQL: `SET disabled_optimizers='projection_pullup';\nCREATE TABLE c AS ${castsOf(csv)};`,
      });
      const { rows } = await connection.runSQL("SELECT * FROM c ORDER BY id");
      expect(rows).toEqual(TYPED_CASTS);
   });

   it("may lock the configuration itself once the list is whole", async () => {
      const connection = connect({
         setupSQL:
            "SET disabled_optimizers='projection_pullup';\nSET lock_configuration=true;",
      });
      expect(await disabledOn(connection)).toEqual(both);
   });

   it("reads typed values in the same line as the SET, and before a lock there", async () => {
      const connection = connect({
         setupSQL: `SET disabled_optimizers=''; /* ; */ CREATE TABLE c AS ${castsOf(csv)}; SET lock_configuration=true; -- optimizer; done`,
      });
      const { rows } = await connection.runSQL("SELECT * FROM c ORDER BY id");
      expect(rows).toEqual(TYPED_CASTS);
      expect(await disabledOn(connection)).toEqual(["type_pushdown"]);
   });
});

describe("a MotherDuck connection", () => {
   /** Open `md:db` with DuckDB's own open replaced: `refusal` answers any that carries the option. */
   async function openOver(refusal: string): Promise<{
      options: (string | undefined)[];
      connection: DuckDBConnection;
   }> {
      const options: (string | undefined)[] = [];
      const create = DuckDBInstance.create.bind(DuckDBInstance);
      const spy = spyOn(DuckDBInstance, "create").mockImplementation(
         async (_path, given) => {
            options.push(given?.disabled_optimizers);
            if (given?.disabled_optimizers) throw new Error(refusal);
            return create(":memory:");
         },
      );
      try {
         const connection = connect({
            databasePath: "md:db",
            ...networkedDuckDBOptions("motherduck", refusal),
         });
         await (connection as unknown as { connecting: Promise<void> })
            .connecting;
         return { options, connection };
      } finally {
         spy.mockRestore();
      }
   }

   it("opens without the option when its open refuses it by name", async () => {
      const { options, connection } = await openOver(
         "The following options were not recognized: disabled_optimizers",
      );
      expect(options).toEqual(["type_pushdown", undefined]);
      expect(
         (connection as unknown as { setupError?: Error }).setupError,
      ).toBeUndefined();
   });

   it("is not opened twice for any other failure", async () => {
      const { options, connection } = await openOver("Invalid token");
      expect(options).toEqual(["type_pushdown"]);
      expect(connection.runSQL("SELECT 1")).rejects.toThrow("Invalid token");
   });
});
