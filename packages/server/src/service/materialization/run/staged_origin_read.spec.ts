// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The staged read, with DuckDB as its first origin: the origin's rows are
 * streamed to a file and read back into a DuckLake table under the
 * described types, and every value reads back as the origin holds it (a
 * DECIMAL(38,0) at its widest, a BIGINT past 2^53, a DECIMAL, a nanosecond timestamp, doubles
 * including NaN and the infinities, lists, a struct, NULLs).
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import type { Connection } from "@malloydata/malloy";
import {
   afterAll,
   beforeAll,
   describe,
   expect,
   it,
   type Mock,
   spyOn,
} from "bun:test";
import * as fs from "fs";
import * as fsp from "fs/promises";
import * as os from "os";
import * as path from "path";
import { DuckDBStreamStalledError } from "../../../errors";
import { installSettings } from "../../../test_helpers/settings_env";
import { recordConnectionType } from "../../connections/connection_type";
import { installDuckDBStatementGate } from "../../duckdb/duckdb_statement_gate";
import { removeStaleBuildDirs } from "..";
import {
   assertStagingSpace,
   ORIGIN_STREAMS,
   type OriginRowStream,
   SPACE_CHECK_BYTES,
   stagedSelect,
   stageOriginRead,
   stageRows,
   stagingDirectory,
   type StagedColumn,
} from "./staged_origin_read";

const COLUMNS: StagedColumn[] = [
   { name: "id", type: "BIGINT" },
   { name: "big", type: "DECIMAL(38,0)" },
   { name: "amount", type: "DECIMAL(38,10)" },
   { name: "f", type: "DOUBLE" },
   { name: "tsn", type: "TIMESTAMP_NS" },
   { name: "tstz", type: "TIMESTAMP WITH TIME ZONE" },
   { name: "d", type: "DATE" },
   { name: "ok", type: "BOOLEAN" },
   { name: "tags", type: "VARCHAR[]" },
   { name: "rec", type: 'STRUCT("a" INTEGER, "s" VARCHAR)' },
   { name: "name", type: "VARCHAR" },
];

/**
 * `read`, again when DuckDB's streaming fetch stalls: DuckDB 1.5.5 can spin in
 * one (about 2 in 12,000 streams of 300,000 rows under a 1-CPU quota), and the
 * watchdog fails that read retryably, as a build would retry it.
 */
async function retryingStall<T>(read: () => Promise<T>): Promise<T> {
   for (let attempt = 1; ; attempt++) {
      try {
         return await read();
      } catch (error) {
         if (!(error instanceof DuckDBStreamStalledError) || attempt === 3) {
            throw error;
         }
      }
   }
}

/** A disk of 10 GiB with `free` bytes available, as `statfs` reports it. */
const disk = (free: number) => async () =>
   ({ bavail: free, bsize: 1, blocks: 10 * 1024 ** 3 }) as never;

describe("an extract's staged origin read", () => {
   let dir: string;
   /**
    * The free-space check's disk: ample, so no read here depends on how full
    * the machine running the spec is.
    */
   let statfs: Mock<typeof fsp.statfs>;
   let origin: DuckDBConnection;
   let dest: DuckDBConnection;
   let restoreSettings: () => void;

   beforeAll(async () => {
      statfs = spyOn(fsp, "statfs").mockImplementation(disk(4 * 1024 ** 3));
      // A stalled stream fails in seconds, not at the file's timeout.
      restoreSettings = installSettings({
         env: { PUBLISHER_DUCKDB_STREAM_STALL_TIMEOUT_MS: "10000" },
      }).restore;
      // The statement gate production installs: a stream holds its
      // connection from its first row to its end.
      installDuckDBStatementGate();
      dir = fs.mkdtempSync(path.join(os.tmpdir(), "staged-read-"));
      // One thread, as Publisher runs on a one-CPU host: DuckDB streams every
      // read through its simple buffer, whose stall the watchdog's interrupt
      // ends (its batched buffer never reads the interrupt).
      origin = new DuckDBConnection({
         name: "duckdb",
         databasePath: path.join(dir, "origin.duckdb"),
         threads: 1,
      });
      dest = new DuckDBConnection("dest", path.join(dir, "dest.duckdb"));
      await dest.runSQL("INSTALL ducklake; LOAD ducklake;");
      await dest.runSQL(
         `ATTACH 'ducklake:${path.join(dir, "cat.ducklake")}' AS lake (DATA_PATH '${path.join(dir, "data")}/', DATA_INLINING_ROW_LIMIT 0)`,
      );
      await origin.runSQL(`CREATE TABLE t (
         id BIGINT, big DECIMAL(38,0), amount DECIMAL(38,10), f DOUBLE,
         tsn TIMESTAMP_NS, tstz TIMESTAMPTZ, d DATE, ok BOOLEAN,
         tags VARCHAR[], rec STRUCT(a INTEGER, s VARCHAR), name VARCHAR)`);
      await origin.runSQL(`INSERT INTO t VALUES
         (9007199254740993, 99999999999999999999999999999999999999,
          1234567890123456789012345678.0123456789, 0.1,
          '2026-01-02 03:04:05.123456789', '2026-01-02 03:04:05.123456+00', '2026-01-02', true,
          ['a', 'b"c', NULL], {'a': 1, 's': 'x\ny'}, 'ACME'),
         (2, -99999999999999999999999999999999999999, -0.0000000001, 'NaN',
          NULL, NULL, NULL, false, [], {'a': NULL, 's': NULL}, ''),
         (3, 0, 0, 'Infinity', NULL, NULL, NULL, NULL, NULL, NULL, NULL),
         (4, 0, 0, '-Infinity', NULL, NULL, NULL, NULL, NULL, NULL, NULL),
         (NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)`);
   });

   afterAll(async () => {
      await origin.close();
      await dest.close();
      fs.rmSync(dir, { recursive: true, force: true });
      restoreSettings();
      statfs.mockRestore();
   });

   /** Every column of `table`, as text a comparison cannot round. */
   const asText = (c: DuckDBConnection, table: string) =>
      c
         .runSQL(
            `SELECT id::VARCHAR AS id, big::VARCHAR AS big, amount::VARCHAR AS amount,
               f::VARCHAR AS f, tsn::VARCHAR AS tsn, epoch_us(tstz)::VARCHAR AS tstz,
               d::VARCHAR AS d, ok::VARCHAR AS ok, to_json(tags)::VARCHAR AS tags,
               to_json(rec)::VARCHAR AS rec, name FROM ${table} ORDER BY id NULLS LAST`,
            { rowLimit: 100 },
         )
         .then((r) => r.rows);

   it("holds every value exactly in DuckLake, under the described types", async () => {
      const staging = await stagingDirectory();
      try {
         const { select, rows } = await stageOriginRead(
            { connection: origin },
            `SELECT ${COLUMNS.map((c) => c.name).join(", ")} FROM t`,
            COLUMNS,
            staging.dir,
         );
         expect(rows).toBe(5);
         await dest.runSQL(`CREATE TABLE lake.main.copy AS ${select}`);
      } finally {
         await staging.remove();
      }
      expect(fs.existsSync(staging.dir)).toBe(false);
      const want = await asText(origin, "t");
      expect(await asText(dest, "lake.main.copy")).toEqual(want);
      expect(want[3]).toMatchObject({
         id: "9007199254740993",
         big: "99999999999999999999999999999999999999",
         amount: "1234567890123456789012345678.0123456789",
         tsn: "2026-01-02 03:04:05.123456789",
      });
      expect(want.map((r) => r.f)).toEqual(["nan", "inf", "-inf", "0.1", null]);
      const described = await dest.runSQL("DESCRIBE lake.main.copy", {
         rowLimit: 100,
      });
      expect(
         Object.fromEntries(
            described.rows.map((r) => [r.column_name, r.column_type]),
         ),
      ).toEqual(
         Object.fromEntries(
            COLUMNS.map((c) => [c.name, c.type.replace(/"/g, "")]),
         ),
      );
   });

   it("writes a JS bigint as its text and a non-finite number as DuckDB reads it", async () => {
      const staging = await stagingDirectory();
      try {
         const file = path.join(staging.dir, "values.ndjson");
         const columns = [
            { name: "n", type: "HUGEINT" },
            { name: "x", type: "DOUBLE" },
         ];
         async function* rows() {
            yield { n: 2n ** 100n, x: Number.NaN };
            yield { n: -(2n ** 64n), x: Number.POSITIVE_INFINITY };
            yield { n: 1n, x: Number.NEGATIVE_INFINITY, ignored: "y" };
            yield { n: null, x: 0.1 };
            yield { n: 0n, x: -0 };
         }
         expect(await stageRows(rows(), columns, file)).toBe(5);
         const read = await dest.runSQL(
            `SELECT n::VARCHAR AS n, x::VARCHAR AS x FROM (${stagedSelect(file, columns)})`,
            { rowLimit: 10 },
         );
         expect(read.rows).toEqual([
            { n: "1267650600228229401496703205376", x: "nan" },
            { n: "-18446744073709551616", x: "inf" },
            { n: "1", x: "-inf" },
            { n: null, x: "0.1" },
            { n: "0", x: "-0.0" },
         ]);
      } finally {
         await staging.remove();
      }
   });

   it("refuses a row that lacks a column's key, rather than staging a NULL the origin never held", async () => {
      const staging = await stagingDirectory();
      try {
         const columns = [
            { name: "id", type: "INTEGER" },
            { name: "x", type: "DOUBLE" },
         ];
         async function* rows() {
            yield { id: 1, x: null };
            yield { id: 2, x: undefined };
            yield { id: 3 };
         }
         await expect(
            stageRows(rows(), columns, path.join(staging.dir, "short.ndjson")),
         ).rejects.toThrow("row 3 of the origin's read has no value for x");
      } finally {
         await staging.remove();
      }
   });

   it("reads columns named __proto__, constructor and toString from the row itself", async () => {
      const staging = await stagingDirectory();
      try {
         const { select, rows } = await stageOriginRead(
            { connection: origin },
            `SELECT 1 AS "__proto__", 2 AS "constructor", 3 AS "toString"`,
            [
               { name: "__proto__", type: "INTEGER" },
               { name: "constructor", type: "INTEGER" },
               { name: "toString", type: "INTEGER" },
            ],
            staging.dir,
         );
         expect(rows).toBe(1);
         expect(
            (await dest.runSQL(`SELECT * FROM (${select})`, { rowLimit: 2 }))
               .rows,
         ).toEqual([{ __proto__: 1, constructor: 2, toString: 3 }]);
      } catch (error) {
         // A driver that sets __proto__ as a prototype gives the row no own
         // key of that name: refused, never staged from the prototype.
         expect(String(error)).toContain("has no value for __proto__");
      } finally {
         await staging.remove();
      }
   });

   it("never reads a key a row lacks from its prototype", async () => {
      const staging = await stagingDirectory();
      try {
         async function* rows() {
            yield { id: 1 };
         }
         await expect(
            stageRows(
               rows(),
               [
                  { name: "id", type: "INTEGER" },
                  { name: "toString", type: "VARCHAR" },
               ],
               path.join(staging.dir, "proto.ndjson"),
            ),
         ).rejects.toThrow(
            "row 1 of the origin's read has no value for toString",
         );
      } finally {
         await staging.remove();
      }
   });

   it("fails a stream the build's cancel ends quietly, rather than staging its rows as whole", async () => {
      const staging = await stagingDirectory();
      try {
         const abort = new AbortController();
         async function* rows() {
            yield { id: 1 };
            // A stream that stops on its signal returns, with no error.
            abort.abort();
         }
         await expect(
            stageRows(
               rows(),
               [{ name: "id", type: "INTEGER" }],
               path.join(staging.dir, "cut.ndjson"),
               abort.signal,
            ),
         ).rejects.toThrow("the build was cancelled");
      } finally {
         await staging.remove();
      }
   });

   it("refuses text that is not valid Unicode, at the top or nested, naming its row and column", async () => {
      const staging = await stagingDirectory();
      try {
         for (const [value, file] of [
            ["a\uD800b", "top.ndjson"],
            [["ok", "\uDC00"], "nested.ndjson"],
         ] as const) {
            async function* rows() {
               yield { id: 1, x: "fine" };
               yield { id: 2, x: value };
            }
            await expect(
               stageRows(
                  rows(),
                  [
                     { name: "id", type: "INTEGER" },
                     { name: "x", type: "VARCHAR" },
                  ],
                  path.join(staging.dir, file),
               ),
            ).rejects.toThrow(
               "row 2 of the origin's read holds text in x that is not valid Unicode (a lone surrogate), which the copy cannot hold",
            );
         }
      } finally {
         await staging.remove();
      }
   });

   it("loads an empty read as an empty table of the described types", async () => {
      const staging = await stagingDirectory();
      try {
         const { select, rows } = await stageOriginRead(
            { connection: origin },
            "SELECT id, amount FROM t WHERE false",
            [
               { name: "id", type: "BIGINT" },
               { name: "amount", type: "DECIMAL(38,10)" },
            ],
            staging.dir,
         );
         expect(rows).toBe(0);
         await dest.runSQL(`CREATE TABLE lake.main.empty AS ${select}`);
      } finally {
         await staging.remove();
      }
      const described = await dest.runSQL("DESCRIBE lake.main.empty", {
         rowLimit: 10,
      });
      expect(described.rows.map((r) => r.column_type)).toEqual([
         "BIGINT",
         "DECIMAL(38,10)",
      ]);
   });

   it("streams a large read to its file rather than holding it", async () => {
      const staging = await stagingDirectory();
      try {
         const { select, rows } = await retryingStall(() =>
            stageOriginRead(
               { connection: origin },
               "SELECT i AS id, repeat('x', 200) AS pad FROM range(300000) r(i)",
               [
                  { name: "id", type: "BIGINT" },
                  { name: "pad", type: "VARCHAR" },
               ],
               staging.dir,
            ),
         );
         expect(rows).toBe(300000);
         const [counted] = (
            await dest.runSQL(
               `SELECT count(*)::INTEGER AS n, sum(id)::VARCHAR AS s FROM (${select})`,
            )
         ).rows;
         expect(counted).toEqual({ n: 300000, s: "44999850000" });
      } finally {
         await staging.remove();
      }
   }, 60_000);

   it("stages the rows its connection's own runSQLStream gives, text values exactly", async () => {
      const asked: string[] = [];
      const fake = {
         name: "fake",
         runSQLStream: async function* (sql: string) {
            asked.push(sql);
            yield {
               id: "9007199254740993",
               amount: "12.3400000001",
               __publisher_total: 2,
            };
            yield { id: "2", amount: null, __publisher_total: 2 };
         },
      };
      const staging = await stagingDirectory();
      try {
         const { select, rows } = await stageOriginRead(
            { connection: fake as never },
            "SELECT id, amount FROM t",
            [
               { name: "id", type: "BIGINT" },
               { name: "amount", type: "DECIMAL(20,10)" },
            ],
            staging.dir,
         );
         expect(rows).toBe(2);
         expect(asked).toHaveLength(1);
         expect(asked[0]).toStartWith(
            "SELECT __publisher_read.*, COUNT(*) OVER () AS __publisher_total FROM (\nSELECT id, amount FROM t\n) AS __publisher_read",
         );
         const read = await dest.runSQL(
            `SELECT id::VARCHAR AS id, amount::VARCHAR AS amount FROM (${select}) ORDER BY id`,
            { rowLimit: 10 },
         );
         expect(read.rows).toEqual([
            { id: "2", amount: null },
            { id: "9007199254740993", amount: "12.3400000001" },
         ]);
      } finally {
         await staging.remove();
      }
   });

   it("refuses an origin with no runSQLStream of its own, never reading it through runSQL", async () => {
      let ranSQL = false;
      const plain = recordConnectionType(
         {
            name: "plain",
            runSQL: async () => {
               ranSQL = true;
               return { rows: [] };
            },
         },
         "plaindb",
      );
      const staging = await stagingDirectory();
      try {
         await expect(
            stageOriginRead(
               { connection: plain as never },
               "SELECT 1 AS x",
               [{ name: "x", type: "INTEGER" }],
               staging.dir,
            ),
         ).rejects.toThrow(
            "plain cannot stream a query's rows, which an extract's staged read needs: its connection type registers no row streamer",
         );
         expect(ranSQL).toBe(false);
      } finally {
         await staging.remove();
      }
   });

   it("stages beside the build sessions' working directories, where the startup sweep removes a dead process's", async () => {
      const staging = await stagingDirectory();
      expect(path.basename(staging.dir)).toMatch(
         new RegExp(`^malloy-build-${process.pid}-`),
      );
      // As a restarted process sees a directory its pid left before it began.
      expect(
         removeStaleBuildDirs(path.dirname(staging.dir), Date.now() + 60_000),
      ).toBeGreaterThan(0);
      expect(fs.existsSync(staging.dir)).toBe(false);
   });

   it("stops a stage that would leave its disk under the free-space floor", async () => {
      const staging = await stagingDirectory();
      try {
         await assertStagingSpace(staging.dir, disk(4 * 1024 ** 3));
         await expect(
            assertStagingSpace(staging.dir, disk(100 * 1024 ** 2)),
         ).rejects.toThrow("would leave its disk under 1024 MiB free");
         async function* rows() {
            for (let i = 0; i < 2; i++) {
               yield { pad: "x".repeat(SPACE_CHECK_BYTES) };
            }
         }
         await expect(
            stageRows(
               rows(),
               [{ name: "pad", type: "VARCHAR" }],
               path.join(staging.dir, "big.ndjson"),
               undefined,
               disk(100 * 1024 ** 2),
            ),
         ).rejects.toThrow("would leave its disk under");
      } finally {
         await staging.remove();
      }
   });

   it("stops a large read whose disk is under the free-space floor", async () => {
      const staging = await stagingDirectory();
      statfs.mockImplementation(disk(100 * 1024 ** 2));
      try {
         await expect(
            retryingStall(() =>
               stageOriginRead(
                  { connection: origin },
                  "SELECT i AS id, repeat('x', 200) AS pad FROM range(300000) r(i)",
                  [
                     { name: "id", type: "BIGINT" },
                     { name: "pad", type: "VARCHAR" },
                  ],
                  staging.dir,
               ),
            ),
         ).rejects.toThrow("would leave its disk under 1024 MiB free");
      } finally {
         statfs.mockImplementation(disk(4 * 1024 ** 3));
         await staging.remove();
      }
   });

   it("keeps the read whole while a serving query on its connection waits behind it", async () => {
      const staging = await stagingDirectory();
      try {
         const read = retryingStall(() =>
            stageOriginRead(
               { connection: origin },
               "SELECT i AS id FROM range(200000) r(i)",
               [{ name: "id", type: "BIGINT" }],
               staging.dir,
            ),
         );
         const serving = origin.runSQL("SELECT 42 AS x");
         const [staged, served] = await Promise.all([read, serving]);
         expect(staged.rows).toBe(200000);
         expect(served.rows).toEqual([{ x: 42 }]);
      } finally {
         await staging.remove();
      }
   }, 60_000);

   it("fails a stream that ends before the total its own statement counted", async () => {
      const asked: string[] = [];
      const short = {
         name: "short",
         runSQLStream: async function* (sql: string) {
            asked.push(sql);
            yield { id: 1, __publisher_total: 3 };
            yield { id: 2, __publisher_total: 3 };
         },
      };
      const staging = await stagingDirectory();
      try {
         await expect(
            stageOriginRead(
               { connection: short as never },
               "SELECT id FROM t",
               [{ name: "id", type: "BIGINT" }],
               staging.dir,
            ),
         ).rejects.toThrow(
            "short streamed 2 rows of a read whose own total is 3: the stream ended early, so nothing is written",
         );
         // One statement: the read with its window total, never a second count.
         expect(asked).toHaveLength(1);
         expect(asked[0]).toContain("COUNT(*) OVER () AS __publisher_total");
      } finally {
         await staging.remove();
      }
   });

   it("carries the total of a multi-stage query in the same statement, and stages none of it", async () => {
      const staging = await stagingDirectory();
      try {
         const { select, rows } = await stageOriginRead(
            { connection: origin },
            "WITH a AS (SELECT i FROM range(5) r(i)), b AS (SELECT i * 2 AS id FROM a WHERE i > 0) SELECT id FROM b",
            [{ name: "id", type: "BIGINT" }],
            staging.dir,
         );
         expect(rows).toBe(4);
         expect(
            (await dest.runSQL(`SELECT * FROM (${select}) ORDER BY id`)).rows,
         ).toEqual([{ id: "2" }, { id: "4" }, { id: "6" }, { id: "8" }]);
      } finally {
         await staging.remove();
      }
   });

   // Open descriptors are counted from /dev/fd, which Windows does not have.
   it.skipIf(process.platform === "win32")(
      "closes its file when the read fails at the origin, is cancelled, or lacks a key",
      async () => {
         const openFiles = () => fs.readdirSync("/dev/fd").length;
         const origin = (
            stream: () => AsyncIterable<Record<string, unknown>>,
         ) => ({ name: "fake", runSQLStream: stream }) as never;
         const failing = async function* () {
            yield { id: 1, __publisher_total: 2 };
            throw new Error("the origin dropped its connection");
         };
         const cancel = new AbortController();
         const cancelled = async function* () {
            yield { id: 1, __publisher_total: 2 };
            cancel.abort();
            yield { id: 2, __publisher_total: 2 };
         };
         const keyless = async function* () {
            yield { id: 1, __publisher_total: 2 };
            yield { __publisher_total: 2 };
         };
         const reads = [
            [failing, {}, "the origin dropped its connection"],
            [cancelled, { signal: cancel.signal }, "the build was cancelled"],
            [keyless, {}, "row 2 of the origin's read has no value for id"],
         ] as const;
         const staging = await stagingDirectory();
         try {
            const before = openFiles();
            for (let round = 0; round < 10; round++) {
               for (const [stream, options, message] of reads) {
                  await expect(
                     stageOriginRead(
                        { connection: origin(stream) },
                        "SELECT id FROM t",
                        [{ name: "id", type: "BIGINT" }],
                        staging.dir,
                        options,
                     ),
                  ).rejects.toThrow(message);
               }
            }
            expect(openFiles()).toBe(before);
         } finally {
            await staging.remove();
         }
      },
   );

   it("reads a sample once, so its own total agrees with its rows", async () => {
      const staging = await stagingDirectory();
      try {
         const { rows } = await stageOriginRead(
            { connection: origin },
            "SELECT i AS id FROM range(1000) r(i) WHERE random() < 0.5",
            [{ name: "id", type: "BIGINT" }],
            staging.dir,
         );
         expect(rows).toBeGreaterThan(0);
      } finally {
         await staging.remove();
      }
   });
});

describe("a registered row streamer", () => {
   it("registers Trino's exact stream, whose protocol ends every statement explicitly", () => {
      expect(ORIGIN_STREAMS.get("trino")?.endsExplicitly).toBe(true);
   });

   it("reads the SQL uncounted when its protocol ends explicitly, and counted otherwise", async () => {
      const origin = recordConnectionType(
         { name: "o", dialectName: "trino" } as unknown as Connection,
         "o_type",
      );
      const sent: string[] = [];
      const streamer = (endsExplicitly: boolean): OriginRowStream =>
         Object.assign(
            async function* (_c: Connection, sql: string) {
               sent.push(sql);
               yield { id: 1, __publisher_total: 2 };
            },
            endsExplicitly ? { endsExplicitly } : {},
         );
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "stage-ends-"));
      try {
         // Explicit: one row, no total, and nothing counts it short.
         const explicit = await stageOriginRead(
            { connection: origin },
            "SELECT 1 AS id",
            [{ name: "id", type: "BIGINT" }],
            dir,
            { streams: new Map([["o_type", streamer(true)]]) },
         );
         expect(explicit.rows).toBe(1);
         expect(sent[0]).toBe("SELECT 1 AS id");
         // Otherwise the read carries its own total, which catches the cut.
         await expect(
            stageOriginRead(
               { connection: origin },
               "SELECT 1 AS id",
               [{ name: "id", type: "BIGINT" }],
               dir,
               { streams: new Map([["o_type", streamer(false)]]) },
            ),
         ).rejects.toThrow("streamed 1 rows of a read whose own total is 2");
         expect(sent[1]).toContain("COUNT(*) OVER ()");
      } finally {
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });
});
