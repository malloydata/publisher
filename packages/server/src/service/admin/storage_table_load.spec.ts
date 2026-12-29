// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, afterEach, describe, expect, it, spyOn } from "bun:test";
import fs from "fs";
import os from "os";
import path, { join } from "path";
import {
   openTempDuckDB,
   type TempDuckDB,
} from "../../test_helpers/temp_storage";
import type { components } from "../../api";
import { BadRequestError, ConflictError } from "../../errors";
import { startStubS3, type StubS3 } from "../../test_helpers/stub_s3";
import { installAndLoadExtension } from "../duckdb/duckdb_session_setup";
import {
   checkFilesPresent,
   checkTableFiles,
   CommittedLoadError,
   compactionMessage,
   compactTable,
   createEmptyTable,
   filesPresent,
   FlushOutcomeUnknownError,
   LOAD_COMMIT_AUTHOR,
   LOAD_RECORD_PREFIX,
   loadStorageTable,
   mergeIntoTable,
   notNullViolation,
   objectUnreadable,
   tableFileMissing,
   tableFileUnreadable,
   parquetRowBytes,
   schemaDroppedMeanwhile,
   TABLE_RECORD_PREFIX,
   writeTableAs,
   type CopyRecord,
} from "./storage_table_load";
import { lostCreateRace } from "../materialization";
import {
   comparePasses,
   LoadRefusalError,
   loadLayout,
   mergeStatements,
   packColumnGroups,
   typeBytes,
   readerSql,
   sourceColumns,
   typeVariants,
} from "./storage_table_sql";
import {
   CommitOutcomeUnknownError,
   createIsolatedBuildSession,
   type IsolatedSessionConnection,
} from "../materialization/run/materialization_build_session";

type ApiConnection = components["schemas"]["Connection"];

const copyRecord: CopyRecord = {
   publisherTable: 1,
   kind: "copy",
   requestDigest: "d",
   created: true,
};

const dest = {
   name: "sales",
   type: "ducklake",
   ducklakeConnection: {
      storage: { bucketUrl: "gs://bucket/ds_x" },
      catalog: {
         postgresConnection: { host: "h", databaseName: "d", userName: "u" },
         metadataSchema: "ds_x",
      },
   },
} as ApiConnection;

describe("readerSql renders only allowlisted, typed options", () => {
   it("reads each format with its own reader", () => {
      expect(readerSql("gs://b/x.parquet", "parquet")).toBe(
         "read_parquet('gs://b/x.parquet', hive_partitioning = false)",
      );
      expect(readerSql("gs://b/x.json", "json")).toBe(
         "read_json_auto('gs://b/x.json', hive_partitioning = false)",
      );
      expect(
         readerSql("gs://b/x.csv", "csv", {
            header: true,
            delimiter: ";",
            skip: 2,
         }),
      ).toBe(
         "read_csv('gs://b/x.csv', header = true, delim = ';', skip = 2, hive_partitioning = false)",
      );
      expect(readerSql("gs://b/x.xlsx", "xlsx", { sheet: "Q3 '24" })).toBe(
         "read_xlsx('gs://b/x.xlsx', sheet = 'Q3 ''24')",
      );
   });

   it("refuses an option that could carry text into SQL", () => {
      expect(() =>
         readerSql("u", "csv", { delimiter: "', x := 1, '" }),
      ).toThrow(BadRequestError);
      expect(() =>
         readerSql("u", "csv", { skip: "1; DROP" as unknown as number }),
      ).toThrow(BadRequestError);
   });

   it("escapes a quote in the object path", () => {
      expect(readerSql("gs://b/o'brien.csv", "csv")).toBe(
         "read_csv('gs://b/o''brien.csv', hive_partitioning = false)",
      );
   });

   it("keeps an object's own column k when it sits under a k=v directory", async () => {
      const lake = openTempDuckDB("reader-hive-", "reader_hive");
      try {
         const dir = path.join(lake.dir, "k=v").replaceAll(path.sep, "/");
         fs.mkdirSync(dir);
         fs.writeFileSync(`${dir}/x.csv`, "k,a\n1,2\n");
         fs.writeFileSync(`${dir}/x.json`, '{"k":1,"a":2}\n');
         await lake.connection.runSQL(
            `COPY (SELECT 1 AS k, 2 AS a) TO '${dir}/x.parquet' (FORMAT parquet)`,
         );
         for (const format of ["csv", "json", "parquet"] as const) {
            const { rows } = await lake.connection.runSQL(
               `SELECT CAST(k AS VARCHAR) AS k FROM ${readerSql(`${dir}/x.${format}`, format)}`,
            );
            expect(rows).toEqual([{ k: "1" }]);
         }
      } finally {
         await lake.dispose();
      }
   });
});

describe("loadStorageTable refuses before attaching", () => {
   const base = {
      destinationName: "sales",
      destinationConnection: dest,
      schemaName: "main",
      tableName: "orders",
      format: "csv" as const,
      mode: "create" as const,
      record: copyRecord,
      assertLockHeld: async () => undefined,
   };

   it("reads nothing outside the destination's own prefix, a sibling prefix included", async () => {
      for (const uri of [
         "gs://bucket/other/x.csv",
         "gs://bucket/ds_x_evil/x.csv",
         "gs://bucket/ds_x",
      ]) {
         await expect(
            loadStorageTable({ ...base, uri }),
         ).rejects.toBeInstanceOf(BadRequestError);
      }
   });

   it("takes plain identifiers only", async () => {
      await expect(
         loadStorageTable({
            ...base,
            tableName: "x; DROP",
            uri: "gs://bucket/ds_x/a.csv",
         }),
      ).rejects.toBeInstanceOf(BadRequestError);
   });

   it("loads only into DuckLake", async () => {
      await expect(
         loadStorageTable({
            ...base,
            destinationConnection: {
               name: "sales",
               type: "duckdb",
            } as ApiConnection,
            uri: "gs://bucket/ds_x/a.csv",
         }),
      ).rejects.toBeInstanceOf(BadRequestError);
   });
});

describe("objectUnreadable for a table PUT: what a person sent and the reader refused", () => {
   const uri = "s3://lake/org_1/db_2/staging/orders/0e1f/broken.parquet";
   const byName = (error: unknown, object: string) =>
      objectUnreadable(error, [object], true);

   it("is a 422 in the reader's own words, naming the file rather than the staging path, without the SQL", () => {
      const refusal = byName(
         new Error(
            `Invalid Input Error: No magic bytes found at end of file '${uri}'\n\nLINE 1: ...CREATE OR REPLACE TABLE "db_2"."main"."orders" AS SELECT * FROM read_parquet('${uri}')`,
         ),
         uri,
      );
      expect(refusal).toBeInstanceOf(LoadRefusalError);
      expect(refusal?.message).toBe(
         "Invalid Input Error: No magic bytes found at end of file 'broken.parquet'",
      );
      expect(refusal?.reason).toBe("OBJECT_UNREADABLE");
      expect(refusal?.detail).toBeUndefined();
   });

   it("leaves a storage or catalog failure alone, to answer 500", () => {
      expect(
         byName(new Error("IO Error: Connection error for HTTP HEAD"), uri),
      ).toBeNull();
      // Arithmetic, which a `SELECT *` from a reader never does.
      expect(
         byName(
            new Error(
               "Out of Range Error: Overflow in multiplication of INT8 (100 * 2)!",
            ),
            uri,
         ),
      ).toBeNull();
      expect(byName("not an error", uri)).toBeNull();
   });

   it("is a 422 for a workbook read_xlsx cannot use, so a retry is never spent on one", () => {
      const book = "s3://lake/org_1/db_2/staging/orders/0e1f/book.xlsx";
      for (const message of [
         `Binder Error: Sheet "Sheet9" not found in xlsx file "${book}"`,
         "Binder Error: Invalid range 'ZZ:A1' specified",
         `Binder Error: No rows found in xlsx file "${book}"`,
         `Binder Error: No sheets found in xlsx file "${book}"`,
         `Binder Error: No [Content_Types].xml found in xlsx file "${book}"`,
         "IO Error: Failed to open zip for reading",
      ]) {
         const refusal = byName(new Error(message), book);
         expect([message, refusal instanceof LoadRefusalError]).toEqual([
            message,
            true,
         ]);
         expect(refusal?.message).not.toContain("s3://");
      }
      // Any other Binder Error is not the workbook's fault.
      expect(
         byName(
            new Error('Binder Error: Referenced column "x" not found'),
            book,
         ),
      ).toBeNull();
   });

   // The message shapes the patterns above are written against, read from DuckDB
   // itself, so a DuckDB upgrade that rewords one fails here rather than quietly
   // answering 500 again.
   describe("matches what DuckDB says", () => {
      /**
       * The error DuckDB throws for the load's own statement shape, `CREATE TABLE ... AS SELECT *
       * FROM <reader>`. Every default in-memory DuckDBConnection in this process shares one
       * instance (the driver pools them by path and options, not by name), so the table is
       * named for this spec: a plain `t` collides with one another spec leaves behind, in an
       * order that differs by platform, and the collision's Catalog Error is not the reader's.
       */
      async function readerError(reader: string): Promise<Error> {
         const db = new DuckDBConnection("reader-refusal");
         try {
            await db.runSQL(
               `CREATE TABLE reader_refusal_probe AS SELECT * FROM ${reader}`,
            );
         } catch (error) {
            expect(error).toBeInstanceOf(Error);
            return error as Error;
         } finally {
            try {
               await db.runSQL("DROP TABLE IF EXISTS reader_refusal_probe");
            } finally {
               await db.close();
            }
         }
         throw new Error(`DuckDB read ${reader} without complaint`);
      }

      // Forward slashes, as an object URI has: DuckDB reads them on Windows too.
      const dir = fs
         .mkdtempSync(path.join(os.tmpdir(), "reader-refusal-"))
         .replaceAll(path.sep, "/");
      afterAll(() => fs.rmSync(dir, { recursive: true, force: true }));

      it("for a file that is not Parquet", async () => {
         const file = `${dir}/broken.parquet`;
         fs.writeFileSync(file, "this is not a parquet file\n".repeat(64));
         const thrown = await readerError(`read_parquet('${file}')`);
         // On the error itself first, so a reworded message is shown rather than a null refusal.
         expect(thrown.message).toMatch(
            /^Invalid Input Error: No magic bytes found/,
         );
         const refusal = byName(thrown, file);
         expect(refusal).toBeInstanceOf(LoadRefusalError);
         expect(refusal?.message).toContain("'broken.parquet'");
         expect(refusal?.message).not.toContain(dir);
         // The SQL DuckDB echoes after `LINE 1:` names the staging path again.
         expect(refusal?.message).not.toContain("CREATE TABLE");
      });

      it("for an object that does not exist", async () => {
         const file = `${dir}/absent.parquet`;
         const thrown = await readerError(`read_parquet('${file}')`);
         expect(thrown.message).toMatch(
            /^IO Error: No files found that match the pattern/,
         );
         const refusal = byName(thrown, file);
         expect(refusal).toBeInstanceOf(LoadRefusalError);
         expect(refusal?.message).toContain('"absent.parquet"');
         expect(refusal?.message).not.toContain(dir);
      });

      it("for an xlsx sheet that is not in the workbook", async () => {
         const book = path
            .join(__dirname, "../../../tests/fixtures/xlsx/database.xlsx")
            .replaceAll(path.sep, "/");
         const thrown = await readerError(
            `read_xlsx('${book}', sheet = 'NoSuchSheet')`,
         );
         expect(thrown.message).toMatch(
            /^Binder Error: Sheet "NoSuchSheet" not found in xlsx file/,
         );
         expect(byName(thrown, book)).toBeInstanceOf(LoadRefusalError);
      });

      it("for an xlsx object that is not a workbook", async () => {
         const file = `${dir}/broken.xlsx`;
         fs.writeFileSync(file, "this is not a workbook\n".repeat(64));
         const thrown = await readerError(`read_xlsx('${file}')`);
         expect(thrown.message).toMatch(
            /^IO Error: Failed to open zip for reading/,
         );
         expect(byName(thrown, file)).toBeInstanceOf(LoadRefusalError);
      });

      it("for a CSV value the column's type cannot hold", async () => {
         const file = `${dir}/orders.csv`;
         fs.writeFileSync(file, "id,amount\n1,10.5\n2,N/A\n3,7\n");
         // A type the reader is told, as a column already in the table is on a
         // replace; a sniffed three-line file would read the column as text.
         const thrown = await readerError(
            `read_csv('${file}', types = {'amount': 'DOUBLE'})`,
         );
         expect(thrown.message).toMatch(
            /^Conversion Error: CSV Error on Line: 3\n/,
         );
         const refusal = byName(thrown, file);
         expect(refusal).toBeInstanceOf(LoadRefusalError);
         expect(refusal?.message).toContain(
            `Could not convert string "N/A" to 'DOUBLE'`,
         );
         // The reader's own report names the file: by name, not by staging path.
         expect(refusal?.message).toContain("file = orders.csv");
         expect(refusal?.message).not.toContain(dir);
         expect(refusal?.message).not.toContain("CREATE TABLE");
      });
   });
});

describe("objectUnreadable: the reader failures a retry cannot cure", () => {
   const uris = [
      "gs://lake/org_1/staging/a.parquet",
      "gs://lake/org_1/staging/b.parquet",
   ];

   it.each([
      [
         "a missing object",
         `IO Error: No files found that match the pattern "${uris[1]}"`,
      ],
      [
         "a local file that is not there",
         `IO Error: Cannot open file "${uris[1]}": No such file or directory`,
      ],
      [
         "an object storage answers 404 for",
         `HTTP Error: HTTP GET error on '${uris[1]}' (HTTP 404)`,
      ],
      [
         "a file that is not Parquet",
         `Invalid Input Error: No magic bytes found at end of file '${uris[1]}'`,
      ],
      [
         "a Parquet footer that does not parse",
         "Invalid Error: TProtocolException: Invalid data",
      ],
      [
         "a value its column cannot hold",
         `Conversion Error: Could not convert string "N/A" to 'DOUBLE' in '${uris[1]}'`,
      ],
      [
         "any other invalid input",
         `Invalid Input Error: File '${uris[1]}' too small to be a Parquet file`,
      ],
   ])("is a 422 for %s, naming the object by its place", (_, message) => {
      const refusal = objectUnreadable(
         new Error(
            `${message}\n\nLINE 1: SELECT * FROM read_parquet(['${uris[0]}'])`,
         ),
         uris,
      );
      expect(refusal).toBeInstanceOf(LoadRefusalError);
      expect(refusal?.reason).toBe("OBJECT_UNREADABLE");
      expect(refusal?.message).not.toContain("gs://");
      expect(refusal?.message).not.toContain("LINE 1");
      if (message.includes(uris[1])) {
         expect(refusal?.message).toStartWith("objects[1] could not be read: ");
         expect(refusal?.message).toEndWith(
            message.split("\n")[0].split(uris[1]).join("objects[1]"),
         );
         expect(refusal?.detail).toEqual({ object: 1 });
      } else {
         expect(refusal?.detail).toBeUndefined();
      }
   });

   it.each([
      [
         "an https spelling",
         "https://storage.googleapis.com/lake/org_1/staging/b.parquet",
      ],
      ["a percent-encoded spelling", "gs://lake/org_1/staging/b%2Eparquet%20x"],
      ["an s3a spelling", "s3a://lake/org_1/staging/a%2Eparquet"],
      ["an upper-case scheme", "HTTPS://storage.googleapis.com/lake/b.parquet"],
   ])(
      "names no object it was not sent when the reader respells a URI as %s",
      (_, respelled) => {
         const refusal = objectUnreadable(
            new Error(
               `HTTP Error: HTTP GET error on '${respelled}' (HTTP 404)\n\nLINE 1: SELECT * FROM read_parquet(['${uris[0]}'])`,
            ),
            uris,
         );
         expect(refusal?.message).toBe(
            "An object of the load could not be read: HTTP Error: HTTP GET error on '<storage path>' (HTTP 404)",
         );
         expect(refusal?.detail).toBeUndefined();
      },
   );

   it("labels a sent URI and redacts a respelled one in the same message", () => {
      const refusal = objectUnreadable(
         new Error(
            `IO Error: Cannot open file "${uris[0]}": HTTP GET error on 'https://storage.googleapis.com/lake/org_1/staging/a.parquet' (HTTP 404)\n\nLINE 1: SELECT * FROM read_parquet(['${uris[0]}'])`,
         ),
         uris,
      );
      expect(refusal?.message).toBe(
         `objects[0] could not be read: IO Error: Cannot open file "objects[0]": HTTP GET error on '<storage path>' (HTTP 404)`,
      );
      expect(refusal?.detail).toEqual({ object: 0 });
   });

   it.each([
      [
         "storage that is unavailable",
         `IO Error: HTTP GET error on '${uris[0]}' (HTTP 503)`,
      ],
      [
         "storage that throttles",
         `HTTP Error: HTTP GET error on '${uris[0]}' (HTTP 429)`,
      ],
      [
         "a credential storage refuses",
         `HTTP Error: HTTP GET error on '${uris[0]}' (HTTP 403)`,
      ],
      [
         "a full spill disk",
         'IO Error: Could not write file "/tmp/duckdb_temp_storage-0.tmp": No space left on device',
      ],
      [
         "a spill file that went missing",
         'IO Error: Cannot open file "/tmp/duckdb_temp_storage-0.tmp": No such file or directory',
      ],
      ["a catalog failure", "Catalog Error: Table with name t does not exist!"],
   ])("is null for %s, to answer a 500 the caller retries", (_, message) => {
      expect(objectUnreadable(new Error(message), uris)).toBeNull();
   });

   it("is null for what is not an error", () => {
      expect(objectUnreadable("IO Error: No files found", uris)).toBeNull();
   });
});

/**
 * The write every table PUT ends in, on a file-catalog DuckLake attached
 * under the destination's name: the one part of it that runs without a
 * Postgres catalog.
 */
describe("writeTableAs: a table PUT's write", () => {
   let lake: ReturnType<typeof createIsolatedBuildSession> | undefined;
   afterEach(async () => {
      if (!lake) return;
      await lake.session.runSQL("DETACH lake");
      await lake.dispose();
      lake = undefined;
   });

   /** `inliningLimit`: a limit the catalog records itself, as a POST can set. */
   async function attached(
      inliningLimit?: number,
   ): Promise<IsolatedSessionConnection> {
      lake = createIsolatedBuildSession("write_as");
      const { session: conn, workDir: dir } = lake;
      await conn.runSQL("INSTALL ducklake");
      await conn.runSQL("LOAD ducklake");
      const limit =
         inliningLimit === undefined
            ? ""
            : `, DATA_INLINING_ROW_LIMIT ${inliningLimit}`;
      await conn.runSQL(
         `ATTACH 'ducklake:${join(dir, "catalog.ducklake")}' AS lake ` +
            `(DATA_PATH '${join(dir, "data")}/'${limit})`,
      );
      await conn.runSQL("CREATE SCHEMA lake.s");
      return conn;
   }

   const params = (mode: "create" | "replace") => ({
      destinationName: "lake",
      schemaName: "s",
      tableName: "t",
      mode,
      record: copyRecord,
      assertLockHeld: async () => undefined,
   });
   const ROWS = "(SELECT * FROM (VALUES (1, 'a'), (2, 'b')) AS v(id, label))";

   it("creates the table as Parquet, never inlined rows, and reports its count and columns", async () => {
      const conn = await attached();
      expect(await writeTableAs(conn, params("create"), ROWS)).toEqual({
         rowCount: 2,
         columns: [
            { name: "id", type: "INTEGER" },
            { name: "label", type: "VARCHAR" },
         ],
      });
      const files = await conn.runSQL(
         "SELECT data_file FROM ducklake_list_files('lake', 't', schema => 's')",
      );
      expect(files.rows.length).toBeGreaterThan(0);
   });

   it("flushes to Parquet the rows a catalog's own inlining limit would keep in it", async () => {
      const conn = await attached(10);
      expect((await writeTableAs(conn, params("create"), ROWS)).rowCount).toBe(
         2,
      );
      const files = await conn.runSQL(
         "SELECT data_file FROM ducklake_list_files('lake', 't', schema => 's')",
      );
      expect(files.rows.length).toBeGreaterThan(0);
   });

   it("refuses to create over a table that exists, as a 409, and replaces it when asked", async () => {
      const conn = await attached();
      await writeTableAs(conn, params("create"), ROWS);
      const conflict = await writeTableAs(conn, params("create"), ROWS).then(
         () => undefined,
         (e: unknown) => e,
      );
      expect(conflict).toBeInstanceOf(ConflictError);
      expect((conflict as Error).message).toBe(
         "Table 's.t' already exists in 'lake'.",
      );
      const replaced = await writeTableAs(
         conn,
         params("replace"),
         "(SELECT 9 AS id)",
      );
      expect(replaced).toEqual({
         rowCount: 1,
         columns: [{ name: "id", type: "INTEGER" }],
      });
   });

   it("throws a CommittedLoadError for a failure after the table was written, which `refused` never sees", async () => {
      const conn = await attached();
      const original = conn.runSQL.bind(conn);
      const spy = spyOn(conn, "runSQL").mockImplementation(((
         sql: string,
         ...rest: unknown[]
      ) =>
         sql.startsWith("SELECT count(*)")
            ? Promise.reject(
                 new Error(
                    "Out of Memory Error: failed to pin block of size 256.0 KiB",
                 ),
              )
            : (original as (...a: unknown[]) => unknown)(
                 sql,
                 ...rest,
              )) as never);
      const refused = () => new Error("refused");
      const error = await writeTableAs(
         conn,
         params("create"),
         ROWS,
         refused,
      ).then(
         () => undefined,
         (e: unknown) => e,
      );
      spy.mockRestore();
      expect(error).toBeInstanceOf(CommittedLoadError);
      expect((error as Error).message).toContain("failed to pin block");
      const stored = await conn.runSQL("SELECT count(*) AS n FROM lake.s.t");
      expect(Number(stored.rows[0].n)).toBe(2);
   });

   it("confirms the lock right before it commits, and a lost lock commits nothing", async () => {
      const conn = await attached();
      const lost = new Error("lock lost");
      await expect(
         writeTableAs(
            conn,
            {
               ...params("create"),
               assertLockHeld: async () => {
                  throw lost;
               },
            },
            ROWS,
         ),
      ).rejects.toBe(lost);
      const tables = await conn.runSQL(
         "SELECT count(*) AS n FROM duckdb_tables() WHERE database_name = 'lake' AND table_name = 't'",
      );
      expect(Number(tables.rows[0].n)).toBe(0);
   });

   it("throws what `refused` returns for a failed write, and the failure itself otherwise", async () => {
      const conn = await attached();
      const bad = "(SELECT CAST('x' AS INTEGER) AS id)";
      const mapped = new BadRequestError("mapped");
      await expect(
         writeTableAs(conn, params("create"), bad, () => mapped),
      ).rejects.toBe(mapped);
      await expect(
         writeTableAs(conn, params("create"), bad, () => null),
      ).rejects.toThrow(/Conversion Error/);
      await expect(writeTableAs(conn, params("create"), bad)).rejects.toThrow(
         /Conversion Error/,
      );
   });
});

describe("loadLayout: the objects' columns against the table's", () => {
   const stage = [
      { name: "id", type: "BIGINT" },
      { name: "v", type: "VARCHAR" },
   ];
   const table = [
      { name: "ID", type: "BIGINT" },
      { name: "v", type: "VARCHAR" },
      { name: "extra", type: "INTEGER" },
   ];
   const contract = (run: () => unknown): LoadRefusalError => {
      try {
         run();
      } catch (error) {
         expect(error).toBeInstanceOf(LoadRefusalError);
         expect((error as LoadRefusalError).reason).toBe(
            "LOAD_COLUMN_MISMATCH",
         );
         return error as LoadRefusalError;
      }
      throw new Error("expected a refusal");
   };

   it("matches columns and keys by case, and keeps the table's spelling", () => {
      const layout = loadLayout({ key: ["id"] }, stage, table);
      expect(layout.keys).toEqual(["ID"]);
      expect(layout.columns).toEqual([
         { name: "v", type: "VARCHAR", inStage: true, inTable: true },
         { name: "extra", type: "INTEGER", inStage: false, inTable: true },
      ]);
      expect(layout.added).toEqual([]);
   });

   it("creates every column of a table that does not exist, and adds a column an existing one lacks", () => {
      expect(loadLayout({ key: ["id"] }, stage, null).added).toEqual([]);
      const wider = [...stage, { name: "w", type: 'STRUCT("a b" INTEGER)' }];
      const layout = loadLayout({ key: ["id"] }, wider, table);
      expect(layout.added).toEqual([
         { name: "w", type: 'STRUCT("a b" INTEGER)' },
      ]);
      expect(layout.columns).toContainEqual({
         name: "w",
         type: 'STRUCT("a b" INTEGER)',
         inStage: true,
         inTable: false,
      });
   });

   it.each([
      ["TINYINT", "INTEGER", "kept"],
      ["INTEGER", "INTEGER", "kept"],
      ["BIGINT", "INTEGER", "widened"],
      ["UTINYINT", "UBIGINT", "kept"],
      ["UBIGINT", "UTINYINT", "widened"],
      ["UBIGINT", "INTEGER", "refused"],
      ["BIGINT", "UINTEGER", "widened"],
      ["FLOAT", "DOUBLE", "kept"],
      ["DOUBLE", "FLOAT", "widened"],
      ["DECIMAL(18,3)", "DECIMAL(18,3)", "kept"],
      ["DECIMAL(3,2)", "DECIMAL(7,2)", "kept"],
      ["DECIMAL(10,2)", "DECIMAL(18,3)", "kept"],
      ["DECIMAL(7,2)", "DECIMAL(3,2)", "widened"],
      ["DECIMAL(10,2)", "DECIMAL(10,3)", "refused"],
      ["INTEGER", "DOUBLE", "kept"],
      ["BIGINT", "DOUBLE", "refused"],
      ["UTINYINT", "INTEGER", "kept"],
      ["DOUBLE", "INTEGER", "widened"],
      ["INTEGER", "VARCHAR", "refused"],
      ["TIMESTAMP WITH TIME ZONE", "TIMESTAMP", "refused"],
      ["struct(A INTEGER)", "STRUCT(a INTEGER)", "kept"],
      ["STRUCT(a BIGINT)", "STRUCT(a INTEGER)", "refused"],
   ])("takes a %s load into a %s column: %s", (load, tableType, outcome) => {
      const run = (key = "id") =>
         loadLayout(
            { key: [key] },
            [
               { name: "id", type: "BIGINT" },
               { name: "x", type: load },
            ],
            [
               { name: "id", type: "BIGINT" },
               { name: "X", type: tableType },
            ],
         );
      if (outcome === "refused") {
         expect(contract(run).detail).toEqual({
            column: "X",
            tableType,
            loadType: load,
            violation: "type_change",
         });
         return;
      }
      const widened = outcome === "widened";
      const layout = run();
      expect(layout.retyped).toEqual(
         widened ? [{ name: "X", type: load }] : [],
      );
      expect(layout.columns).toContainEqual({
         name: "X",
         type: widened ? load : tableType,
         inStage: true,
         inTable: true,
      });
      // A widened key is compared at its new type too.
      expect(run("x").keyTypes).toEqual([widened ? load : tableType]);
   });

   it("refuses a key that is not a column of both sides", () => {
      expect(
         contract(() => loadLayout({ key: ["nope"] }, stage, table)).detail,
      ).toMatchObject({ column: "nope", violation: "missing_key" });
      expect(
         contract(() => loadLayout({ key: ["extra"] }, stage, table)).detail,
      ).toMatchObject({
         column: "extra",
         violation: "missing_key",
         tableType: "INTEGER",
      });
      expect(
         contract(() =>
            loadLayout(
               { key: ["w"] },
               [...stage, { name: "w", type: "INTEGER" }],
               table,
            ),
         ).detail,
      ).toMatchObject({
         column: "w",
         violation: "missing_key",
         loadType: "INTEGER",
      });
   });

   it("takes an integer, DATE or TIMESTAMP column as the cursor, and refuses anything else", () => {
      for (const [type, sql] of [
         ["BIGINT", 'max("c")::VARCHAR'],
         ["UBIGINT", 'max("c")::VARCHAR'],
         ["DATE", `strftime(max("c"), '%Y-%m-%d')`],
         ["TIMESTAMP", "%S.%f'"],
         ["TIMESTAMP_MS", "%S.%f'"],
         ["TIMESTAMP_NS", "%S.%n'"],
         ["TIMESTAMP WITH TIME ZONE", "AT TIME ZONE 'UTC'"],
      ]) {
         const layout = loadLayout(
            { key: ["id"], cursor: "c" },
            [...stage, { name: "c", type }],
            null,
         );
         expect(layout.cursor).toMatchObject({ name: "c", type });
         expect(layout.cursor!.maxSql).toContain(sql);
      }
      for (const type of [
         "VARCHAR",
         "DOUBLE",
         "DECIMAL(18,3)",
         "TIME",
         "BOOLEAN",
      ]) {
         expect(
            contract(() =>
               loadLayout(
                  { key: ["id"], cursor: "c" },
                  [...stage, { name: "c", type }],
                  null,
               ),
            ).detail,
         ).toMatchObject({
            column: "c",
            loadType: type,
            violation: "cursor_type",
         });
      }
      expect(
         contract(() => loadLayout({ key: ["id"], cursor: "c" }, stage, null))
            .detail,
      ).toMatchObject({ violation: "missing_cursor" });
   });

   it("refuses a NOT NULL column the objects lack, and lists the NOT NULL columns they carry", () => {
      const required = [
         { name: "ID", type: "BIGINT" },
         { name: "v", type: "VARCHAR", notNull: true },
         { name: "extra", type: "INTEGER", notNull: true },
      ];
      expect(
         contract(() => loadLayout({ key: ["id"] }, stage, required)).detail,
      ).toEqual({
         column: "extra",
         tableType: "INTEGER",
         loadType: null,
         violation: "not_null",
      });
      const layout = loadLayout({ key: ["id"] }, stage, [
         ...required.slice(0, 2),
         { name: "extra", type: "INTEGER" },
      ]);
      expect(layout.notNull).toEqual([
         { name: "v", type: "VARCHAR", inStage: true, inTable: true },
      ]);
      // A column the table does not have yet cannot be NOT NULL.
      expect(loadLayout({ key: ["id"] }, stage, null).notNull).toEqual([]);
   });

   it("refuses a key typed NULL as a NULL key, and reads a cursor typed NULL as holding no value", () => {
      expect(
         contract(() => loadLayout({ key: ["j"] }, stage, table, ["j"])).detail,
      ).toMatchObject({ column: "j", violation: "null_key" });
      expect(
         contract(() => loadLayout({ key: ["j"] }, stage, null, ["j"])).detail,
      ).toMatchObject({ violation: "null_key" });
      expect(
         loadLayout({ key: ["id"], cursor: "j" }, stage, null, ["J"]).cursor,
      ).toEqual({
         name: "J",
         type: undefined,
         maxSql: "NULL",
         comparable: false,
      });
      expect(
         loadLayout(
            { key: ["id"], cursor: "j" },
            stage,
            [...table, { name: "J", type: "TIMESTAMP" }],
            ["j"],
         ).cursor,
      ).toEqual({
         name: "J",
         type: "TIMESTAMP",
         maxSql: "NULL",
         comparable: false,
      });
      expect(
         contract(() =>
            loadLayout(
               { key: ["id"], cursor: "j" },
               stage,
               [...table, { name: "j", type: "VARCHAR" }],
               ["j"],
            ),
         ).detail,
      ).toMatchObject({ column: "j", violation: "cursor_type" });
      expect(
         contract(() =>
            loadLayout({ key: ["id"], cursor: "nope" }, stage, table, ["j"]),
         ).detail,
      ).toMatchObject({ violation: "missing_cursor" });
   });

   it("marks a cursor comparable only when the objects and the table both have the column", () => {
      const withCursor = [...stage, { name: "c", type: "BIGINT" }];
      const stored = [...table, { name: "C", type: "BIGINT" }];
      expect(
         loadLayout({ key: ["id"], cursor: "c" }, withCursor, stored).cursor,
      ).toMatchObject({ comparable: true });
      expect(
         loadLayout({ key: ["id"], cursor: "c" }, withCursor, table).cursor,
      ).toMatchObject({ comparable: false });
      expect(
         loadLayout({ key: ["id"], cursor: "c" }, withCursor, null).cursor,
      ).toMatchObject({ comparable: false });
   });

   it("refuses, under missingColumns refuse, a table column the objects lack, and writes NULL for it otherwise", () => {
      expect(
         contract(() =>
            loadLayout({ key: ["id"], missingColumns: "refuse" }, stage, table),
         ).detail,
      ).toEqual({
         column: "extra",
         tableType: "INTEGER",
         loadType: null,
         violation: "missing_column",
      });
      for (const missingColumns of [undefined, "write_null" as const]) {
         expect(
            loadLayout({ key: ["id"], missingColumns }, stage, table).columns,
         ).toContainEqual({
            name: "extra",
            type: "INTEGER",
            inStage: false,
            inTable: true,
         });
      }
      // A table that does not exist has no column to miss, and a column the objects type NULL is one they have.
      expect(
         loadLayout({ key: ["id"], missingColumns: "refuse" }, stage, null),
      ).toBeDefined();
      expect(
         loadLayout({ key: ["id"], missingColumns: "refuse" }, stage, table, [
            "extra",
         ]),
      ).toBeDefined();
      // A key the objects lack is still a missing key.
      expect(
         contract(() =>
            loadLayout(
               { key: ["extra"], missingColumns: "refuse" },
               stage,
               table,
            ),
         ).detail,
      ).toMatchObject({ violation: "missing_key" });
   });

   it("refuses, under missingColumns refuse, a table column that some object lacks though the stage has it, and not for a column the table lacks", () => {
      const withExtra = [...stage, { name: "extra", type: "INTEGER" }];
      expect(
         contract(() =>
            loadLayout(
               { key: ["id"], missingColumns: "refuse" },
               withExtra,
               table,
               [],
               ["extra"],
            ),
         ).detail,
      ).toEqual({
         column: "extra",
         tableType: "INTEGER",
         loadType: null,
         violation: "missing_column",
      });
      // Without refuse the column is written, NULL for the keys of the object that lacks it.
      expect(
         loadLayout({ key: ["id"] }, withExtra, table, [], ["extra"]),
      ).toBeDefined();
      // A column the table does not have, or a table that does not exist, has nothing to miss.
      expect(
         loadLayout(
            { key: ["id"], missingColumns: "refuse" },
            withExtra,
            table.filter((c) => c.name !== "extra"),
            [],
            ["extra"],
         ),
      ).toBeDefined();
      expect(
         loadLayout(
            { key: ["id"], missingColumns: "refuse" },
            withExtra,
            null,
            [],
            ["extra"],
         ),
      ).toBeDefined();
   });

   it("settles a scope on a column of both sides that is a string, an integer or a DATE, in the table's spelling and type", () => {
      for (const type of ["VARCHAR", "INTEGER", "UBIGINT", "DATE"]) {
         const layout = loadLayout(
            { key: ["id"], scope: { column: "r", values: ["a"] } },
            [...stage, { name: "r", type }],
            [...table, { name: "R", type }],
         );
         expect(layout.scope).toEqual({ name: "R", type, values: ["a"] });
      }
      expect(
         loadLayout(
            { key: ["id"], scope: { column: "r", values: ["a"] } },
            [...stage, { name: "r", type: "DATE" }],
            null,
         ).scope,
      ).toEqual({ name: "r", type: "DATE", values: ["a"] });
      // The type a widening gives the column is the one the values are cast to.
      expect(
         loadLayout(
            { key: ["id"], scope: { column: "r", values: ["1"] } },
            [...stage, { name: "r", type: "BIGINT" }],
            [...table, { name: "r", type: "INTEGER" }],
         ).scope,
      ).toMatchObject({ type: "BIGINT" });
   });

   it("refuses a scope column the objects or the table lack, and one that is neither a string, an integer nor a DATE", () => {
      const scoped = (stageType: string, tableType = stageType) =>
         contract(() =>
            loadLayout(
               { key: ["id"], scope: { column: "r", values: ["a"] } },
               [...stage, { name: "r", type: stageType }],
               [...table, { name: "r", type: tableType }],
            ),
         ).detail;
      expect(
         contract(() =>
            loadLayout(
               { key: ["id"], scope: { column: "nope", values: ["a"] } },
               stage,
               table,
            ),
         ).detail,
      ).toMatchObject({ column: "nope", violation: "scope_column" });
      expect(
         contract(() =>
            loadLayout(
               { key: ["id"], scope: { column: "extra", values: ["a"] } },
               stage,
               table,
            ),
         ).detail,
      ).toMatchObject({ column: "extra", violation: "scope_column" });
      expect(
         contract(() =>
            loadLayout(
               { key: ["id"], scope: { column: "r", values: ["a"] } },
               [...stage, { name: "r", type: "VARCHAR" }],
               table,
            ),
         ).detail,
      ).toMatchObject({ column: "r", violation: "scope_column" });
      for (const type of [
         "FLOAT",
         "DOUBLE",
         "BOOLEAN",
         "TIMESTAMP",
         "DECIMAL(9,2)",
         "BLOB",
      ]) {
         expect(scoped(type)).toMatchObject({
            column: "r",
            tableType: type,
            loadType: type,
            violation: "scope_column",
         });
      }
   });

   it("refuses a table column named like the load's own helper columns, whatever its case", () => {
      for (const name of ["__publisher_present", "__PUBLISHER_present"]) {
         expect(
            contract(() =>
               loadLayout({ key: ["id"] }, stage, [
                  ...table,
                  { name, type: "INTEGER" },
               ]),
            ).detail,
         ).toMatchObject({ column: name, violation: "reserved_name" });
      }
   });
});

describe("notNullViolation: DuckDB's NOT NULL refusal as the load's own", () => {
   it("names the column of a Constraint Error, whatever the table's spelling", () => {
      const refusal = notNullViolation(
         new Error("Constraint Error: NOT NULL constraint failed: t.Req"),
      );
      expect(refusal).toBeInstanceOf(LoadRefusalError);
      expect(refusal?.reason).toBe("LOAD_COLUMN_MISMATCH");
      expect(refusal?.detail).toEqual({
         column: "Req",
         tableType: null,
         loadType: null,
         violation: "not_null",
      });
   });

   it("reads a column named with a space, a quote or a dot, after the table's name", () => {
      for (const column of ["my col", 'q"x', "a.b"]) {
         expect(
            notNullViolation(
               new Error(
                  `Constraint Error: NOT NULL constraint failed: t.${column}`,
               ),
            )?.detail,
         ).toMatchObject({ column, violation: "not_null" });
      }
   });

   it("is null for any other failure", () => {
      expect(notNullViolation(new Error("Catalog Error: nope"))).toBeNull();
      expect(notNullViolation("NOT NULL constraint failed: t.a")).toBeNull();
   });
});

/** A schema of the object at `uri` from `[name, childCount, logicalType?, physicalType?]` rows, root first. */
const shapeAt = (
   uri: string,
   ...elements: [string, number, string?, string?][]
) => ({
   names: elements.map(([name]) => name),
   kids: elements.map(([, kids]) => kids),
   kinds: elements.map(([, , kind]) => kind ?? null),
   types: elements.map(([, , , type]) => type ?? ""),
   uri,
});

describe("sourceColumns: the columns the objects' schemas hold", () => {
   const shape = (...elements: [string, number, string?, string?][]) =>
      shapeAt("o.parquet", ...elements);
   const contract = (run: () => unknown) => {
      try {
         run();
      } catch (error) {
         expect(error).toBeInstanceOf(LoadRefusalError);
         return (error as LoadRefusalError).detail;
      }
      throw new Error("expected a refusal");
   };

   it("skips the fields of a struct and the elements of a list", () => {
      // root, id, st { x, y { z } }, l [ element ], last
      expect(
         sourceColumns([
            shape(
               ["root", 4],
               ["id", 0],
               ["st", 2],
               ["x", 0],
               ["y", 1],
               ["z", 0],
               ["l", 1],
               ["list", 1],
               ["element", 0],
               ["last", 0],
            ),
         ]).columns,
      ).toEqual(["id", "st", "l", "last"]);
   });

   // DuckDB spells a column of no type `UNKNOWN`; pyarrow's `null()` is
   // written as a NullType() logical type, which `parquet_schema` reports so.
   it.each(["UNKNOWN", "NullType()"])(
      "joins the columns of every schema, and drops one typed NULL (%s) in all of them",
      (nullType) => {
         expect(
            sourceColumns([
               shape(["root", 2], ["id", 0], ["gone", 0, nullType]),
               shape(["root", 3], ["id", 0], ["gone", 0, nullType], ["v", 0]),
            ]),
         ).toEqual({
            columns: ["id", "v"],
            nullTyped: ["gone"],
            partial: ["v"],
         });
         // Typed in one object, NULL in another: the column stays.
         expect(
            sourceColumns([
               shape(["root", 2], ["id", 0], ["x", 0, nullType]),
               shape(["root", 2], ["id", 0], ["x", 0]),
            ]),
         ).toEqual({ columns: ["id", "x"], nullTyped: [], partial: [] });
      },
   );

   it("names the columns some schema lacks, whatever its type in the others", () => {
      expect(
         sourceColumns([
            shape(["root", 3], ["id", 0], ["v", 0], ["gone", 0, "UNKNOWN"]),
            shape(["root", 1], ["id", 0]),
            shape(["root", 2], ["id", 0], ["w", 0]),
         ]),
      ).toEqual({
         columns: ["id", "v", "w"],
         nullTyped: ["gone"],
         partial: ["v", "gone", "w"],
      });
      expect(sourceColumns([shape(["root", 2], ["id", 0], ["v", 0])])).toEqual({
         columns: ["id", "v"],
         nullTyped: [],
         partial: [],
      });
   });

   it("refuses objects that leave no column: none at all, or only ones typed NULL", () => {
      expect(contract(() => sourceColumns([shape(["root", 0])]))).toEqual({
         column: "",
         tableType: null,
         loadType: null,
         violation: "no_columns",
      });
      expect(
         contract(() =>
            sourceColumns([shape(["root", 1], ["x", 0, "NullType()"])]),
         ),
      ).toMatchObject({ violation: "no_columns" });
      expect(contract(() => sourceColumns([]))).toMatchObject({
         violation: "no_columns",
      });
   });

   it("refuses names the load reserves, a NUL, and names that differ only by case", () => {
      for (const name of [
         "__publisher_x",
         "__PUBLISHER_x",
         "file_row_number",
         "ROWID",
         "a\0b",
      ]) {
         expect(
            contract(() => sourceColumns([shape(["root", 1], [name, 0])])),
         ).toMatchObject({ column: name, violation: "reserved_name" });
      }
      // Within one schema, and across two.
      expect(
         contract(() =>
            sourceColumns([shape(["root", 2], ["a", 0], ["A", 0])]),
         ),
      ).toMatchObject({ column: "a", violation: "case_collision" });
      expect(
         contract(() =>
            sourceColumns([
               shape(["root", 1], ["Id", 0]),
               shape(["root", 1], ["id", 0]),
            ]),
         ),
      ).toMatchObject({ column: "id", violation: "case_collision" });
      // A name repeated within one schema.
      expect(
         contract(() =>
            sourceColumns([shape(["root", 2], ["a", 0], ["a", 0])]),
         ),
      ).toMatchObject({ violation: "case_collision" });
   });

   it.each(["UNKNOWN", "NullType()"])(
      "refuses a column typed NULL (%s) that differs only by case from a populated one",
      (nullType) => {
         expect(
            contract(() =>
               sourceColumns([
                  shape(["root", 2], ["a", 0, nullType], ["A", 0]),
               ]),
            ),
         ).toMatchObject({ column: "a", violation: "case_collision" });
      },
   );

   it("does not take a nested field's name for a column's", () => {
      expect(
         sourceColumns([shape(["root", 2], ["id", 0], ["st", 1], ["ID", 0])])
            .columns,
      ).toEqual(["id", "st"]);
   });
});

describe("typeVariants: the columns the objects type in more than one way", () => {
   const objects = (type: string | undefined, uri: string, kind?: string) =>
      shapeAt(
         uri,
         ["root", 2],
         ["id", 0, undefined, "INT64"],
         ["k", 0, kind, type],
      );

   it("names one object of each distinct type of a column", () => {
      expect(
         typeVariants([
            objects("INT64", "a.parquet"),
            objects("DOUBLE", "b.parquet"),
            objects("DOUBLE", "c.parquet"),
         ]),
      ).toEqual(new Map([["k", ["a.parquet", "b.parquet"]]]));
   });

   it("names nothing when every object types its columns alike", () => {
      expect(
         typeVariants([
            objects("INT64", "a.parquet"),
            objects("INT64", "b.parquet"),
         ]),
      ).toEqual(new Map());
   });

   it("does not count a column typed NULL as a type of its own", () => {
      expect(
         typeVariants([
            objects("INT64", "a.parquet"),
            objects("INT32", "b.parquet", "NullType()"),
            objects(undefined, "c.parquet", "UNKNOWN"),
         ]),
      ).toEqual(new Map());
   });

   it("tells a nested column's types apart by what is inside it", () => {
      const nested = (inner: string, uri: string) =>
         shapeAt(uri, ["root", 1], ["st", 1], ["x", 0, undefined, inner]);
      expect(
         typeVariants([
            nested("INT32", "a.parquet"),
            nested("INT64", "b.parquet"),
         ]),
      ).toEqual(new Map([["st", ["a.parquet", "b.parquet"]]]));
   });
});

describe("mergeStatements: the plan joins on plain equality", () => {
   const v = { name: "v", type: "VARCHAR", inStage: true, inTable: true };
   const columns = [v];
   const statements = (mode: "merge" | "replace") =>
      mergeStatements({ target: "t", mode, keys: ["id"], columns });

   it("joins the stage to the table with `=` alone, and matches NULLs only in the delete", () => {
      for (const mode of ["merge", "replace"] as const) {
         const { changes, delete: del, insert } = statements(mode);
         const text = changes.join("\n");
         expect(text).toContain('__s."id" = __t."id"');
         expect(text).not.toMatch(/IS NULL/);
         expect(insert).not.toMatch(/IS NULL/);
         expect(del).toContain('__t."id" IS NULL AND __s."id" IS NULL');
      }
   });

   it("inserts through a semi join over the changed keys, not an EXISTS that DuckDB decorrelates into a delim join", () => {
      for (const mode of ["merge", "replace"] as const) {
         const { insert } = statements(mode);
         expect(insert).toContain("SEMI JOIN");
         expect(insert).not.toContain("EXISTS");
      }
   });

   it("plans a merge from the stage's side and a replace over both sides", () => {
      const [merge, replace] = [statements("merge"), statements("replace")];
      expect(merge.changes[0]).toContain("LEFT JOIN");
      expect(merge.changes[0]).not.toContain("'deleted'");
      expect(replace.changes[0]).toContain("FULL JOIN");
      expect(replace.changes[0]).toContain("'deleted'");
   });

   it("inserts every table column, a NULL in the select list for each the objects lack, so a DEFAULT never fills one", () => {
      const { insert } = mergeStatements({
         target: "t",
         mode: "merge",
         keys: ["id"],
         columns: [
            { name: "old", type: "INTEGER", inStage: false, inTable: true },
            v,
         ],
      });
      expect(insert).toStartWith(
         'INSERT INTO t ("id", "old", "v") SELECT __s."id", NULL, __s."v" FROM',
      );
   });

   it("compares a column the objects lack, and one the table lacks, as NULL", () => {
      const { changes } = mergeStatements({
         target: "t",
         mode: "merge",
         keys: ["id"],
         columns: [
            { name: "old", type: "INTEGER", inStage: false, inTable: true },
            { name: "new", type: "INTEGER", inStage: true, inTable: false },
         ],
      });
      const text = changes.join("\n");
      expect(text).toContain('__t."old" IS DISTINCT FROM NULL');
      expect(text).toContain('NULL IS DISTINCT FROM __s."new"');
   });

   it("settles the keys in a pass that names no compared column, and adds each group's changed keys straight to the changes unless already there", () => {
      const [a, b, c] = ["a", "b", "c"].map((name) => ({
         ...v,
         name,
      }));
      const { changes } = mergeStatements({
         target: "t",
         mode: "replace",
         keys: ["id"],
         columns: [a, b, c],
         groups: [[a, b], [c]],
      });
      const [keys, first, second] = changes;
      expect(changes).toHaveLength(3);
      expect(keys).toStartWith('CREATE TEMP TABLE "__publisher_changes"');
      expect(keys).not.toMatch(/"[abc]"/);
      expect(first).toStartWith('INSERT INTO "__publisher_changes"');
      expect(first).toContain('__t."a" IS DISTINCT FROM __s."a" OR __t."b"');
      expect(first).not.toContain('"c"');
      expect(second).toStartWith('INSERT INTO "__publisher_changes"');
      expect(second).toContain('__t."c" IS DISTINCT FROM __s."c"');
      expect(second).not.toMatch(/"[ab]"/);
      for (const pass of [first, second]) {
         expect(pass).toContain(
            'AND NOT EXISTS (SELECT 1 FROM "__publisher_changes" AS __c WHERE __c."id" = __s."id")',
         );
         expect(pass).not.toContain("__publisher_diff");
      }
   });

   describe("under a scope", () => {
      const scope = { name: "region", type: "VARCHAR", values: ["a", "it's"] };
      const scoped = (mode: "merge" | "replace" = "replace") =>
         mergeStatements({ target: "t", mode, keys: ["id"], columns, scope });
      const inScope = `IN (CAST('a' AS VARCHAR), CAST('it''s' AS VARCHAR))`;

      it("matches keys against the whole table, and lets only a stored key the stage lacks be deleted when it is in scope", () => {
         const { changes, delete: del } = scoped();
         expect(changes[0]).toContain('__s."id" = __t."id"');
         // The table side carries whether each row is in scope; it is never filtered by it.
         expect(changes[0]).toContain(
            `coalesce("region" ${inScope}, FALSE) AS __publisher_scoped`,
         );
         expect(changes[0]).not.toMatch(/FROM t WHERE/);
         expect(changes[0]).toContain("FILTER (WHERE __t.__publisher_scoped)");
         expect(del).toContain(
            `(__s.__publisher_status <> 'deleted' OR __t."region" ${inScope})`,
         );
      });

      it("leaves the statements as they are without a scope", () => {
         const plain = statements("replace");
         expect(plain.changes.join("\n")).not.toContain("__publisher_scoped");
         expect(plain.delete).not.toContain("IN (CAST");
      });
   });

   describe("when stale keys are protected", () => {
      it("drops a stale key from the deleted keys of a replace, after the keys pass and before any compare", () => {
         const { changes } = mergeStatements({
            target: "t",
            mode: "replace",
            keys: ["id"],
            columns,
            protectStale: true,
         });
         expect(changes).toHaveLength(3);
         expect(changes[1]).toStartWith('DELETE FROM "__publisher_changes"');
         expect(changes[1]).toContain("'deleted'");
         expect(changes[1]).toContain('FROM "__publisher_stale"');
         expect(changes[2]).toStartWith('INSERT INTO "__publisher_changes"');
      });

      it("adds nothing to a merge, which deletes no key", () => {
         expect(
            mergeStatements({
               target: "t",
               mode: "merge",
               keys: ["id"],
               columns,
               protectStale: true,
            }).changes,
         ).toHaveLength(2);
      });
   });

   it("compares every column in one group by default, and none when there is no column", () => {
      expect(statements("merge").changes).toHaveLength(2);
      const keysOnly = mergeStatements({
         target: "t",
         mode: "merge",
         keys: ["id"],
         columns: [],
      });
      expect(keysOnly.changes).toHaveLength(1);
   });
});

describe("comparePasses: a keyless compare's passes from its bytes", () => {
   it("is one pass, with no filter, when both sides' rows fit the budget", () => {
      expect(comparePasses(40, 10, 400)).toBe(1);
      expect(comparePasses(40, 10, 10_000)).toBe(1);
      expect(comparePasses(0, 0, 1)).toBe(1);
   });

   it("is the rows' bytes over the budget, rounded up", () => {
      expect(comparePasses(40, 10, 399)).toBe(2);
      expect(comparePasses(40, 10, 100)).toBe(4);
      expect(comparePasses(40, 10, 1)).toBe(400);
   });
});

describe("packColumnGroups: columns into compare passes within a budget", () => {
   const sized = (...bytes: number[]) =>
      bytes.map((b, i) => ({ column: `c${i}`, bytes: b }));

   it("keeps every column in one group when both sides of the rows fit", () => {
      expect(packColumnGroups(sized(8, 8, 8), 8, 100, 7200)).toEqual([
         ["c0", "c1", "c2"],
      ]);
   });

   it("counts the keys and both sides of every row against each group, and the changes' keys once", () => {
      // 100 rows × 2 sides × (8 key + 16) + 100 × 8 key = 5600 bytes a group of two 8-byte columns.
      expect(packColumnGroups(sized(8, 8, 8, 8), 8, 100, 5600)).toEqual([
         ["c0", "c1"],
         ["c2", "c3"],
      ]);
      expect(packColumnGroups(sized(8, 8, 8, 8), 8, 100, 5599)).toEqual([
         ["c0"],
         ["c1"],
         ["c2"],
         ["c3"],
      ]);
   });

   it("fills the widest columns first, so mixed widths take few passes, and keeps each group in the columns' order", () => {
      // Budget for a key and 24 bytes: the two 16s cannot share a group, and each takes an 8.
      expect(packColumnGroups(sized(8, 16, 8, 16), 0, 10, 10 * 2 * 24)).toEqual(
         [
            ["c0", "c1"],
            ["c2", "c3"],
         ],
      );
   });

   it("gives a column that exceeds the budget alone a group of its own, and packs the rest around it", () => {
      expect(packColumnGroups(sized(8, 500, 8), 8, 100, 5600)).toEqual([
         ["c1"],
         ["c0", "c2"],
      ]);
   });

   it("takes no group for no column, and one group when there are no rows", () => {
      expect(packColumnGroups([], 8, 100, 1)).toEqual([]);
      expect(packColumnGroups(sized(8, 8), 8, 0, 1)).toEqual([["c0", "c1"]]);
   });
});

describe("typeBytes: a column's width in a join's hash table", () => {
   it.each([
      ["BIGINT", 8],
      ["TIMESTAMP WITH TIME ZONE", 8],
      ["DECIMAL(18,3)", 8],
      ["HUGEINT", 16],
      ["UHUGEINT", 16],
      ["UUID", 16],
      ["INTERVAL", 16],
      ["DECIMAL(19,2)", 16],
      ["DECIMAL(38,10)", 16],
      ["VARCHAR", 32],
      ["STRUCT(a INTEGER)", 32],
   ])("counts %s at %d bytes", (type, bytes) => {
      expect(typeBytes(type)).toBe(bytes);
   });
});

describe("parquetRowBytes: a column's bytes per row from the footers", () => {
   let db: TempDuckDB | undefined;
   afterEach(async () => {
      await db?.dispose();
      db = undefined;
   });

   it("sums a nested column's leaves, folds names, and does not hand a column the leaves of one whose name starts with its own", async () => {
      db = openTempDuckDB("parquet-row-bytes-", "row_bytes");
      const file = join(db.dir, "o.parquet");
      await db.connection.runSQL(
         `COPY (SELECT i AS a, 'abc' || i AS "a, b", {'x': i, 'y': i} AS st, i AS "Mixed" FROM range(1000) t(i)) TO '${file}' (FORMAT parquet)`,
      );
      const bytes = await parquetRowBytes(
         db.connection,
         [file],
         ["a", "a, b", "st", "mixed", "absent"],
         1000,
      );
      expect([...bytes.keys()].sort()).toEqual(["a", "a, b", "mixed", "st"]);
      // A BIGINT is about 8 bytes a row, and `st` holds two of them.
      expect(bytes.get("a")).toBeGreaterThan(7);
      expect(bytes.get("a")).toBeLessThan(9);
      expect(bytes.get("mixed")).toBeCloseTo(bytes.get("a")!, 0);
      expect(bytes.get("st")).toBeGreaterThan(15);
      expect(bytes.get("a, b")).toBeGreaterThan(9);
   });
});

describe("checking a commit's files", () => {
   let lake: ReturnType<typeof createIsolatedBuildSession> | undefined;
   let stub: StubS3 | undefined;
   afterEach(async () => {
      await stub?.close();
      stub = undefined;
      if (!lake) return;
      await lake.dispose();
      lake = undefined;
   });

   /** A file catalog holding `inserts` data files of table `t`, and the absolute path of each. */
   async function lakeWithFiles(inserts: number) {
      lake = createIsolatedBuildSession("check_files");
      const { session, workDir } = lake;
      await session.runSQL("INSTALL ducklake");
      await session.runSQL("LOAD ducklake");
      await session.runSQL(
         `ATTACH 'ducklake:${join(workDir, "catalog.ducklake")}' AS lake ` +
            `(DATA_PATH '${join(workDir, "data")}/', METADATA_SCHEMA 'lakemeta', DATA_INLINING_ROW_LIMIT 0)`,
      );
      await session.runSQL("CREATE SCHEMA lake.s");
      await session.runSQL("CREATE TABLE lake.s.t (id INTEGER)");
      for (let i = 0; i < inserts; i++) {
         await session.runSQL(`INSERT INTO lake.s.t VALUES (${i})`);
      }
      const listed = (await session.runSQL(
         "SELECT data_file FROM ducklake_list_files('lake', 't', schema => 's')",
      )) as unknown as { rows: { data_file: string }[] };
      return { session, absolute: listed.rows.map((r) => r.data_file) };
   }

   const params = { destinationName: "lake", schemaName: "s", tableName: "t" };

   describe("checkTableFiles", () => {
      it("is present for files that are on disk, named by their relative path", async () => {
         const { session, absolute } = await lakeWithFiles(2);
         expect(absolute).toHaveLength(2);
         const files = absolute.map((f) => ({ path: path.basename(f) }));
         expect(await checkTableFiles(session, { ...params, files })).toBe(
            "present",
         );
      });

      it("throws, rather than answering present, for a path it cannot resolve to a live file", async () => {
         const { session, absolute } = await lakeWithFiles(2);
         const known = path.basename(absolute[0]);
         for (const files of [
            [{ path: "ducklake-not-a-file.parquet" }],
            [{ path: known }, { path: "ducklake-not-a-file.parquet" }],
         ]) {
            await expect(
               checkTableFiles(session, { ...params, files }),
            ).rejects.toThrow(/ducklake-not-a-file\.parquet/);
         }
      });

      it("is missing when one of them is gone", async () => {
         const { session, absolute } = await lakeWithFiles(2);
         fs.rmSync(absolute[0]);
         const files = absolute.map((f) => ({ path: path.basename(f) }));
         expect(await checkTableFiles(session, { ...params, files })).toBe(
            "missing",
         );
      });
   });

   describe("checkFilesPresent", () => {
      it("opens no session when there is nothing to check", async () => {
         // The destination cannot be attached, so a session would throw.
         expect(
            await checkFilesPresent({
               ...params,
               destinationConnection: dest,
               files: [],
            }),
         ).toBe("present");
      });
   });

   describe("filesPresent, on object storage", () => {
      async function s3Session(
         objects: Record<string, 200 | 403 | 404 | 500 | "hang">,
      ) {
         stub = await startStubS3(objects);
         lake = createIsolatedBuildSession("check_files_s3");
         const { session } = lake;
         await installAndLoadExtension(session, "httpfs");
         await session.runSQL(
            `CREATE SECRET stub (TYPE s3, KEY_ID 'k', SECRET 's', REGION 'us-east-1', ENDPOINT '${stub.endpoint}', URL_STYLE 'path', USE_SSL false)`,
         );
         return session;
      }

      it("asks storage with HEAD only, for each file", async () => {
         const session = await s3Session({
            "/b/a.parquet": 200,
            "/b/c.parquet": 200,
         });
         expect(
            await filesPresent(session, [
               "s3://b/a.parquet",
               "s3://b/c.parquet",
            ]),
         ).toBe("present");
         expect([...stub!.requests].sort()).toEqual([
            "HEAD /b/a.parquet",
            "HEAD /b/c.parquet",
         ]);
      });

      it("is missing for a 404", async () => {
         const session = await s3Session({ "/b/a.parquet": 200 });
         expect(
            await filesPresent(session, [
               "s3://b/a.parquet",
               "s3://b/gone.parquet",
            ]),
         ).toBe("missing");
      });

      it.each([
         ["a 403", 403],
         ["a 500", 500],
      ] as const)(
         "rejects for %s, which cannot confirm the file",
         async (_, status) => {
            const session = await s3Session({ "/b/a.parquet": status });
            await expect(
               filesPresent(session, ["s3://b/a.parquet"]),
            ).rejects.toThrow();
         },
      );

      it("rejects a hung store within 25 seconds, and restores the session's HTTP settings", async () => {
         const session = await s3Session({ "/b/a.parquet": "hang" });
         const read = async (name: string) =>
            String(
               (
                  (await session.runSQL(
                     `SELECT value FROM duckdb_settings() WHERE name = '${name}'`,
                  )) as unknown as { rows: { value: string }[] }
               ).rows[0].value,
            );
         const before = [
            await read("http_timeout"),
            await read("http_retries"),
         ];
         const started = Date.now();
         await expect(
            filesPresent(session, ["s3://b/a.parquet"]),
         ).rejects.toThrow();
         expect(Date.now() - started).toBeLessThan(25_000);
         expect([
            await read("http_timeout"),
            await read("http_retries"),
         ]).toEqual(before);
      }, 60_000);
   });
});

describe("a delete that finds a table file unreadable", () => {
   const FILE = "main/t/ducklake-0198e1a2-7c3b-7d11-9a4e-5b6f7a8b9c0d.parquet";
   // DuckDB's messages for a DELETE from a DuckLake table, by store.
   const said = {
      local: `IO Error: Cannot open file "/data/${FILE}": No such file or directory`,
      s3: `HTTP Error: HTTP GET error reading 's3://b/p/${FILE}' (HTTP 404 Not Found)\n\nNoSuchKey: m`,
      gcs: `HTTP Error: HTTP GET error reading 'gs://b/p/${FILE}' (HTTP 404 Not Found)`,
      azure: `IO Error: AzureBlobStorageFileSystem Read to 'az://b/p/${FILE}' failed with BlobNotFound Reason Phrase: The specified blob does not exist.`,
      dfs: `IO Error: AzureDfsStorageFileSystem Read to 'abfss://b@a.dfs.core.windows.net/${FILE}' failed with  Reason Phrase: The specified path does not exist.`,
      garbage: `Invalid Input Error: No magic bytes found at end of file '/data/${FILE}'`,
      empty: `Invalid Input Error: File '/data/${FILE}' too small to be a Parquet file`,
   };

   it("is one for a file that is gone or is not Parquet", () => {
      for (const [store, message] of Object.entries(said)) {
         expect([store, tableFileUnreadable(new Error(message))]).toEqual([
            store,
            true,
         ]);
      }
   });

   it("is not one for a refused credential, a store that does not answer, a missing container, or a file that is not the table's", () => {
      for (const message of [
         said.s3.replace("404 Not Found", "403 Forbidden"),
         said.gcs.replace("404 Not Found", "503 Service Unavailable"),
         `IO Error: AzureBlobStorageFileSystem Read to 'az://b/p/${FILE}' failed with AuthorizationFailure Reason Phrase: This request is not authorized to perform this operation.`,
         `IO Error: AzureBlobStorageFileSystem Read to 'az://b/p/${FILE}' failed with ContainerNotFound Reason Phrase: The specified container does not exist.`,
         `IO Error: Cannot open file "/tmp/spill-0.tmp": No such file or directory`,
         "TransactionContext Error: Transaction conflict - attempting to drop table",
         // What a path says is not what the store says.
         ...["BlobNotFound", "PathNotFound", "HTTP 404", "404 (Not Found)"].map(
            (word) =>
               `HTTP Error: HTTP GET error reading 's3://b/${word}/${FILE}' (HTTP 403 Forbidden)`,
         ),
         `IO Error: Could not read "/data/No such file or directory/${FILE}": Input/output error`,
      ]) {
         expect([message, tableFileUnreadable(new Error(message))]).toEqual([
            message,
            false,
         ]);
      }
      expect(tableFileUnreadable(said.local)).toBe(false);
   });
});

describe("a read that finds a table file gone", () => {
   const OBJECTS = ["gs://b/p/a.parquet"];
   const FILE = "ducklake-0198e1a2-7c3b-7d11-9a4e-5b6f7a8b9c0d.parquet";
   const local = `IO Error: Cannot open file "/data/s/t/${FILE}": No such file or directory`;

   it("is a missing table file for a local path, and for a store's 404", () => {
      expect(tableFileMissing(new Error(local), OBJECTS)).toBe(true);
      expect(
         tableFileMissing(
            new Error(
               `HTTP Error: HTTP GET error on 'https://s3.example/b/${FILE}' (HTTP 404)`,
            ),
            OBJECTS,
         ),
      ).toBe(true);
   });

   it("is one for a delete file, and for S3's single-quoted read error", () => {
      for (const message of [
         `HTTP Error: HTTP GET error reading 's3://b/s/t/${FILE.replace(".parquet", "-delete.parquet")}' in region 'us-east-1' (HTTP 404 Not Found)`,
         `IO Error: Cannot open file '/data/s/t/${FILE}': No such file or directory`,
      ]) {
         expect(tableFileMissing(new Error(message), OBJECTS)).toBe(true);
      }
   });

   it("is not one for a 404 that names no table file", () => {
      for (const message of [
         "HTTP Error: HTTP GET error on 'https://s3.example/b/' (HTTP 404)",
         "IO Error: No files found that match the pattern",
         "HTTP Error: Unable to connect to URL (HTTP 404 Not Found)",
         `HTTP Error: HTTP GET error on 's3://b/other/x.parquet' (HTTP 404)`,
      ]) {
         expect([
            message,
            tableFileMissing(new Error(message), OBJECTS),
         ]).toEqual([message, false]);
      }
   });

   it("is never one for a commit whose outcome is unknown, whatever its cause names", () => {
      expect(
         tableFileMissing(
            new CommitOutcomeUnknownError(new Error(local), 3),
            OBJECTS,
         ),
      ).toBe(false);
   });

   it("is not one when it names an object of the request, which is a 422", () => {
      expect(
         tableFileMissing(
            new Error(
               'IO Error: Cannot open file "gs://b/p/a.parquet": No such file or directory',
            ),
            OBJECTS,
         ),
      ).toBe(false);
      expect(
         tableFileMissing(
            new Error(
               "HTTP Error: HTTP GET error on 'gs://b/p/a.parquet' (HTTP 404)",
            ),
            OBJECTS,
         ),
      ).toBe(false);
   });

   it("is not one for a spill file, a refused credential, or a failure that is no Error", () => {
      expect(
         tableFileMissing(
            new Error(
               'IO Error: Cannot open file "/tmp/duckdb_temp_storage-0.tmp": No such file or directory',
            ),
            OBJECTS,
         ),
      ).toBe(false);
      expect(
         tableFileMissing(
            new Error("HTTP Error: HTTP GET error on 'x' (HTTP 403)"),
            OBJECTS,
         ),
      ).toBe(false);
      expect(tableFileMissing("IO Error: HTTP 404", OBJECTS)).toBe(false);
   });
});

describe("a define, and the first load after it", () => {
   let lake: ReturnType<typeof createIsolatedBuildSession> | undefined;
   let counter = 0;
   afterEach(async () => {
      if (!lake) return;
      await lake.session.runSQL("DETACH lake");
      await lake.dispose();
      lake = undefined;
   });

   async function attached(): Promise<IsolatedSessionConnection> {
      lake = createIsolatedBuildSession("define");
      const { session, workDir } = lake;
      await session.runSQL("INSTALL ducklake");
      await session.runSQL("LOAD ducklake");
      await session.runSQL(
         `ATTACH 'ducklake:${join(workDir, "catalog.ducklake")}' AS lake ` +
            `(DATA_PATH '${join(workDir, "data")}/', DATA_INLINING_ROW_LIMIT 0)`,
      );
      await session.runSQL("CREATE SCHEMA lake.s");
      return session;
   }

   /** A Parquet object in the session's work directory, written from `select`. */
   async function object(
      session: IsolatedSessionConnection,
      select: string,
   ): Promise<string> {
      const file = join(lake!.workDir, `o${counter++}.parquet`);
      await session.runSQL(`COPY (${select}) TO '${file}' (FORMAT parquet)`);
      return file;
   }

   const defineParams = (
      table: string,
      objects: string[],
      key: string[] = ["id"],
   ) => ({
      destinationName: "lake",
      schemaName: "s",
      tableName: table,
      key,
      objects,
      assertLockHeld: async () => undefined,
   });

   const mergeParams = (
      table: string,
      objects: string[],
      over: { defined?: boolean; key?: string[] } = {},
   ) => ({
      destinationName: "lake",
      destinationConnection: dest,
      schemaName: "s",
      tableName: table,
      mode: "merge" as const,
      key: over.key ?? ["id"],
      objects,
      record: { id: "1", table: `s.${table}`, requestDigest: "d" },
      defined: over.defined,
      assertLockHeld: async () => undefined,
   });

   /** A load on the one session a spec shares, which a load's own session would not outlive. */
   async function merge(
      session: IsolatedSessionConnection,
      params: ReturnType<typeof mergeParams>,
   ) {
      try {
         return await mergeIntoTable(session, params);
      } finally {
         await session.runSQL('DROP TABLE IF EXISTS "__publisher_stage"');
         await session.runSQL('DROP TABLE IF EXISTS "__publisher_changes"');
         await session.runSQL('DROP TABLE IF EXISTS "__publisher_stale"');
      }
   }

   const rowsOf = async (session: IsolatedSessionConnection, sql: string) =>
      (
         (await session.runSQL(sql)) as unknown as {
            rows: Record<string, unknown>[];
         }
      ).rows;

   async function describeTable(
      session: IsolatedSessionConnection,
      table: string,
   ) {
      return (await rowsOf(session, `DESCRIBE lake.s.${table}`)).map((r) => [
         r.column_name,
         r.column_type,
         r.null,
      ]);
   }

   async function countOf(session: IsolatedSessionConnection, table: string) {
      return (
         await rowsOf(
            session,
            `SELECT count(*)::INTEGER AS n FROM lake.s.${table}`,
         )
      )[0].n;
   }

   async function snapshotCount(session: IsolatedSessionConnection) {
      return (
         await rowsOf(
            session,
            "SELECT count(*)::INTEGER AS n FROM lake.snapshots()",
         )
      )[0].n;
   }

   async function refusal(run: Promise<unknown>): Promise<LoadRefusalError> {
      const error = await run.then(
         () => undefined,
         (e) => e,
      );
      expect(error).toBeInstanceOf(LoadRefusalError);
      return error as LoadRefusalError;
   }

   it("makes the table a first load would, from the same objects, with no row", async () => {
      const session = await attached();
      // The key is not the first column, and a column is INTEGER in one object and BIGINT in the next.
      const a = await object(
         session,
         "SELECT 1::INTEGER AS qty, 'a' AS label, 10 AS id",
      );
      const b = await object(
         session,
         "SELECT 2::BIGINT AS qty, 'b' AS label, 20 AS id, 1.5::DOUBLE AS extra",
      );
      const c = await object(
         session,
         "SELECT 3::BIGINT AS qty, 'c' AS label, 30 AS id, [1, 2] AS tags",
      );
      await createEmptyTable(session, defineParams("defined", [a, b, c]));
      await merge(session, mergeParams("loaded", [a, b, c]));
      expect(await describeTable(session, "defined")).toEqual(
         await describeTable(session, "loaded"),
      );
      expect((await describeTable(session, "defined"))[0][0]).toBe("id");
      expect(await countOf(session, "defined")).toBe(0);
      expect(await countOf(session, "loaded")).toBe(3);
   });

   it("reads no row of the objects: it defines from a file whose data is destroyed but whose footer stands, which a load refuses", async () => {
      const session = await attached();
      const file = await object(
         session,
         "SELECT i AS id, 'x' || i AS v FROM range(5000) t(i)",
      );
      const bytes = fs.readFileSync(file);
      const footerStart =
         bytes.length - 8 - bytes.readUInt32LE(bytes.length - 8);
      bytes.fill(0, 4, footerStart);
      fs.writeFileSync(file, bytes);
      const statements: string[] = [];
      const run = session.runSQL.bind(session);
      const spy = spyOn(session, "runSQL").mockImplementation(((
         sql: string,
      ) => {
         statements.push(sql);
         return run(sql);
      }) as never);
      try {
         await createEmptyTable(session, defineParams("t", [file]));
      } finally {
         spy.mockRestore();
      }
      // The footer's schema, the described select, then the table with its record and the snapshot it commits above in one transaction.
      expect(statements.map((s) => s.split(/[ (]/)[0])).toEqual([
         "SELECT",
         "DESCRIBE",
         "BEGIN",
         "CREATE",
         "CALL",
         "SELECT",
         "COMMIT",
      ]);
      expect(statements[0]).toContain("parquet_schema");
      expect(statements[1]).toStartWith("DESCRIBE SELECT");
      expect(await countOf(session, "t")).toBe(0);
      const refused = await refusal(
         merge(session, mergeParams("loaded", [file])),
      );
      expect(refused.reason).toBe("OBJECT_UNREADABLE");
   });

   it("refuses what a first load refuses of the objects' columns: a key they lack, a NULL key, columns that differ only by case, a column typed incompatibly", async () => {
      const session = await attached();
      const plain = await object(session, "SELECT 1 AS id, 'x' AS v");
      // A column its writer typed NULL (pyarrow's nulls()): id, v and an all-NULL junk.
      const nulls = join(
         __dirname,
         "../../../tests/integration/admin_catalogs/fixtures/all_null_column.parquet",
      );
      const upper = await object(session, 'SELECT 1 AS "ID", 2 AS v');
      // v is VARCHAR in one object and BIGINT in the next: no lossless widening between them.
      const retyped = await object(session, "SELECT 2 AS id, 3::BIGINT AS v");
      const before = await snapshotCount(session);
      const refused = async (objects: string[], key: string[]) => {
         const r = await refusal(
            createEmptyTable(session, defineParams("t", objects, key)),
         );
         return [r.reason, r.detail?.violation];
      };
      expect(await refused([plain], ["nope"])).toEqual([
         "LOAD_COLUMN_MISMATCH",
         "missing_key",
      ]);
      expect(await refused([nulls], ["junk"])).toEqual([
         "LOAD_COLUMN_MISMATCH",
         "null_key",
      ]);
      expect(await refused([plain, upper], ["id"])).toEqual([
         "LOAD_COLUMN_MISMATCH",
         "case_collision",
      ]);
      expect(await refused([plain, retyped], ["id"])).toEqual([
         "LOAD_COLUMN_MISMATCH",
         "type_change",
      ]);
      expect(await snapshotCount(session)).toBe(before);
   });

   it("refuses a table that exists, as a conflict, whatever the name's case", async () => {
      const session = await attached();
      const file = await object(session, "SELECT 1 AS id");
      await session.runSQL("CREATE TABLE lake.s.t (id INTEGER)");
      await expect(
         createEmptyTable(session, defineParams("t", [file])),
      ).rejects.toBeInstanceOf(ConflictError);
      await expect(
         createEmptyTable(session, defineParams("T", [file])),
      ).rejects.toBeInstanceOf(ConflictError);
   });

   it("confirms the lock right before it commits, and a lost lock defines nothing", async () => {
      const session = await attached();
      const file = await object(session, "SELECT 1 AS id");
      const lost = new Error("lock lost");
      await expect(
         createEmptyTable(session, {
            ...defineParams("t", [file]),
            assertLockHeld: async () => {
               throw lost;
            },
         }),
      ).rejects.toBe(lost);
      const tables = await session.runSQL(
         "SELECT count(*) AS n FROM duckdb_tables() WHERE database_name = 'lake' AND table_name = 't'",
      );
      expect(Number(tables.rows[0].n)).toBe(0);
   });

   it("answers a define's COMMIT that failed with its outcome unknown, with the snapshot it read, and rolls back", async () => {
      const session = await attached();
      const file = await object(session, "SELECT 1 AS id");
      const run = session.runSQL.bind(session);
      session.runSQL = (async (sql: string, ...rest: unknown[]) => {
         if (sql === "COMMIT") throw new Error("IO Error: the reply was lost");
         return run(sql, ...(rest as []));
      }) as typeof session.runSQL;
      const error = await createEmptyTable(
         session,
         defineParams("t", [file]),
      ).catch((e) => e);
      session.runSQL = run;
      expect(error).toBeInstanceOf(CommitOutcomeUnknownError);
      expect(Number.isInteger(error.fromSnapshot)).toBe(true);
      const tables = await session.runSQL(
         "SELECT count(*) AS n FROM duckdb_tables() WHERE database_name = 'lake' AND table_name = 't'",
      );
      expect(Number(tables.rows[0].n)).toBe(0);
   });

   it("commits a record that no load reader reads: its own prefix, on the table's snapshot", async () => {
      const session = await attached();
      const file = await object(session, "SELECT 1 AS id");
      await createEmptyTable(session, defineParams("t", [file]));
      await writeTableAs(
         session,
         {
            destinationName: "lake",
            schemaName: "s",
            tableName: "c",
            mode: "create",
            record: copyRecord,
            assertLockHeld: async () => undefined,
         },
         "(SELECT 1 AS id)",
      );
      const [define, copy] = (
         await rowsOf(
            session,
            "SELECT author, commit_message, commit_extra_info FROM lake.snapshots() ORDER BY snapshot_id",
         )
      ).slice(-2);
      expect(define.commit_extra_info).toBe(
         '{"publisherTable":1,"kind":"define"}',
      );
      expect(copy.commit_extra_info).toBe(JSON.stringify(copyRecord));
      for (const { commit_extra_info } of [define, copy]) {
         expect(String(commit_extra_info).startsWith(LOAD_RECORD_PREFIX)).toBe(
            false,
         );
         expect(String(commit_extra_info).startsWith(TABLE_RECORD_PREFIX)).toBe(
            true,
         );
      }
      expect(define.author).toBe(LOAD_COMMIT_AUTHOR);
   });

   describe("a load into a table a define made, while it is empty", () => {
      /** `a` types a column an integer, `b` text, and `b` lacks `extra`. */
      async function files(session: IsolatedSessionConnection) {
         return {
            a: await object(
               session,
               "SELECT 1 AS id, 5 AS price, 7 AS extra, 'x' AS label",
            ),
            b: await object(
               session,
               "SELECT 1 AS id, 'five' AS price, 'x' AS label",
            ),
         };
      }

      it("takes the objects' own layout: a changed type and a dropped column, as a first load would", async () => {
         const session = await attached();
         const { a, b } = await files(session);
         await createEmptyTable(session, defineParams("t", [a]));
         const outcome = await merge(
            session,
            mergeParams("t", [b], { defined: true }),
         );
         expect(outcome.result).toMatchObject({
            rowsInserted: 1,
            rowsReplaced: 0,
            rowCount: 1,
         });
         expect(outcome.committedAfter).toBeDefined();
         await merge(session, mergeParams("first", [b]));
         expect(await describeTable(session, "t")).toEqual(
            await describeTable(session, "first"),
         );
         expect(await countOf(session, "t")).toBe(1);
      });

      it("still meets a table that has rows, and one DDL made (its NOT NULL kept)", async () => {
         const session = await attached();
         const { a, b } = await files(session);
         await merge(session, mergeParams("full", [a]));
         const full = await refusal(
            merge(session, mergeParams("full", [b], { defined: true })),
         );
         expect([full.reason, full.detail?.violation]).toEqual([
            "LOAD_COLUMN_MISMATCH",
            "type_change",
         ]);
         await session.runSQL(
            "CREATE TABLE lake.s.ddl (id INTEGER, price INTEGER NOT NULL, extra INTEGER, label VARCHAR)",
         );
         const ddl = await refusal(merge(session, mergeParams("ddl", [b])));
         expect(ddl.detail?.violation).toBe("type_change");
         await merge(session, mergeParams("ddl", [a]));
         expect(
            (await describeTable(session, "ddl")).find(
               (c) => c[0] === "price",
            )![2],
         ).toBe("NO");
      });

      it("no longer pins a layout an earlier, failed load chose: a corrected file loads", async () => {
         const session = await attached();
         const { a, b } = await files(session);
         const nullKey = await object(
            session,
            "SELECT NULL::INTEGER AS id, 5 AS price, 7 AS extra, 'x' AS label",
         );
         await createEmptyTable(session, defineParams("t", [a]));
         const failed = await refusal(
            merge(session, mergeParams("t", [nullKey], { defined: true })),
         );
         expect(failed.detail?.violation).toBe("null_key");
         await merge(session, mergeParams("t", [b], { defined: true }));
         expect(await countOf(session, "t")).toBe(1);
      });

      it("writes no snapshot for a load of no rows that fits the layout, twice over", async () => {
         const session = await attached();
         const file = await object(session, "SELECT 1 AS id, 'x' AS v");
         const empty = await object(
            session,
            "SELECT 1 AS id, 'x' AS v WHERE false",
         );
         await createEmptyTable(session, defineParams("t", [file]));
         const before = await snapshotCount(session);
         for (let i = 0; i < 2; i++) {
            const outcome = await merge(
               session,
               mergeParams("t", [empty], { defined: true }),
            );
            expect(outcome.committedAfter).toBeUndefined();
            expect(outcome.result.rowsInserted).toBe(0);
         }
         expect(await snapshotCount(session)).toBe(before);
      });

      it("replaces the table, with no row, when the objects' layout differs", async () => {
         const session = await attached();
         const file = await object(session, "SELECT 1 AS id, 'x' AS v");
         const other = await object(
            session,
            "SELECT 1 AS id, 2 AS w WHERE false",
         );
         await createEmptyTable(session, defineParams("t", [file]));
         const outcome = await merge(
            session,
            mergeParams("t", [other], { defined: true }),
         );
         expect(outcome.committedAfter).toBeDefined();
         expect((await describeTable(session, "t")).map((c) => c[0])).toEqual([
            "id",
            "w",
         ]);
      });

      it("is an ordinary table once that load has replaced it, so a retry of the load finds nothing to do", async () => {
         const session = await attached();
         const { a, b } = await files(session);
         await createEmptyTable(session, defineParams("t", [a]));
         await merge(session, mergeParams("t", [b], { defined: true }));
         const again = await merge(
            session,
            mergeParams("t", [b], { defined: false }),
         );
         expect(again.result).toMatchObject({
            rowsInserted: 0,
            rowsUnchanged: 1,
         });
         expect(again.committedAfter).toBeUndefined();
      });
   });

   it("refuses a scope on a merge and on a keyless replace, before reading anything", async () => {
      const session = await attached();
      const scope = { column: "id", values: ["1"] };
      await expect(
         mergeIntoTable(session, {
            ...mergeParams("t", ["unread.parquet"]),
            scope,
         }),
      ).rejects.toThrow("A scope applies only to a keyed replace.");
      await expect(
         mergeIntoTable(session, {
            ...mergeParams("t", ["unread.parquet"], { key: [] }),
            mode: "replace",
            scope,
         }),
      ).rejects.toThrow("A scope applies only to a keyed replace.");
   });
});

describe("a create another transaction won, or a schema another dropped", () => {
   const created =
      'TransactionContext Error: Failed to commit: Transaction conflict - attempting to create table "t" in schema "s" - but this table has been created by another transaction already';
   const dropped =
      'TransactionContext Error: Failed to commit: Transaction conflict - attempting to create table "t" in schema "s" with index "7" - but another transaction has dropped this schema';

   it("tells a lost create from a dropped schema by DuckLake's words, from an error or a bare message", () => {
      expect(lostCreateRace(new Error(created))).toBe(true);
      expect(
         lostCreateRace(
            new Error('Catalog Error: Table with name "t" already exists!'),
         ),
      ).toBe(true);
      expect(lostCreateRace(created)).toBe(true);
      expect(lostCreateRace(new Error(dropped))).toBe(false);
      expect(lostCreateRace(new Error("Transaction conflict - altered"))).toBe(
         false,
      );
      expect(schemaDroppedMeanwhile(new Error(dropped))).toBe(true);
      expect(schemaDroppedMeanwhile(new Error(created))).toBe(false);
      expect(
         schemaDroppedMeanwhile(new Error('Schema "s" not found in catalog')),
      ).toBe(false);
   });

   it("reads a schema's lost create in the schema's words, and a table's in the table's", () => {
      const schemaCommit =
         'TransactionContext Error: Failed to commit: Transaction conflict - attempting to create schema with name "s" - but another transaction has created a schema with this name already';
      const schemaBind = 'Catalog Error: Schema with name "s" already exists!';
      expect(lostCreateRace(schemaCommit, "schema")).toBe(true);
      expect(lostCreateRace(schemaBind, "schema")).toBe(true);
      expect(lostCreateRace(schemaCommit)).toBe(false);
      expect(lostCreateRace(schemaBind)).toBe(false);
      expect(lostCreateRace(created, "schema")).toBe(false);
   });

   it("is not fooled by a name that holds 'created': a dropped schema stays a dropped schema", () => {
      for (const name of ["orders_created", "created_x"]) {
         const message = `TransactionContext Error: Failed to commit: Transaction conflict - attempting to create table ${name} in schema ${name} with index "7" - but another transaction has dropped this schema`;
         expect(lostCreateRace(message)).toBe(false);
         expect(lostCreateRace(message, "schema")).toBe(false);
         expect(schemaDroppedMeanwhile(message)).toBe(true);
      }
   });

   it("is not fooled by a reader's message that quotes a cell saying 'already exists'", () => {
      const reader =
         'Invalid Input Error: Error when sniffing file "/d/in.csv": Could not convert string "already exists" to \'INT64\' in column "qty", at line 3';
      expect(lostCreateRace(reader)).toBe(false);
      expect(lostCreateRace(reader, "schema")).toBe(false);
   });

   /** A session whose COMMIT answers `commitFailure`, as DuckLake does for a conflict it finds at commit. */
   const committing = (commitFailure: string) => {
      const sent: string[] = [];
      const session = {
         runSQL: async (sql: string) => {
            sent.push(sql);
            if (sql === "COMMIT") throw new Error(commitFailure);
            return {
               rows: sql.includes("current_snapshot()") ? [{ id: 7 }] : [],
            };
         },
      } as unknown as IsolatedSessionConnection;
      return { session, sent };
   };
   const copy = (
      session: IsolatedSessionConnection,
      mode: "create" | "replace",
   ) =>
      writeTableAs(
         session,
         {
            destinationName: "lake",
            schemaName: "s",
            tableName: "t",
            mode,
            record: copyRecord,
            assertLockHeld: async () => undefined,
         },
         "(SELECT 1 AS id)",
      );

   it("answers a copy that lost the create race at COMMIT as a conflict, and rolls back", async () => {
      const { session, sent } = committing(created);
      await expect(copy(session, "create")).rejects.toBeInstanceOf(
         ConflictError,
      );
      expect(sent.at(-1)).toBe("ROLLBACK");
   });

   it("answers a copy's COMMIT that failed with its outcome unknown, with the snapshot it read", async () => {
      for (const mode of ["create", "replace"] as const) {
         const { session } = committing("IO Error: the reply was lost");
         const error = await copy(session, mode).catch((e) => e);
         expect(error).toBeInstanceOf(CommitOutcomeUnknownError);
         expect(error.fromSnapshot).toBe(7);
      }
   });

   it("leaves a replace's commit conflict, and a create's dropped schema, as they were", async () => {
      const replaced = committing(created);
      await expect(copy(replaced.session, "replace")).rejects.toThrow(
         "Transaction conflict",
      );
      const dropping = committing(dropped.replaceAll('"t"', "orders_created"));
      const error = await copy(dropping.session, "create").catch((e) => e);
      expect(error).not.toBeInstanceOf(ConflictError);
      expect(error.message).toContain("dropped this schema");
   });
});

describe("compacting a table", () => {
   let lake: ReturnType<typeof createIsolatedBuildSession> | undefined;
   let counter = 0;
   afterEach(async () => {
      if (!lake) return;
      await lake.session.runSQL("DETACH lake");
      await lake.dispose();
      lake = undefined;
   });

   async function attached(
      inliningLimit = 0,
   ): Promise<IsolatedSessionConnection> {
      lake = createIsolatedBuildSession("compact");
      const { session, workDir } = lake;
      await session.runSQL("INSTALL ducklake");
      await session.runSQL("LOAD ducklake");
      await session.runSQL(
         `ATTACH 'ducklake:${join(workDir, "catalog.ducklake")}' AS lake ` +
            `(DATA_PATH '${join(workDir, "data")}/', DATA_INLINING_ROW_LIMIT ${inliningLimit})`,
      );
      await session.runSQL("CREATE SCHEMA lake.s");
      return session;
   }

   const rowsOf = async (session: IsolatedSessionConnection, sql: string) =>
      (
         (await session.runSQL(sql)) as unknown as {
            rows: Record<string, unknown>[];
         }
      ).rows;

   /** One keyed merge of `select`'s rows into s.t, as its own commit. */
   async function load(session: IsolatedSessionConnection, select: string) {
      const file = join(lake!.workDir, `o${counter++}.parquet`);
      await session.runSQL(`COPY (${select}) TO '${file}' (FORMAT parquet)`);
      try {
         await mergeIntoTable(session, {
            destinationName: "lake",
            destinationConnection: dest,
            schemaName: "s",
            tableName: "t",
            mode: "merge",
            key: ["id"],
            objects: [file],
            record: { id: String(counter), table: "s.t", requestDigest: "d" },
            assertLockHeld: async () => undefined,
         });
      } finally {
         await session.runSQL('DROP TABLE IF EXISTS "__publisher_stage"');
         await session.runSQL('DROP TABLE IF EXISTS "__publisher_changes"');
         await session.runSQL('DROP TABLE IF EXISTS "__publisher_stale"');
      }
   }

   const compact = (
      session: IsolatedSessionConnection,
      assertLockHeld: () => Promise<void> = async () => undefined,
   ) =>
      compactTable(session, {
         destinationName: "lake",
         schemaName: "s",
         tableName: "t",
         assertLockHeld,
      });

   const counts = async (session: IsolatedSessionConnection) => {
      const [row] = await rowsOf(
         session,
         "SELECT file_count::INTEGER AS files, delete_file_count::INTEGER AS deletes " +
            "FROM ducklake_table_info('lake') WHERE table_name = 't'",
      );
      return { files: Number(row.files), deletes: Number(row.deletes) };
   };
   const table = (session: IsolatedSessionConnection) =>
      rowsOf(session, "SELECT id, v FROM lake.s.t ORDER BY id");
   const snapshots = async (session: IsolatedSessionConnection) =>
      (
         await rowsOf(
            session,
            "SELECT count(*)::INTEGER AS n FROM lake.snapshots()",
         )
      )[0].n;

   /** Six loads of 1000 new keys, then one that replaces 990 of the first file's rows (past the rewrite threshold) and one that replaces 10 of another's (under it). */
   async function pileUp(session: IsolatedSessionConnection) {
      for (let i = 0; i < 6; i++) {
         await load(
            session,
            `SELECT ${i * 1000} + x AS id, 'a' AS v FROM range(1000) r(x)`,
         );
      }
      await load(session, "SELECT x AS id, 'b' AS v FROM range(990) r(x)");
      await load(
         session,
         "SELECT 2000 + x AS id, 'c' AS v FROM range(10) r(x)",
      );
   }

   it("rewrites a file most of whose rows are deleted and merges the small ones, changes no row, and reports what each step processed", async () => {
      const session = await attached();
      await pileUp(session);
      const rowsBefore = await table(session);
      const before = await counts(session);
      expect(before.deletes).toBe(2);

      const done = await compact(session);

      const after = await counts(session);
      expect(done.filesRewritten).toBe(1);
      expect(done.filesMerged).toBeGreaterThan(1);
      // The delete file the rewrite absorbed is gone; the one under the threshold stays.
      expect(after.deletes).toBe(1);
      expect(after.files).toBeLessThan(before.files);
      // The merge swaps the files it processed for the one it creates.
      expect(before.files - after.files).toBe(done.filesMerged - 1);
      expect(await table(session)).toEqual(rowsBefore);
      expect(rowsBefore).toHaveLength(6000);
   });

   it("names a table as the engine folds it, so a compaction sent as `Orders` is found by a replay of `orders`", async () => {
      expect(compactionMessage("S", "Orders")).toBe(
         compactionMessage("s", "orders"),
      );
      expect(compactionMessage("S", "Orders")).toBe("compact s.orders");
   });

   it("answers zeros for a table with nothing to compact, and commits nothing", async () => {
      const session = await attached();
      await pileUp(session);
      await compact(session);
      const settled = await snapshots(session);
      expect(await compact(session)).toEqual({
         filesRewritten: 0,
         filesMerged: 0,
      });
      expect(await snapshots(session)).toBe(settled);
   });

   it("commits as publisher-admin with a plain message that no load record reader matches", async () => {
      const session = await attached();
      await pileUp(session);
      await compact(session);
      const [last] = await rowsOf(
         session,
         "SELECT author, commit_message, commit_extra_info FROM lake.snapshots() ORDER BY snapshot_id DESC LIMIT 1",
      );
      expect(last.author).toBe(LOAD_COMMIT_AUTHOR);
      expect(last.commit_message).toBe("compact s.t");
      expect(String(last.commit_extra_info ?? "")).not.toStartWith(
         LOAD_RECORD_PREFIX,
      );
      expect(String(last.commit_extra_info ?? "")).not.toStartWith(
         TABLE_RECORD_PREFIX,
      );
   });

   it("flushes the rows an inlining catalog holds first, so they are in files before the merge", async () => {
      const session = await attached(100);
      await session.runSQL("CREATE TABLE lake.s.t (id INTEGER, v VARCHAR)");
      for (let i = 0; i < 3; i++) {
         await session.runSQL(
            `INSERT INTO lake.s.t SELECT ${i * 10} + x, 'a' FROM range(10) r(x)`,
         );
      }
      expect((await counts(session)).files).toBe(0);
      const rowsBefore = await table(session);
      expect(await compact(session)).toEqual({
         filesRewritten: 0,
         filesMerged: 0,
      });
      expect((await counts(session)).files).toBe(1);
      expect(await table(session)).toEqual(rowsBefore);
   });

   it("answers a failed flush as one whose outcome is unknown, carrying the engine's own error and the snapshot it read, and opens no transaction", async () => {
      const oom = new Error("Out of Memory Error: failed to pin block");
      const sent: string[] = [];
      const session = {
         runSQL: async (sql: string) => {
            sent.push(sql);
            if (sql.includes("ducklake_flush_inlined_data")) throw oom;
            return { rows: [{ id: 7 }] };
         },
      } as unknown as IsolatedSessionConnection;
      const failure = await compact(session).catch((error) => error);
      expect(failure).toBeInstanceOf(FlushOutcomeUnknownError);
      expect(failure.cause).toBe(oom);
      expect(failure.fromSnapshot).toBe(7);
      expect(failure).not.toBeInstanceOf(CommittedLoadError);
      expect(sent.some((sql) => sql.startsWith("BEGIN"))).toBe(false);
   });

   it("confirms the lock before it flushes and again right before it commits, and a lost lock commits nothing", async () => {
      const session = await attached();
      await pileUp(session);
      const before = await counts(session);
      const snapshotsBefore = await snapshots(session);
      const lost = new Error("lock lost");
      let asserted = 0;
      await expect(
         compact(session, async () => {
            if (++asserted === 2) throw lost;
         }),
      ).rejects.toBe(lost);
      expect(asserted).toBe(2);
      expect(await counts(session)).toEqual(before);
      expect(await snapshots(session)).toBe(snapshotsBefore);
   });
});
