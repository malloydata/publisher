// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `buildExtracts` end to end over a DuckLake destination on local files
 * (test_helpers/extract_lake.ts) and a stubbed Postgres origin: what each
 * build reports, entry or `SourceFailure` (its code, `retryable` and
 * reason), and the verdicts of a commit whose reply was lost (its own
 * commit, none, unreadable, another build's). The races two writers run
 * stay in tests/integration/extracts/, over a Postgres catalog.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { spyOnDuckDB } from "../../../test_helpers/duckdb_prototype_spy";
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import type { components } from "../../../api";
import { InputCheckPendingError, SourceRefusedError } from "../../../errors";
import type { LoadFinding } from "../../inputs/binding_check";
import { ExtractPlaces } from "../../extracts/extract_places";
import {
   FIRST_CATALOG,
   fileLake,
   type FileLake,
} from "../../../test_helpers/extract_lake";
import {
   extractIntoOf,
   type PlannedExtract,
} from "../domain/extract_generation";
import { checkExtractInstructions } from "../domain/extract_instructions";
import {
   readSnapshotTag,
   tagCommitSql,
   taggedSnapshots,
} from "../domain/extract_snapshots";
import { buildPlaceDigest } from "../../address/connection_identity";
import type { ManifestEntry } from "../domain/types";
import { autoExtractOrders } from "./extract_auto_orders";
import { type ExtractBuildContext, extractDataAsOf } from "./extract_build";
import { buildExtracts } from "../../../test_helpers/extract_builds";
import { ExtractBuildRefusedError } from "./extract_build_errors";
import type { BuildSessionDeps } from "./materialization_build_session";
import { resetMaterializationTelemetryForTesting } from "../../../materialization_metrics";
import { withQueryMetadataOn } from "../../../test_helpers/materialization_service_harness";
import { startMetricsHarness } from "../../../test_helpers/metrics_harness";

type ExtractFinding = components["schemas"]["ExtractFinding"];

const ADDRESS = "orders__x0123456789abcdef";

const ROWS = `SELECT * FROM (VALUES (1::BIGINT, TIMESTAMP '2026-01-01 00:00:00', 1.10::DECIMAL(12,2)), (2, TIMESTAMP '2026-01-02 00:00:00', 2.20)) t(id, updated_at, amount)`;

let lake: FileLake;

beforeEach(async () => {
   lake = await fileLake();
});

afterEach(() => {
   lake.restore();
});

function planned(over: Partial<PlannedExtract> = {}): PlannedExtract {
   return {
      sourceEntityId: ADDRESS,
      sourceID: "orders_extract@a.malloy",
      target: "credible.orders",
      connection: "credible",
      table: "orders",
      address: ADDRESS,
      queryName: "orders_extract",
      modelPath: "a.malloy",
      line: 0,
      destination: { name: "lake", schema: "main" },
      originConnection: "pg",
      originDialect: "postgres",
      sql: "SELECT id, updated_at, amount FROM orders",
      columns: [
         { name: "id", type: "number" },
         { name: "updated_at", type: "timestamp" },
         { name: "amount", type: "number" },
      ],
      upstreams: [],
      upstreamAddresses: {},
      exactCompare: [],
      ...over,
   };
}

/** The stubbed origin: each read answers `selectSQL` (or throws). */
function deps(read: () => string): BuildSessionDeps {
   return {
      federate: async () => ({
         handle: "wh",
         sourceType: "postgres" as const,
         close: async () => {},
      }),
      read: async () => ({ selectSQL: read(), jobId: null, cost: null }),
      numericColumns: async () => ({ columns: [], numeric: [] }),
   };
}

function context(
   read: () => string,
   over: Partial<ExtractBuildContext> = {},
): ExtractBuildContext {
   return {
      owner: "e1/pkg",
      environment: {
         getApiConnection: () => ({ name: "pg", type: "postgres" }) as never,
         getStorageDestination: () => lake.destination,
         getEnvironmentPath: () => lake.environmentPath,
      },
      managedSchemas: async () => new Set(["main"]),
      deps: deps(read),
      // The origin's exact read adds no check column here.
      originReads: new Map([
         [
            "postgres",
            () => ({
               wrap: (sql: string) => sql,
               checks: [],
               findings: () => [],
            }),
         ],
      ]),
      ...over,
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

const ids = async (table: string, snapshot?: number) =>
   (
      await lake.query(
         `SELECT list(id::INTEGER ORDER BY id) AS ids FROM lake.main.${table}${snapshot !== undefined ? ` AT (VERSION => ${snapshot})` : ""}`,
      )
   )[0]?.ids;

describe("what an extract build reports", () => {
   it("writes a full generation once, at its tagged snapshot", async () => {
      const p = planned();
      const first = await build(
         p,
         1,
         context(() => ROWS),
      );
      expect(first.failure).toBeUndefined();
      expect(first.entry).toMatchObject({
         physicalTableName: `${ADDRESS}__g1`,
         destination: "lake",
         rowCount: 2,
         generation: 1,
         extract: {
            target: "credible.orders",
            address: ADDRESS,
         },
      });
      expect(typeof first.entry.extract?.snapshot).toBe("number");
      expect(
         await ids(`${ADDRESS}__g1`, first.entry.extract!.snapshot!),
      ).toEqual([1, 2]);
      const again = await build(
         p,
         1,
         context(() => ROWS),
      );
      expect(again.failure).toMatchObject({
         reason: `extract credible.orders generation 1: generation 1 is already written (generations are write-once): build the next one`,
         retryable: false,
      });
      expect(again.failure?.code).toBeUndefined();
   });

   it("reads a passthrough origin by its configuration, never looking up its Malloy connection", async () => {
      const looked: string[] = [];
      const built = await build(
         planned(),
         1,
         context(() => ROWS, {
            originConnection: async (name) => {
               looked.push(name);
               throw new Error("a passthrough origin is never looked up");
            },
         }),
      );
      expect(built.failure).toBeUndefined();
      expect(looked).toEqual([]);
   });

   it("refuses a passthrough output named like a column its read adds, not retryable", async () => {
      const p = planned({
         columns: [
            { name: "id", type: "number" },
            { name: "__publisher_sub_us_0", type: "number" },
         ],
      });
      const failed = await build(
         p,
         1,
         context(() => ROWS),
      );
      expect(failed.failure).toMatchObject({ retryable: false });
      expect(failed.failure?.reason).toContain(
         "its query outputs __publisher_sub_us_0, a name the build's read reserves for the columns it adds (__publisher_…): give the output another name",
      );
   });

   it("fails source_refused, retryable until the input's first check, and reads nothing", async () => {
      for (const [code, retryable] of [
         ["load-type-field-mismatch", false],
         ["load-check-incomplete", true],
      ] as const) {
         const failed = await build(
            planned(),
            1,
            context(
               () => {
                  throw new Error("the origin was read");
               },
               {
                  refusedInput: async ({ queryName }) =>
                     new SourceRefusedError(queryName, {
                        code,
                        message: "refused",
                     } as LoadFinding),
               },
            ),
         );
         expect(failed.entry).toBeUndefined();
         expect(failed.failure).toMatchObject({
            code: "source_refused",
            retryable,
            sourceName: "orders_extract",
         });
         expect(failed.failure).not.toHaveProperty("refused");
         expect(failed.failure!.reason).not.toContain("origin was read");
      }
   });

   it("fails retryable, reading nothing, while an input's check has not finished", async () => {
      const failed = await build(
         planned(),
         1,
         context(
            () => {
               throw new Error("the origin was read");
            },
            {
               refusedInput: async ({ queryName }) =>
                  new InputCheckPendingError(queryName),
            },
         ),
      );
      expect(failed.entry).toBeUndefined();
      expect(failed.failure).toMatchObject({
         code: "source_refused",
         retryable: true,
      });
      expect(failed.failure!.reason).toContain("its check did not finish");
   });

   it("fails for what the run found at its start, before it looks for the tables it reads", async () => {
      const failed = await build(
         {
            ...planned(),
            storedUpstreams: [
               {
                  sourceEntityId: "a@1",
                  sourceID: "a@m",
                  label: "a",
                  origin: "materialize",
               },
            ],
         },
         1,
         context(() => ROWS, {
            refusedBefore: ({ queryName }) =>
               new InputCheckPendingError(queryName),
            storedRead: async () => {
               throw new Error("a table was looked for");
            },
         }),
      );
      expect(failed.failure).toMatchObject({
         code: "source_refused",
         retryable: true,
      });
      expect(failed.failure!.reason).not.toContain("a table was looked for");
   });

   it("masks a credential in the name of the input that refused it", async () => {
      const failed = await build(
         planned(),
         1,
         context(() => ROWS, {
            refusedInput: async ({ queryName }) =>
               new SourceRefusedError(
                  queryName,
                  {
                     code: "load-type-field-mismatch",
                     message: "Its type changed.",
                     why: "Publish it again.",
                  } as LoadFinding,
                  undefined,
                  false,
                  {
                     connectionName: "wh",
                     handle:
                        "https://files.example.com/t.parquet?X-Amz-Signature=madeupsignature",
                  },
               ),
         }),
      );
      expect(failed.failure!.reason).toContain("files.example.com");
      expect(failed.failure!.reason).toContain("on connection 'wh'");
      expect(failed.failure!.reason).not.toContain("madeupsignature");
   });

   it("claims no generation over an input that changed while it was read", async () => {
      const first = await build(
         planned(),
         1,
         context(() => ROWS),
      );
      expect(first.failure).toBeUndefined();
      let asks = 0;
      const refusedInput = async ({ queryName }: { queryName: string }) =>
         ++asks === 1 ? undefined : new InputCheckPendingError(queryName);
      const failed = await build(
         planned(),
         2,
         context(() => ROWS, { refusedInput }),
      );
      expect(asks).toBe(2);
      expect(failed.entry).toBeUndefined();
      expect(failed.failure).toMatchObject({
         code: "source_refused",
         retryable: true,
      });
      // The generation was not taken, so the same one builds.
      const again = await build(
         planned(),
         2,
         context(() => ROWS),
      );
      expect(again.failure).toBeUndefined();
      expect(again.entry.generation).toBe(2);
   });

   it("keeps no credential of its connections in a failure's reason", async () => {
      const managed = {
         name: "pg",
         type: "ducklake",
         managed: true,
         password: "fakeorigin1",
         ducklakeConnection: (
            lake.destination as never as {
               ducklakeConnection: object;
            }
         ).ducklakeConnection,
      };
      const failed = await build(
         planned(),
         1,
         context(() => ROWS, {
            environment: {
               getApiConnection: () => managed as never,
               getStorageDestination: () =>
                  ({
                     ...lake.destination,
                     password: "fakedestination2",
                  }) as never,
               listStorageDestinations: () => [
                  { ...lake.destination, password: "fakesibling3" } as never,
               ],
               getEnvironmentPath: () => lake.environmentPath,
            },
            refusedInput: async () => {
               throw new Error(
                  "no login with fakeorigin1, fakedestination2 or fakesibling3 at db.example.com",
               );
            },
         }),
      );
      expect(failed.failure!.reason).toEndWith(
         "no login with ***, *** or *** at db.example.com",
      );
   });

   it("refuses an origin no extract build reads", async () => {
      const ctx = context(() => ROWS, {
         environment: {
            getApiConnection: () => ({ name: "pg", type: "trino" }) as never,
            getStorageDestination: () => lake.destination,
            getEnvironmentPath: () => lake.environmentPath,
         },
      });
      const failed = await build(planned(), 1, ctx);
      expect(failed.failure).toMatchObject({ retryable: false });
      expect(failed.failure?.code).toBeUndefined();
      expect(failed.failure?.reason).toContain(
         "its origin pg is a trino connection, which no extract build reads",
      );
   });

   it("fails a value the origin's read finds the copy cannot hold, writing nothing", async () => {
      const finding: ExtractFinding = {
         code: "extract-precision-lost",
         severity: "error",
         location: { file: "a.malloy", line: 0, queryName: "orders_extract" },
         message: "orders_extract.amount holds NaN on pg, a numeric",
         why: "a DECIMAL holds no NaN",
         fix: [],
      };
      const ctx = context(
         () =>
            "SELECT *, 0 AS __check FROM (VALUES (1::BIGINT, TIMESTAMP '2026-01-01', 1.10::DECIMAL(12,2))) t(id, updated_at, amount)",
         {
            originReads: new Map([
               [
                  "postgres",
                  () => ({
                     wrap: (sql: string) => sql,
                     checks: ["__check"],
                     findings: (row: Record<string, unknown>) =>
                        Number(row.__check) === 0 ? [finding] : [],
                  }),
               ],
            ]),
         },
      );
      const failed = await build(planned(), 1, ctx);
      expect(failed.failure).toMatchObject({
         code: "extract_finding",
         extractFinding: finding,
         reason: finding.message,
         retryable: false,
      });
      expect(
         await lake.query(
            `SELECT count(*) AS n FROM duckdb_tables() WHERE database_name = '${lake.name}' AND table_name = '${ADDRESS}__g1'`,
         ),
      ).toEqual([{ n: "0" }]);
   });

   it.each([
      [
         "a transient origin error",
         "ECONNRESET: the server closed the connection",
         true,
         undefined,
      ],
      [
         "a deterministic origin error",
         'syntax error at or near "FROM"',
         false,
         undefined,
      ],
      [
         "a value the copy cannot take",
         "Conversion Error: Could not convert string 'x' to INT64",
         false,
         undefined,
      ],
      [
         "a marker only inside the echoed SQL",
         `Failed to execute query "COPY (SELECT 'syntax error' AS s) TO STDOUT (FORMAT "binary");": ECONNRESET`,
         true,
         undefined,
      ],
      [
         "DuckLake's lost race",
         "Failed to commit DuckLake transaction: Transaction conflict - attempting to update table",
         true,
         "extract-build-conflict",
      ],
   ] as const)(
      "maps %s on the read",
      async (_what, message, retryable, code) => {
         const failed = await build(
            planned(),
            1,
            context(() => {
               throw new Error(message);
            }),
         );
         expect(failed.failure?.retryable).toBe(retryable);
         expect(failed.failure?.code).toBe(
            code === undefined ? undefined : "extract_finding",
         );
         expect(failed.failure?.extractFinding?.code).toBe(code);
      },
   );

   it("refuses a passthrough delta whose column type the origin widened, rather than narrow it into the base", async () => {
      const p = planned({
         incremental: { watermark: "updated_at", mergeKey: "id" },
      });
      const g1 = (
         await build(
            p,
            1,
            context(() => ROWS),
         )
      ).entry;
      const widened = `SELECT * FROM (VALUES (3::BIGINT, TIMESTAMP '2026-01-03 00:00:00', 9.8765::DECIMAL(14,4))) t(id, updated_at, amount)`;
      const g2 = await build(
         p,
         2,
         context(() => widened),
         g1,
      );
      expect(g2.entry).toBeUndefined();
      expect(g2.failure?.reason).toContain(
         "orders_extract.amount reads as DECIMAL(14,4) where orders__x0123456789abcdef__g1 holds DECIMAL(12,2)",
      );
      expect(g2.failure?.retryable).toBe(false);
   });

   it("refuses an incremental build whose base is not the table's head, and whose merge keys repeat", async () => {
      const p = planned({
         incremental: { watermark: "updated_at", mergeKey: "id" },
      });
      const g1 = (
         await build(
            p,
            1,
            context(() => ROWS),
         )
      ).entry;
      const repeated = `SELECT * FROM (VALUES (3::BIGINT, TIMESTAMP '2026-01-03 00:00:00', 3.30::DECIMAL(12,2)), (3, TIMESTAMP '2026-01-03 00:00:00', 3.30)) t(id, updated_at, amount)`;
      const keys = await build(
         p,
         2,
         context(() => repeated),
         g1,
      );
      expect(keys.failure).toMatchObject({
         code: "extract_finding",
         extractFinding: { code: "extract-merge-key-not-unique", fix: [] },
         reason:
            'orders_extract\'s merge_key="id" is not unique in the delta of generation 2: a merge needs a key that is non-null and unique within each delta, so 2 was not written',
         retryable: false,
      });
      // A standalone run reseeds the same number, in full.
      const reseeded = await build(
         p,
         2,
         context(() => repeated, { reseedInRun: true }),
         g1,
      );
      expect(reseeded.failure).toBeUndefined();
      expect(reseeded.entry).toMatchObject({
         physicalTableName: `${ADDRESS}__g2`,
         generation: 2,
         extract: {},
      });
      expect(reseeded.entry.extract?.base).toBeUndefined();
      // A base snapshot the table does not hold cannot be extended.
      const forged = await build(
         p,
         3,
         context(() => ROWS),
         {
            ...g1,
            extract: { ...g1.extract!, snapshot: 999_999 },
         },
      );
      expect(forged.failure).toMatchObject({ retryable: false });
      expect(forged.failure?.code).toBeUndefined();
      expect(forged.failure?.reason).toContain("reseed with a full generation");
   });
});

describe("where a build's files are", () => {
   const p = planned({
      incremental: { watermark: "updated_at", mergeKey: "id" },
   });
   /** The destination with its files at `bucketUrl`, in the store at `endpoint`. */
   const destinationAt = (bucketUrl: string, endpoint?: string) => ({
      ...lake.destination,
      ducklakeConnection: {
         ...lake.destination.ducklakeConnection!,
         storage: {
            bucketUrl,
            ...(endpoint ? { s3Connection: { endpoint } } : {}),
         },
      },
   });
   const ownPath = () =>
      lake.destination.ducklakeConnection!.storage!.bucketUrl!;
   const on = (
      destination: () => ReturnType<typeof destinationAt>,
      over: Partial<ExtractBuildContext> = {},
   ) => {
      const ctx = context(() => ROWS, over);
      return {
         ...ctx,
         environment: {
            ...ctx.environment,
            getStorageDestination: destination,
         },
      };
   };
   const placeOf = async (snapshot: number) => {
      const [row] = await lake.query(
         `SELECT commit_extra_info AS i FROM ducklake_snapshots('lake') WHERE snapshot_id = ${snapshot}`,
      );
      return readSnapshotTag(row.i)?.place;
   };
   const steps = async (run: () => Promise<void>) => {
      const harness = await startMetricsHarness();
      resetMaterializationTelemetryForTesting();
      try {
         await run();
         return (
            await harness.collectAttributes(
               "publisher_materialization_incremental_step_total",
            )
         ).map((s) => `${s.step} ${s.reason}`);
      } finally {
         resetMaterializationTelemetryForTesting();
         await harness.shutdown();
      }
   };

   it("is in its commit as a digest, full and incremental, and never as the path", async () => {
      const g1 = await build(
         p,
         1,
         context(() => ROWS),
      );
      const g2 = await build(
         p,
         2,
         context(() => ROWS),
         g1.entry,
      );
      const place = buildPlaceDigest(lake.destination);
      expect(place).toBeString();
      for (const { entry } of [g1, g2]) {
         expect(await placeOf(entry.extract!.snapshot!)).toBe(place);
      }
      const tags = await lake.query(
         "SELECT list(commit_extra_info || commit_message) AS l FROM ducklake_snapshots('lake')",
      );
      expect(JSON.stringify(tags)).not.toContain(ownPath());
   });

   it("is the place its sessions were opened with, when the destination moves while it runs", async () => {
      let reads = 0;
      const g1 = await build(
         p,
         1,
         on(() =>
            destinationAt(reads++ === 0 ? ownPath() : "s3://moved/elsewhere"),
         ),
      );
      expect(g1.failure).toBeUndefined();
      expect(await placeOf(g1.entry.extract!.snapshot!)).toBe(
         buildPlaceDigest(lake.destination),
      );
   });

   for (const [what, moved] of [
      ["another files path", () => destinationAt("s3://other/lake")],
      ["another S3 endpoint", () => destinationAt(ownPath(), "minio:9000")],
   ] as const) {
      it(`is not extended from ${what}: a host's build fails, a standalone run builds in full`, async () => {
         const g1 = (
            await build(
               p,
               1,
               context(() => ROWS),
            )
         ).entry;
         const asked = await build(p, 2, on(moved), g1);
         expect(asked.entry).toBeUndefined();
         expect(asked.failure).toMatchObject({
            retryable: false,
            reason: `extract credible.orders generation 2: base generation 1 of ${ADDRESS}__g1 is not where storage destination lake is now, or its catalog there holds another build: reseed with a full generation`,
         });
         expect(asked.failure!.code).toBeUndefined();
         let own: Awaited<ReturnType<typeof build>> | undefined;
         expect(
            await steps(async () => {
               own = await build(p, 2, on(moved, { reseedInRun: true }), g1);
            }),
         ).toEqual(["seed base_moved"]);
         expect(own!.entry).toMatchObject({
            physicalTableName: `${ADDRESS}__g2`,
            generation: 2,
         });
         expect(await placeOf(own!.entry.extract!.snapshot!)).toBe(
            buildPlaceDigest(moved()),
         );
      });
   }

   it("is compared also where the settings do not name the catalog's database", async () => {
      const g1 = (
         await build(
            p,
            1,
            context(() => ROWS),
         )
      ).entry;
      const moved = destinationAt("s3://other/lake");
      moved.ducklakeConnection.catalog = {
         ...moved.ducklakeConnection.catalog,
         postgresConnection: { userName: "u" },
      };
      const g2 = await build(
         p,
         2,
         on(() => moved),
         g1,
      );
      expect(g2.failure?.reason).toContain("reseed with a full generation");
   });

   it("is extended after a rotated key, and from a base that does not say where it is", async () => {
      const g1 = (
         await build(
            p,
            1,
            context(() => ROWS),
         )
      ).entry;
      const rotated = destinationAt(ownPath());
      rotated.ducklakeConnection.storage.s3Connection = {
         accessKeyId: "K2",
      } as never;
      const g2 = await build(
         p,
         2,
         on(() => rotated),
         g1,
      );
      expect(g2.entry.extract!.base).toEqual({ generation: 1 });
      // As an earlier release tagged it: no place.
      await lake.query(
         "BEGIN TRANSACTION",
         `INSERT INTO lake.main.${ADDRESS}__g1 VALUES (3, TIMESTAMP '2026-01-03', 3.30)`,
         tagCommitSql("lake", ADDRESS, 3, "earlier", "2026-01-03 00:00:00"),
         "COMMIT",
      );
      const [head] = await lake.query(
         "SELECT max(snapshot_id)::INTEGER AS s FROM ducklake_snapshots('lake')",
      );
      const snapshot = Number(head.s);
      expect(await placeOf(snapshot)).toBeUndefined();
      const moved = () => destinationAt("s3://other/lake");
      const g4 = await build(p, 4, on(moved), {
         ...g2.entry,
         generation: 3,
         extract: { ...g2.entry.extract!, snapshot },
      });
      expect(g4.failure).toBeUndefined();
      expect(g4.entry.physicalTableName).toBe(`${ADDRESS}__g1`);
      expect(await placeOf(g4.entry.extract!.snapshot!)).toBe(
         buildPlaceDigest(moved()),
      );
      // Its binding knows better.
      const old = {
         ...g2.entry,
         generation: 3,
         extract: { ...g2.entry.extract!, snapshot },
      };
      const places = new ExtractPlaces();
      places.bound({ address: ADDRESS, generation: 3, snapshot }, rotated);
      const known = await build(p, 5, on(moved, { places }), old);
      expect(known.failure?.reason).toContain(
         "is not where storage destination lake is now",
      );
   });

   it("is not extended from another container of one Azure account", async () => {
      const container = (name: string) =>
         on(() =>
            destinationAt(`abfss://${name}@acct.dfs.core.windows.net/data`),
         );
      const g1 = await build(p, 1, container("a"));
      expect(g1.failure).toBeUndefined();
      const g2 = await build(p, 2, container("b"), g1.entry);
      expect(g2.failure?.reason).toContain("reseed with a full generation");
   });
});

describe("an extract built over stored tables", () => {
   const stored = planned({
      storedUpstreams: [
         {
            sourceEntityId: "m_address",
            sourceID: "m@a.malloy",
            label: "m",
            origin: "materialize",
         },
      ],
   });

   it("reads its query's SQL over the stored tables, records them, and is as old as the oldest", async () => {
      const sent: string[] = [];
      const ctx = context(() => ROWS, {
         deps: {
            ...deps(() => ROWS),
            read: async (_session, _type, _handle, sql) => {
               sent.push(String(sql));
               return { selectSQL: ROWS, jobId: null, cost: null };
            },
         },
         storedRead: async () => ({
            sql: "SELECT id, updated_at, amount FROM stored_m",
            upstreams: [
               {
                  sourceEntityId: "m_address",
                  physicalTableName: "stored_m",
                  generation: 4,
                  builtAt: "2026-12-05T10:05:00.000Z",
                  dataAsOf: "2026-12-05T10:00:00.000Z",
               },
               {
                  sourceEntityId: "n_address",
                  physicalTableName: "stored_n",
                  builtAt: "2026-12-05T09:05:00.000Z",
                  dataAsOf: "2026-12-05T09:00:00.000Z",
               },
            ],
         }),
      });
      const built = await build(stored, 1, ctx);
      expect(built.failure).toBeUndefined();
      expect(sent).toEqual(["SELECT id, updated_at, amount FROM stored_m"]);
      expect(built.entry.dataAsOf).toBe("2026-12-05T09:00:00.000Z");
      expect(built.entry.extract?.upstreams).toEqual([
         {
            kind: "stored",
            sourceEntityId: "m_address",
            physicalTableName: "stored_m",
            generation: 4,
            builtAt: "2026-12-05T10:05:00.000Z",
         },
         {
            kind: "stored",
            sourceEntityId: "n_address",
            physicalTableName: "stored_n",
            builtAt: "2026-12-05T09:05:00.000Z",
         },
      ]);
   });

   it("fails, never reading the origin, when no stored read is given or none answers", async () => {
      let reads = 0;
      const counting = () => {
         reads++;
         return ROWS;
      };
      const none = await build(stored, 1, context(counting));
      expect(none.failure?.reason).toContain(
         "it reads a stored table, and this build has none to read it from",
      );
      const unanswered = await build(
         stored,
         1,
         context(counting, {
            storedRead: async () => {
               throw new ExtractBuildRefusedError("no stored table answers");
            },
         }),
      );
      expect(unanswered.failure?.reason).toContain("no stored table answers");
      expect(unanswered.failure?.retryable).toBe(false);
      expect(reads).toBe(0);
   });
});

describe("an extract build's telemetry", () => {
   it("counts and times each build as kind extract, tier extract, and carries its read's bytes into queryCostBytes", async () => {
      const harness = await startMetricsHarness();
      resetMaterializationTelemetryForTesting();
      try {
         const p = planned();
         const costly = context(() => ROWS, {
            deps: {
               ...deps(() => ROWS),
               read: async () => ({
                  selectSQL: ROWS,
                  jobId: "job-1",
                  cost: {
                     engine: "bigquery",
                     jobId: "job-1",
                     parentJobId: null,
                     bytesScanned: 4096,
                     bytesBilled: 10_485_760,
                     slotMs: null,
                  } as never,
               }),
            },
         });
         const built = await build(p, 1, costly);
         expect(built.failure).toBeUndefined();
         expect(built.entry.queryCostBytes).toBe(4096);
         // Write-once: building generation 1 again fails, deterministically.
         const again = await build(p, 1, costly);
         expect(again.failure).toBeDefined();
         const labels = { kind: "extract", tier: "extract" };
         expect(
            await harness.collectCounter(
               "publisher_materialization_build_total",
               { ...labels, outcome: "built", failure_class: "none" },
            ),
         ).toBe(1);
         expect(
            await harness.collectCounter(
               "publisher_materialization_build_total",
               { ...labels, outcome: "failed", failure_class: "deterministic" },
            ),
         ).toBe(1);
         expect(
            (
               await harness.collectHistogram(
                  "publisher_materialization_build_duration_ms",
                  { ...labels, method: "full" },
               )
            ).count,
         ).toBe(2);
         expect(
            await harness.collectHistogram(
               "publisher_materialization_build_read_bytes",
               { tier: "extract" },
            ),
         ).toMatchObject({ count: 1, sum: 4096 });
      } finally {
         resetMaterializationTelemetryForTesting();
         await harness.shutdown();
      }
   });

   it("counts an incremental extract's steps beside a stored table's, mechanism extract: a full generation when decided, a delta once it commits, a reseed by its reason", async () => {
      const harness = await startMetricsHarness();
      resetMaterializationTelemetryForTesting();
      try {
         const p = planned({
            incremental: { watermark: "updated_at", mergeKey: "id" },
         });
         // A host's full order: it asked for one.
         const g1 = (
            await build(
               p,
               1,
               context(() => ROWS),
            )
         ).entry;
         // A delta.
         const g2 = await build(
            p,
            2,
            context(() => ROWS),
            g1,
         );
         expect(g2.failure).toBeUndefined();
         // A delta whose merge key repeats, reseeded in the same run.
         const repeated = `SELECT * FROM (VALUES (3::BIGINT, TIMESTAMP '2026-01-03 00:00:00', 3.30::DECIMAL(12,2)), (3, TIMESTAMP '2026-01-03 00:00:00', 3.30)) t(id, updated_at, amount)`;
         expect(
            (
               await build(
                  p,
                  3,
                  context(() => repeated, { reseedInRun: true }),
                  g2.entry,
               )
            ).failure,
         ).toBeUndefined();
         // A delta onto g1, whose table g2 moved past, reseeded too.
         expect(
            (
               await build(
                  p,
                  4,
                  context(() => ROWS, { reseedInRun: true }),
                  g1,
               )
            ).failure,
         ).toBeUndefined();
         // Not incremental: no step.
         await build(
            planned(),
            1,
            context(() => ROWS),
         );
         const steps = await harness.collectAttributes(
            "publisher_materialization_incremental_step_total",
         );
         expect(steps).toEqual([
            { mechanism: "extract", step: "seed", reason: "forced" },
            { mechanism: "extract", step: "delta", reason: "none" },
            {
               mechanism: "extract",
               step: "seed",
               reason: "merge_key_not_unique",
            },
            { mechanism: "extract", step: "seed", reason: "head_mismatch" },
         ]);
      } finally {
         resetMaterializationTelemetryForTesting();
         await harness.shutdown();
      }
   });

   it("reports no read cost as null, never zero", async () => {
      const built = await build(
         planned(),
         1,
         context(() => ROWS),
      );
      expect(built.entry.queryCostBytes).toBeNull();
   });
});

describe("a commit whose reply was lost", () => {
   /** Make the session's tagged COMMIT do `then` instead of answering. */
   function onTaggedCommit(
      then: (
         run: (sql: string) => Promise<unknown>,
         commit: () => Promise<unknown>,
      ) => Promise<never>,
   ) {
      const original = DuckDBConnection.prototype.runSQL;
      let tagged = false;
      return spyOnDuckDB("runSQL").mockImplementation(async function (
         this: DuckDBConnection,
         sql: string,
         ...rest: never[]
      ) {
         if (sql.includes("set_commit_message")) tagged = true;
         if (tagged && sql === "COMMIT") {
            tagged = false;
            return then(
               (s) => original.call(this, s, ...rest),
               () => original.call(this, sql, ...rest),
            );
         }
         return original.call(this, sql, ...rest);
      } as typeof original);
   }

   it("reports the generation when its own commit landed", async () => {
      const spy = onTaggedCommit(async (_run, commit) => {
         await commit();
         throw new Error("server closed the connection unexpectedly");
      });
      try {
         const built = await build(
            planned(),
            1,
            context(() => ROWS),
         );
         expect(built.failure).toBeUndefined();
         expect(typeof built.entry.extract?.snapshot).toBe("number");
      } finally {
         spy.mockRestore();
      }
   });

   it("lets the error stand when nothing committed", async () => {
      const spy = onTaggedCommit(async () => {
         throw new Error("server closed the connection unexpectedly");
      });
      try {
         const failed = await build(
            planned(),
            1,
            context(() => ROWS),
         );
         expect(failed.entry).toBeUndefined();
         expect(failed.failure?.code).toBeUndefined();
         expect(failed.failure?.retryable).toBe(true);
      } finally {
         spy.mockRestore();
      }
   });

   it("is extract-build-conflict when another build's commit holds the generation", async () => {
      const spy = onTaggedCommit(async (run) => {
         await run("ROLLBACK");
         await run("BEGIN TRANSACTION");
         await run(
            `CREATE TABLE lake.main.${ADDRESS}__g1 AS SELECT 7::BIGINT AS id`,
         );
         await run(tagCommitSql("lake", ADDRESS, 1, "another-build"));
         await run("COMMIT");
         throw new Error(
            'duplicate key value violates unique constraint "ducklake_snapshot_pkey"',
         );
      });
      try {
         const failed = await build(
            planned(),
            1,
            context(() => ROWS),
         );
         expect(failed.failure).toMatchObject({
            code: "extract_finding",
            extractFinding: {
               code: "extract-build-conflict",
               fix: [],
               into: extractIntoOf(planned()),
            },
            retryable: true,
         });
      } finally {
         spy.mockRestore();
      }
   });

   it("is extract-generation-unconfirmed when the catalog cannot be read back", async () => {
      const original = DuckDBConnection.prototype.runSQL;
      let lost = false;
      const spy = spyOnDuckDB("runSQL").mockImplementation(async function (
         this: DuckDBConnection,
         sql: string,
         ...rest: never[]
      ) {
         if (lost && sql.includes("ducklake_snapshots")) {
            throw new Error("catalog unreachable");
         }
         const result = await original.call(this, sql, ...rest);
         if (sql.includes("set_commit_message")) lost = true;
         if (lost && sql === "COMMIT") {
            throw new Error("server closed the connection unexpectedly");
         }
         return result;
      } as typeof original);
      try {
         const failed = await build(
            planned(),
            1,
            context(() => ROWS),
         );
         expect(failed.failure).toMatchObject({
            code: "extract_finding",
            extractFinding: { code: "extract-generation-unconfirmed", fix: [] },
            reason: `generation 1 of ${ADDRESS} committed, but its snapshot could not be confirmed: build generation 2 next, and never build 1 again`,
            retryable: false,
         });
      } finally {
         spy.mockRestore();
      }
   });

   it("is extract-generation-unconfirmed when its own tag holds a snapshot that did not change its table", async () => {
      let nonce = "";
      const spy = onTaggedCommit(async (run) => {
         await run("ROLLBACK");
         // This build's tag, on a commit that wrote some other table.
         await run("BEGIN TRANSACTION");
         await run("CREATE TABLE lake.main.elsewhere AS SELECT 1 AS a");
         await run(tagCommitSql("lake", ADDRESS, 1, nonce));
         await run("COMMIT");
         throw new Error("server closed the connection unexpectedly");
      });
      const original = spy.getMockImplementation()!;
      spy.mockImplementation(async function (
         this: DuckDBConnection,
         sql: string,
         ...rest: never[]
      ) {
         nonce = / build (\S+)'/.exec(sql)?.[1] ?? nonce;
         return original.call(this, sql, ...rest);
      } as typeof original);
      try {
         const failed = await build(
            planned(),
            1,
            context(() => ROWS),
         );
         expect(failed.failure).toMatchObject({
            code: "extract_finding",
            extractFinding: { code: "extract-generation-unconfirmed", fix: [] },
            retryable: false,
         });
      } finally {
         spy.mockRestore();
      }
   });
});

const DOWN = "daily__x0123456789abcdef";

/** `daily`, chained on `orders`. */
const daily = () =>
   planned({
      sourceEntityId: DOWN,
      sourceID: "daily_extract@a.malloy",
      target: "credible.daily",
      address: DOWN,
      queryName: "daily_extract",
      originConnection: "credible",
      originDialect: "duckdb",
      sql: `SELECT base."id" AS "id" FROM "lake"."main"."${ADDRESS}" AS base`,
      columns: [{ name: "id", type: "number" }],
      upstreams: ["credible.orders"],
      upstreamAddresses: { "credible.orders": ADDRESS },
   });

describe("a build over a bound build, on a server that holds another in its place", () => {
   const p = planned({
      incremental: { watermark: "updated_at", mergeKey: "id" },
   });
   let bound: ManifestEntry;
   let places: ExtractPlaces;

   beforeEach(async () => {
      bound = (
         await build(
            p,
            1,
            context(() => ROWS),
         )
      ).entry;
      const { snapshot } = bound.extract!;
      const own = (
         await taggedSnapshots((sql) => lake.query(sql), "lake", [ADDRESS])
      ).find((t) => t.snapshot === snapshot)!;
      places = new ExtractPlaces();
      expect(places.standing(own, lake.destination, own)).toBe("here");
      // Another server, its catalog built on by itself: all but the id is equal.
      lake.serveCatalog("another");
      const other = (
         await build(
            p,
            1,
            context(() => ROWS),
         )
      ).entry;
      expect(other.extract!.snapshot).toBe(snapshot);
   });

   /** `daily`, over the bound build its instruction names. */
   async function chain(ctx: ExtractBuildContext) {
      const down = daily();
      const checked = checkExtractInstructions(
         [
            {
               sourceEntityId: DOWN,
               materializedTableId: "m-daily",
               physicalTableName: `${DOWN}__g1`,
               destination: "lake",
               generation: 1,
               extract: { upstreams: [bound] },
            },
         ],
         [p, down],
      );
      expect(checked.problems).toEqual([]);
      const result = await buildExtracts(checked.extracts, {
         ...ctx,
         managedSchemas: async () => new Set(),
      });
      return result.failures[DOWN]?.reason;
   }

   it("does not extend it, nor copy it", async () => {
      const extended = await build(
         p,
         2,
         context(() => ROWS, { places }),
         bound,
      );
      expect(extended.failure?.reason).toContain(
         "or its catalog there holds another build: reseed with a full generation",
      );
      expect(await chain(context(() => ROWS, { places }))).toContain(
         "or its catalog there holds another build: build credible.orders again first",
      );
   });

   it("does not extend a commit with no tag of ours in its place", async () => {
      await lake.query(
         `INSERT INTO lake.main.${ADDRESS}__g1 VALUES (3, TIMESTAMP '2026-01-03', 3.30)`,
      );
      const [head] = await lake.query(
         "SELECT max(snapshot_id)::INTEGER AS s FROM ducklake_snapshots('lake')",
      );
      const snapshot = Number(head.s);
      const at = { address: ADDRESS, generation: 1, snapshot };
      const base = { ...bound, extract: { ...bound.extract!, snapshot } };
      places.standing(at, lake.destination, { ...at, nonce: "own" });
      const extended = await build(
         p,
         2,
         context(() => ROWS, { places }),
         base,
      );
      expect(extended.failure?.reason).toContain(
         "or its catalog there holds another build",
      );
   });

   it("does both on the server that has it", async () => {
      lake.serveCatalog(FIRST_CATALOG);
      expect(await chain(context(() => ROWS, { places }))).toBeUndefined();
      const extended = await build(
         p,
         2,
         context(() => ROWS, { places }),
         bound,
      );
      expect(extended.failure).toBeUndefined();
   });
});

describe("a chained full generation, and a cancel after COMMIT", () => {
   /** `orders`, and `daily`, chained on it: built together, upstream first. */
   async function buildChain(
      ctx: ExtractBuildContext,
   ): Promise<Awaited<ReturnType<typeof build>>> {
      const up = planned();
      const down = daily();
      const checked = checkExtractInstructions(
         [up, down].map((p) => ({
            sourceEntityId: p.sourceEntityId,
            materializedTableId: `m-${p.address}`,
            physicalTableName: `${p.address}__g1`,
            destination: "lake",
            generation: 1,
            extract: {},
         })),
         [up, down],
      );
      expect(checked.problems).toEqual([]);
      // The extract schema is `main` here, so no other schema is managed.
      const result = await buildExtracts(checked.extracts, {
         ...ctx,
         managedSchemas: async () => new Set(),
      });
      return {
         entry: result.entries[DOWN],
         failure: result.failures[DOWN],
      };
   }

   /** Make `address`'s tagged COMMIT do `then` instead of answering. */
   function onCommitOf(
      address: string,
      then: (commit: () => Promise<unknown>) => Promise<unknown>,
   ) {
      const original = DuckDBConnection.prototype.runSQL;
      let tagged = false;
      return spyOnDuckDB("runSQL").mockImplementation(async function (
         this: DuckDBConnection,
         sql: string,
         ...rest: never[]
      ) {
         if (sql.includes("set_commit_message") && sql.includes(address)) {
            tagged = true;
         }
         if (tagged && sql === "COMMIT") {
            tagged = false;
            return then(() => original.call(this, sql, ...rest));
         }
         return original.call(this, sql, ...rest);
      } as typeof original);
   }

   it("reports a chained generation whose own commit landed though its reply was lost", async () => {
      const spy = onCommitOf(DOWN, async (commit) => {
         await commit();
         throw new Error("server closed the connection unexpectedly");
      });
      try {
         const built = await buildChain(context(() => ROWS));
         expect(built.failure).toBeUndefined();
         expect(typeof built.entry?.extract?.snapshot).toBe("number");
      } finally {
         spy.mockRestore();
      }
   });

   it("reports a generation whose run was cancelled just after its COMMIT returned", async () => {
      for (const which of ["origin", "chained"] as const) {
         lake.restore();
         lake = await fileLake();
         const cancel = new AbortController();
         const spy = onCommitOf(
            which === "origin" ? ADDRESS : DOWN,
            async (commit) => {
               const answered = await commit();
               cancel.abort();
               return answered;
            },
         );
         try {
            const ctx = context(() => ROWS, { signal: cancel.signal });
            const built =
               which === "origin"
                  ? await build(planned(), 1, ctx)
                  : await buildChain(ctx);
            expect([which, built.failure === undefined]).toEqual([which, true]);
            expect(typeof built.entry?.extract?.snapshot).toBe("number");
         } finally {
            spy.mockRestore();
         }
      }
   });
});

describe("an extract build's origin reads", () => {
   withQueryMetadataOn();

   /** A context whose origin read records the metadata each read carries. */
   function tagged(bags: unknown[]): ExtractBuildContext {
      return context(() => ROWS, {
         environment: {
            getApiConnection: () =>
               ({
                  name: "pg",
                  type: "postgres",
                  queryMetadata: { deployment: "eu", billing: "self" },
                  queryMetadataEnforced: { billing: "cc-1" },
               }) as never,
            getStorageDestination: () => lake.destination,
            getEnvironmentPath: () => lake.environmentPath,
         },
         buildMetadata: {
            packageMaterialization: {
               queryMetadata: { team: "finance", billing: "team" },
            } as never,
            context: { queryClass: "materialize", runId: "run-7" },
         },
         deps: {
            ...deps(() => ROWS),
            read: async (_s, _t, _h, _sql, queryMetadata) => {
               bags.push(queryMetadata);
               return { selectSQL: ROWS, jobId: null, cost: null };
            },
         },
      });
   }

   const expected = {
      deployment: "eu",
      team: "finance",
      // The connection's enforced layer wins over every declared one.
      billing: "cc-1",
      class: "materialize",
      run_id: "run-7",
      source: "orders_extract",
   };

   it("carry the run's query metadata, full and incremental, the enforced layer winning", async () => {
      const bags: unknown[] = [];
      const p = planned({ incremental: { watermark: "updated_at" } });
      const first = await build(p, 1, tagged(bags));
      expect(first.failure).toBeUndefined();
      const second = await build(p, 2, tagged(bags), first.entry);
      expect(second.failure).toBeUndefined();
      expect(bags).toEqual([expected, expected]);
   });

   it("carry an #(extract)'s query_metadata, hand-written or rewritten from storage=, over the package's, the enforced layer still winning", async () => {
      const bags: unknown[] = [];
      const built = await build(
         planned({ queryMetadata: { team: "growth", billing: "mine" } }),
         1,
         tagged(bags),
      );
      expect(built.failure).toBeUndefined();
      expect(bags).toEqual([{ ...expected, team: "growth" }]);
   });

   it("carry their file's ## and source's #@ query_metadata as a query against that source does: package, file, source, then the #(extract)'s own, the enforced layer still winning", async () => {
      const bags: unknown[] = [];
      const built = await build(
         planned({
            modelQueryMetadata: {
               team: "ops",
               surface: "marts",
               tier: "model",
               zone: "model",
               billing: "model",
            },
            sourceQueryMetadata: {
               tier: "source",
               zone: "source",
               billing: "source",
            },
            queryMetadata: { zone: "declaration" },
         }),
         1,
         tagged(bags),
      );
      expect(built.failure).toBeUndefined();
      expect(bags).toEqual([
         {
            ...expected,
            team: "ops",
            surface: "marts",
            tier: "source",
            zone: "declaration",
         },
      ]);
   });

   it("carry a hand-written extract's file's ## query_metadata, a context name in it dropped", async () => {
      const bags: unknown[] = [];
      const built = await build(
         planned({
            modelQueryMetadata: { surface: "marts", run_id: "forged" },
         }),
         1,
         tagged(bags),
      );
      expect(built.failure).toBeUndefined();
      expect(bags).toEqual([{ ...expected, surface: "marts" }]);
   });
});

describe("a destination's configured metadata schema", () => {
   const configured = async (attached: string, named: string) => {
      lake.restore();
      lake = await fileLake("lake", { attached, configured: named });
   };

   it("builds a full generation, reading its table's id in that schema", async () => {
      await configured("meta", "meta");
      const g1 = await build(
         planned(),
         1,
         context(() => ROWS),
      );
      expect(g1.failure).toBeUndefined();
      expect(typeof g1.entry.extract?.snapshot).toBe("number");
      // Not incremental: it records no boundary, so names no rule.
      expect(g1.entry.extract?.markRule).toBeUndefined();
   });

   it("extends a generation, its head read in that schema", async () => {
      await configured("meta", "meta");
      const p = planned({ incremental: { watermark: "updated_at" } });
      const g1 = (
         await build(
            p,
            1,
            context(() => ROWS),
         )
      ).entry;
      const later = `SELECT * FROM (VALUES (3::BIGINT, TIMESTAMP '2026-01-03 00:00:00', 3.30::DECIMAL(12,2))) t(id, updated_at, amount)`;
      const g2 = await build(
         p,
         2,
         context(() => later),
         g1,
      );
      expect(g2.failure).toBeUndefined();
      expect(g2.entry.extract?.base).toEqual({ generation: 1 });
      // A zone-less timestamp's boundary, full or delta, is capped twelve
      // hours behind the build's clock.
      expect(g1.extract?.markRule).toBe("zoneless_clock_minus_12h");
      expect(g2.entry.extract?.markRule).toBe("zoneless_clock_minus_12h");
      // The range from the mark (row 2's) is replaced by what the stubbed
      // origin answers: row 3 alone.
      expect(await ids(`${ADDRESS}__g1`, g2.entry.extract!.snapshot!)).toEqual([
         1, 3,
      ]);
   });

   it("fails closed, unconfirmed and not retryable, when the configured schema is not the attached one", async () => {
      await configured("meta", "other");
      const failed = await build(
         planned(),
         1,
         context(() => ROWS),
      );
      expect(failed.failure).toMatchObject({
         code: "extract_finding",
         extractFinding: { code: "extract-generation-unconfirmed", fix: [] },
         retryable: false,
      });
   });
});

describe("a standalone run's extract orders", () => {
   const orderOf = async (
      p: PlannedExtract,
      prior: Record<string, ManifestEntry>,
      reseed = false,
   ) => {
      const [order] = await autoExtractOrders([p], prior, {
         environment: context(() => ROWS).environment,
         runId: "run",
         reseed,
      });
      return {
         generation: order.generation,
         mode: order.mode,
         table: order.table,
         base: order.base,
      };
   };

   it("starts at a full generation 1, then extends the newest one while it is the table's head", async () => {
      const p = planned({ incremental: { watermark: "updated_at" } });
      expect(await orderOf(p, {})).toEqual({
         generation: 1,
         mode: "full",
         table: `${ADDRESS}__g1`,
         base: undefined,
      });
      const g1 = (
         await build(
            p,
            1,
            context(() => ROWS),
         )
      ).entry;
      expect(await orderOf(p, { [ADDRESS]: g1 })).toEqual({
         generation: 2,
         mode: "incremental",
         table: `${ADDRESS}__g1`,
         base: 1,
      });
      // A reseed, or an extract that is not incremental, builds in full.
      expect((await orderOf(p, { [ADDRESS]: g1 }, true)).mode).toBe("full");
      expect((await orderOf(planned(), { [ADDRESS]: g1 })).mode).toBe("full");
      // And an incremental one's full order says why, for the step counter.
      const [first] = await autoExtractOrders(
         [p],
         {},
         {
            environment: context(() => ROWS).environment,
            runId: "run",
            reseed: false,
         },
      );
      expect(first.fullReason).toBe("no_boundary");
      const [reseeded] = await autoExtractOrders(
         [p],
         { [ADDRESS]: g1 },
         {
            environment: context(() => ROWS).environment,
            runId: "run",
            reseed: true,
         },
      );
      expect(reseeded.fullReason).toBe("forced");
      // A prior generation whose table the destination no longer lists:
      // base_snapshot_missing, not head_mismatch (its head cannot be read).
      await lake.query(`DROP TABLE "lake"."main"."${ADDRESS}__g1"`);
      const [missing] = await autoExtractOrders(
         [p],
         { [ADDRESS]: g1 },
         {
            environment: context(() => ROWS).environment,
            runId: "run",
            reseed: false,
         },
      );
      expect([missing.mode, missing.fullReason]).toEqual([
         "full",
         "base_snapshot_missing",
      ]);
   });

   it("numbers past a generation the catalog tags, in full, when the run's records do not know it", async () => {
      const p = planned({ incremental: { watermark: "updated_at" } });
      const g1 = (
         await build(
            p,
            1,
            context(() => ROWS),
         )
      ).entry;
      await lake.query(
         "BEGIN TRANSACTION",
         `INSERT INTO lake.main.${ADDRESS}__g1 VALUES (3, TIMESTAMP '2026-01-03', 3.30)`,
         tagCommitSql("lake", ADDRESS, 4),
         "COMMIT",
      );
      expect(await orderOf(p, { [ADDRESS]: g1 })).toEqual({
         generation: 5,
         mode: "full",
         table: `${ADDRESS}__g5`,
         base: undefined,
      });
   });
});

describe("extractDataAsOf", () => {
   const NOW = new Date("2026-12-14T00:00:00.000Z");
   const now = () => NOW;
   const OLD = "2026-12-01T00:00:00.000Z";
   const MID = "2026-12-05T00:00:00.000Z";
   const NEW = "2026-12-10T00:00:00.000Z";

   it("is the oldest input of either kind, never younger than a stored table it reads", () => {
      expect(extractDataAsOf([NEW], [OLD], now)).toBe(OLD);
      expect(extractDataAsOf([OLD], [NEW], now)).toBe(OLD);
      expect(extractDataAsOf([NEW, MID], [], now)).toBe(MID);
      expect(extractDataAsOf([], [NEW, MID], now)).toBe(MID);
   });

   it("is the run's start from the origin, and undefined when an input does not parse", () => {
      expect(extractDataAsOf([], [], now)).toBe(NOW.toISOString());
      expect(extractDataAsOf([NEW], ["not a date"], now)).toBeUndefined();
      expect(extractDataAsOf([""], [], now)).toBeUndefined();
   });
});
