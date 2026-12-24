// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Reclaimer.dropDestinationTable's guards (`drop-storage-materialized-table`),
 * one by one: what refuses and with which reason. The guards run before the
 * drop; a drop that passes them all reaches a destination this harness does
 * not configure, so it fails with "could not be dropped", which is how a
 * case below shows the guards let it through.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { fileLake, type FileLake } from "../../../test_helpers/extract_lake";
import {
   InvalidArgumentError,
   MaterializationConflictError,
   MaterializationNotFoundError,
   MaterializedTableDropRefusedError,
   TableNotFoundError,
} from "../../../errors";
import type { Materialization } from "../../../storage/DatabaseInterface";
import type { ManifestEntry } from "../domain/types";
import { WRITES_KEY } from "../domain/serving_line";
import { stagingSuffix } from "./build_table_names";
import { Reclaimer } from "./reclaimer";

const ENV_ID = "env-1";
const PKG = "pa";
const DEST = "lake";
const TABLE = "orders__x0123456789abcdef__g3";
/** The next generation's table, which a newer run records. */
const NEXT = "orders__x0123456789abcdef__g4";

function entry(
   physicalTableName: string,
   extra: Partial<ManifestEntry> = {},
): ManifestEntry {
   return {
      sourceEntityId: "orders__x0123456789abcdef",
      sourceName: "orders",
      physicalTableName,
      storageDestinationName: DEST,
      ...extra,
   } as ManifestEntry;
}

function run(
   id: string,
   status: string,
   entries: ManifestEntry[],
   version: string | null = null,
): Materialization {
   return {
      id,
      environmentId: ENV_ID,
      packageName: PKG,
      version,
      status,
      manifest: {
         entries: Object.fromEntries(entries.map((e) => [e.sourceEntityId, e])),
      },
      metadata: { mode: "auto" },
      mode: "auto",
      error: null,
      createdAt: new Date(
         Date.parse("2026-12-01T00:00:00Z") + Number(id) * 1000,
      ),
      completedAt: null,
   } as unknown as Materialization;
}

function drop(
   runs: Materialization[],
   options: {
      materializationId?: string;
      table?: string;
      bound?: string[];
      /** What the loaded package is bound to in a database. */
      databaseBound?: string[];
      /** The loaded package's host lacks boundStorageTableNames (old types, plain JS). */
      unboundHost?: boolean;
      archived?: string[];
      /** Versions a host owns (bound to a host manifest, or built by one). */
      hostOwned?: string[];
      /** A destination the drop reaches; absent, none is configured. */
      lake?: FileLake;
   } = {},
): Promise<unknown> {
   const loaded = options.unboundHost
      ? { getPackageName: () => PKG }
      : {
           getPackageName: () => PKG,
           boundStorageTableNames: () => options.bound ?? [],
           boundTableNames: () => options.databaseBound ?? [],
        };
   const environment = {
      getEnvironmentName: () => "e1",
      getLoadedPackages: () => [loaded],
      getVersionService: () => null,
      getStorageDestination: () => {
         if (options.lake) return options.lake.destination;
         throw new Error("no destination in this harness");
      },
      getEnvironmentPath: () => options.lake?.environmentPath ?? "/tmp",
      // No registered manifest (drop_registered_manifest.spec.ts has them).
      registeredManifests: async () => [],
      readRegisteredManifest: async () => ({
         tableNameManifest: {},
         extractEntries: {},
      }),
   };
   const reclaimer = new Reclaimer({
      repository: () =>
         ({
            listMaterializations: async () => runs,
            // 1.0.0 and 2.0.0 are listed (archived when named so); any
            // other version is deleted.
            listVersionsByEnvironment: async () =>
               ["1.0.0", "2.0.0"].map((v) => ({
                  packageName: PKG,
                  versionId: v,
                  archivedAt: options.archived?.includes(v) ? new Date() : null,
                  manifestPath: null,
                  hostOwned: options.hostOwned?.includes(v) ?? false,
               })),
         }) as never,
      host: {} as never,
      lifecycle: {} as never,
      dropManifestEntries: async () => [],
   });
   return reclaimer.dropDestinationTable({
      environment: environment as never,
      environmentId: ENV_ID,
      packageName: PKG,
      destinationName: DEST,
      physicalTableName: options.table ?? TABLE,
      ...(options.materializationId
         ? { materializationId: options.materializationId }
         : {}),
   });
}

async function refusal(p: Promise<unknown>): Promise<Error> {
   return p.then(
      () => {
         throw new Error("expected a refusal");
      },
      (error: Error) => error,
   );
}

describe("drop-storage-materialized-table's guards", () => {
   it("refuses while a run of the package is active", async () => {
      const error = await refusal(
         drop([
            run("1", "MANIFEST_FILE_READY", [entry(TABLE)]),
            run("2", "BUILDING", []),
         ]),
      );
      expect(error).toBeInstanceOf(MaterializationConflictError);
   });

   it("404s a materializationId that is not the package's", async () => {
      const error = await refusal(
         drop([run("1", "MANIFEST_FILE_READY", [entry(TABLE)])], {
            materializationId: "9",
         }),
      );
      expect(error).toBeInstanceOf(MaterializationNotFoundError);
   });

   it("refuses TABLE_IN_USE while a committed run of a loaded version names it", async () => {
      const error = await refusal(
         drop([run("1", "MANIFEST_FILE_READY", [entry(TABLE)], "1.0.0")]),
      );
      expect(error).toBeInstanceOf(MaterializedTableDropRefusedError);
      expect((error as MaterializedTableDropRefusedError).reason).toBe(
         "TABLE_IN_USE",
      );
      expect((error as MaterializedTableDropRefusedError).heldBy).toEqual({
         packageName: PKG,
         versionId: "1.0.0",
         loaded: false,
         via: "run",
      });
   });

   it("does not count the runs of an archived version that no registered version serves", async () => {
      // 2.0.0's own newer run is what it serves: 1.0.0's run is only an
      // older link of the chain.
      const error = await refusal(
         drop(
            [
               run("1", "MANIFEST_FILE_READY", [entry(TABLE)], "1.0.0"),
               run("2", "MANIFEST_FILE_READY", [entry(NEXT)], "2.0.0"),
            ],
            { archived: ["1.0.0"] },
         ),
      );
      // Past every guard, to the drop this harness cannot reach.
      expect(error.message).toContain("could not be dropped");
   });

   it("refuses TABLE_IN_USE when an unarchived version that is not loaded would serve an archived version's package-scope run", async () => {
      // 1.0.0 is archived and its auto run (scope: package) recorded the
      // generation; 2.0.0 is registered, not loaded and has no run of its
      // own, so its next load binds 1.0.0's run from the store.
      const error = await refusal(
         drop([run("1", "MANIFEST_FILE_READY", [entry(TABLE)], "1.0.0")], {
            archived: ["1.0.0"],
         }),
      );
      expect((error as MaterializedTableDropRefusedError).reason).toBe(
         "TABLE_IN_USE",
      );
      expect(error.message).toContain("version 2.0.0");
      expect((error as MaterializedTableDropRefusedError).heldBy).toEqual({
         packageName: PKG,
         versionId: "2.0.0",
         loaded: false,
         via: "run",
      });
   });

   it("does not count a host-owned version as serving an archived version's run: it serves its host's manifest or live", async () => {
      // As above, but 2.0.0 is host-owned with its manifest cleared: it
      // serves live and never binds 1.0.0's run from the store.
      const error = await refusal(
         drop([run("1", "MANIFEST_FILE_READY", [entry(TABLE)], "1.0.0")], {
            archived: ["1.0.0"],
            hostOwned: ["2.0.0"],
         }),
      );
      expect(error.message).toContain("could not be dropped");
   });

   it("does not count the runs of a deleted version that no registered version serves", async () => {
      const error = await refusal(
         drop([
            run("1", "MANIFEST_FILE_READY", [entry(TABLE)], "0.9.0"),
            run("2", "MANIFEST_FILE_READY", [entry(NEXT)], "2.0.0"),
         ]),
      );
      expect(error.message).toContain("could not be dropped");
   });

   it("refuses TABLE_IN_USE while a loaded copy is bound to it", async () => {
      const error = await refusal(
         drop([run("1", "FAILED", [entry(TABLE)])], { bound: [TABLE] }),
      );
      expect((error as MaterializedTableDropRefusedError).reason).toBe(
         "TABLE_IN_USE",
      );
      expect(error.message).toContain("is bound to it");
      expect((error as MaterializedTableDropRefusedError).heldBy).toEqual({
         packageName: PKG,
         loaded: true,
         via: "binding",
      });
   });

   it("refuses TABLE_IN_USE while a loaded copy's database binding names it, as every reclaim keeps it", async () => {
      const error = await refusal(
         drop([run("1", "FAILED", [entry(TABLE)])], {
            databaseBound: [`analytics.${TABLE.toUpperCase()}`],
         }),
      );
      expect((error as MaterializedTableDropRefusedError).reason).toBe(
         "TABLE_IN_USE",
      );
   });

   it("refuses TABLE_IN_USE while a loaded copy's host cannot say which tables it is bound to", async () => {
      const error = await refusal(
         drop([run("1", "FAILED", [entry(TABLE)])], { unboundHost: true }),
      );
      expect((error as MaterializedTableDropRefusedError).reason).toBe(
         "TABLE_IN_USE",
      );
      expect(error.message).toContain(
         "cannot say which tables it is bound to (its host does not implement boundStorageTableNames)",
      );
   });

   it("404s TABLE_NOT_FOUND when no run record names the table here", async () => {
      const error = await refusal(
         drop([
            run("1", "MANIFEST_FILE_READY", [
               entry(TABLE, { storageDestinationName: "other" }),
            ]),
         ]),
      );
      expect(error).toBeInstanceOf(TableNotFoundError);
   });

   it("404s TABLE_NOT_FOUND when only an ingest's table of another schema has the name", async () => {
      const ingested = entry(`shop.${TABLE}`, { dlt: {} } as object);
      const error = await refusal(
         // A deleted version's run, so nothing holds the table.
         drop([
            run("1", "MANIFEST_FILE_READY", [ingested], "0.9.0"),
            run("2", "MANIFEST_FILE_READY", [entry(NEXT)], "2.0.0"),
         ]),
      );
      expect(error).toBeInstanceOf(TableNotFoundError);
   });

   it("refuses a build's staging copy, which goes with its table", async () => {
      const e = entry(TABLE);
      const error = await refusal(
         drop([run("1", "FAILED", [e])], {
            table: `${TABLE}${stagingSuffix(e.sourceEntityId)}`,
         }),
      );
      expect(error).toBeInstanceOf(InvalidArgumentError);
   });
});

describe.skipIf(process.platform === "win32")(
   "drop-storage-materialized-table on a table an earlier release recorded in a destination",
   () => {
      // A stored (not extract) table a release that placed stored tables in
      // a destination built: its entry names the destination.
      const OLD = "amounts_built_by_0_18";
      const built = run(
         "1",
         "MANIFEST_FILE_READY",
         [
            entry(OLD, {
               sourceEntityId: "amounts__xaaaaaaaaaaaaaaaa",
               sourceName: "amounts",
            }),
         ],
         "1.0.0",
      );
      const replaced = run("2", "MANIFEST_FILE_READY", [], "1.0.0");
      let lake: FileLake;

      beforeAll(async () => {
         lake = await fileLake(DEST);
         await lake.query(`CREATE TABLE ${DEST}.main.${OLD} AS SELECT 1 AS id`);
      }, 60_000);

      afterAll(() => lake?.restore());

      const tables = async () =>
         (
            await lake.query(
               `SELECT table_name FROM duckdb_tables() WHERE database_name = '${DEST}'`,
            )
         ).map((r) => String(r.table_name));

      it("drops it by the id of the run that built it, and a second call answers the same", async () => {
         const runs = [built, replaced];
         const options = { materializationId: "1", table: OLD, lake };
         await drop(runs, options);
         expect(await tables()).not.toContain(OLD);
         // Idempotent: the table is gone, the record still names it.
         await drop(runs, options);
         expect(await tables()).not.toContain(OLD);
      });

      // A build that failed before it committed: its manifest names
      // nothing, its recorded writes name the table.
      const failed = {
         ...run("3", "FAILED", []),
         metadata: {
            mode: "auto",
            [WRITES_KEY]: [
               {
                  sourceEntityId: "orders__x0123456789abcdef",
                  physicalTableName: TABLE,
                  connectionName: "pg",
                  storageDestinationName: DEST,
               },
            ],
         },
      } as unknown as Materialization;

      it("404s TABLE_NOT_FOUND for a table that is there when only a failed run's recorded writes name it", async () => {
         await lake.query(
            `CREATE TABLE ${DEST}.main.${TABLE} AS SELECT 1 AS id`,
         );
         const error = await refusal(drop([failed], { lake }));
         expect(error).toBeInstanceOf(TableNotFoundError);
         expect(await tables()).toContain(TABLE);
         await lake.query(`DROP TABLE ${DEST}.main.${TABLE}`);
      });

      it("answers a retried drop of a failed build's table that is gone, which only its recorded writes name, as absent", async () => {
         expect(await tables()).not.toContain(TABLE);
         expect(await drop([failed], { lake })).toBe("absent");
      });

      it("404s TABLE_NOT_FOUND for a gone table when only a failed ingest's recorded write, in a schema of its own, has the name", async () => {
         const ingest = {
            ...failed,
            metadata: {
               [WRITES_KEY]: [
                  {
                     sourceEntityId: "a",
                     physicalTableName: `shop.${TABLE}`,
                     connectionName: "pg",
                     storageDestinationName: DEST,
                     dlt: {},
                  },
               ],
            },
         } as unknown as Materialization;
         expect(await refusal(drop([ingest], { lake }))).toBeInstanceOf(
            TableNotFoundError,
         );
      });

      it("404s TABLE_NOT_FOUND once no run record names it", async () => {
         const error = await refusal(drop([replaced], { table: OLD, lake }));
         expect(error).toBeInstanceOf(TableNotFoundError);
      });
   },
);
