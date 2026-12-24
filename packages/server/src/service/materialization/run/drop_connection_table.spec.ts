// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Reclaimer.dropConnectionTable's guards, one by one, against a connection
 * whose answers to the ownership probe are the test's: what refuses, with
 * which reason, what is dropped and how it is quoted in each registered
 * dialect, the locks it takes and in what order, and what it counts. The
 * real drops (DuckDB, DuckLake, Postgres) are
 * tests/component/drop_materialized_table.component.spec.ts.
 */

import type { Connection as MalloyConnection } from "@malloydata/malloy";
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import {
   InvalidArgumentError,
   MaterializationConflictError,
   MaterializationNotFoundError,
   MaterializedTableDropRefusedError,
   TableNotFoundError,
} from "../../../errors";
import { resetMaterializationTelemetryForTesting } from "../../../materialization_metrics";
import type {
   Materialization,
   MaterializationTarget,
} from "../../../storage/DatabaseInterface";
import {
   startMetricsHarness,
   type MetricsHarness,
} from "../../../test_helpers/metrics_harness";
import { TablePath } from "../../core/quoting";
import type { DialectName } from "../domain/dialect";
import type { ManifestEntry } from "../domain/types";
import {
   backupSuffix,
   runBackupNameOf,
   stagingSuffix,
} from "./build_table_names";
import { Reclaimer } from "./reclaimer";
import { KeyedLock } from "../../locks";
import { ownedTableComment, withOwnedNameLock } from "./table_ownership";

const ENV = "e1";
const ENV_ID = "env-1";
const PKG = "pa";
const CONN = "warehouse";
const TABLE = "analytics.orders_t";
/** Where the warehouse's catalog says TABLE is, as the probe reports it. */
const LOC = `warehouse_db.${TABLE}`;
/** This package's mark, naming the place it was written at. */
const OWN = ownedTableComment(`${ENV}/${PKG}`, LOC);
const OTHER = ownedTableComment(`${ENV}/pb`, LOC);

/** What the probe finds at the name: rows of {kind, comment}, or a throw. */
type Holder = { kind: string; comment: string | null }[] | "fails";

interface Harness {
   reclaimer: Reclaimer;
   statements: string[];
   locks: string[];
   drop(options?: {
      materializationId?: string;
      physicalTableName?: string;
   }): Promise<"dropped" | "absent">;
}

function entry(
   physicalTableName: string,
   extra: Partial<ManifestEntry> = {},
): ManifestEntry {
   return {
      sourceEntityId: "abcdef0123456789",
      sourceName: "orders",
      physicalTableName,
      connectionName: CONN,
      ...extra,
   } as ManifestEntry;
}

function run(
   id: string,
   status: string,
   entries: ManifestEntry[],
   extra: Partial<Materialization> = {},
): Materialization {
   return {
      id,
      environmentId: ENV_ID,
      packageName: PKG,
      version: null,
      status,
      manifest: {
         entries: Object.fromEntries(entries.map((e) => [e.sourceEntityId, e])),
      },
      metadata: { mode: "orchestrated" },
      mode: "orchestrated",
      error: null,
      createdAt: new Date(
         Date.parse("2026-11-01T00:00:00Z") +
            Number(id.replace(/\D/g, "") || 0) * 1000,
      ),
      completedAt: null,
      ...extra,
   } as unknown as Materialization;
}

function harness(
   holder: Holder,
   options: {
      dialect?: string;
      runs?: Materialization[];
      bound?: string[];
      versionBound?: string[];
      /** What the loaded package is bound to in a storage destination. */
      storageBound?: string[];
      /** The loaded package's host lacks boundTableNames (old types, plain JS). */
      unboundHost?: boolean;
      /** What the warehouse throws for the table's DROP. */
      dropError?: unknown | ((sql: string) => unknown);
      /** The target rows of every run. */
      targets?: Partial<MaterializationTarget>[];
      /** The package's lock, as a real one, which a load also takes. */
      packageLock?: KeyedLock;
   } = {},
): Harness {
   const statements: string[] = [];
   const locks: string[] = [];
   const dialect = options.dialect ?? "postgres";
   const connection = {
      name: CONN,
      dialectName: dialect,
      runSQL: async (sql: string) => {
         if (/^DROP /.test(sql)) {
            const failure =
               typeof options.dropError === "function"
                  ? (options.dropError as (sql: string) => unknown)(sql)
                  : options.dropError;
            if (failure) throw failure;
            locks.push("drop");
            statements.push(sql);
            return { rows: [] };
         }
         if (/^(COMMENT|ALTER)/.test(sql)) {
            statements.push(sql);
            return { rows: [] };
         }
         if (holder === "fails")
            throw new Error("permission denied for schema");
         return { rows: holder };
      },
   } as unknown as MalloyConnection;
   const loaded = options.unboundHost
      ? { getPackageName: () => PKG }
      : {
           getPackageName: () => PKG,
           boundTableNames: () => options.bound ?? [],
           boundStorageTableNames: () => options.storageBound ?? [],
        };
   const version = {
      getPackageName: () => "pv",
      boundTableNames: () => options.versionBound ?? [],
      boundStorageTableNames: () => [],
   };
   const environment = {
      getEnvironmentName: () => ENV,
      getApiConnection: () => ({}),
      getLoadedPackages: () => [loaded],
      getVersionService: () => (options.versionBound ? {} : null),
      peekVersion: (pkg: string, v: string) =>
         pkg === "pv" && v === "1.0.0" ? version : undefined,
      // No registered manifest (drop_registered_manifest.spec.ts has them).
      registeredManifests: async () => [],
      readRegisteredManifest: async () => ({
         tableNameManifest: {},
         extractEntries: {},
      }),
   };
   const runs = options.runs ?? [];
   const reclaimer = new Reclaimer({
      repository: () =>
         ({
            listMaterializations: async () => runs,
            listMaterializationTargets: async () => options.targets ?? [],
            listVersionsByEnvironment: async () => [
               { packageName: "pv", versionId: "1.0.0" },
            ],
         }) as never,
      host: {} as never,
      lifecycle: {} as never,
      dropManifestEntries: async () => [],
      withRunLock: async (_e, _i, pkg, versionId, fn) => {
         locks.push(`run:${pkg}:${versionId ?? "-"}`);
         return options.packageLock
            ? options.packageLock.withLock(pkg, fn)
            : fn();
      },
      withTableLock: async (_i, pkg, fn) => {
         locks.push(`table:${pkg}`);
         return fn();
      },
   });
   return {
      reclaimer,
      statements,
      locks,
      drop: (o = {}) =>
         reclaimer.dropConnectionTable({
            environment: environment as never,
            environmentName: ENV,
            environmentId: ENV_ID,
            packageName: PKG,
            connectionName: CONN,
            connection,
            physicalTableName: o.physicalTableName ?? TABLE,
            ...(o.materializationId
               ? { materializationId: o.materializationId }
               : {}),
         }),
   };
}

/**
 * One table at `location` (`database.schema.name`, the probe's reading of
 * where it is, as its three columns).
 */
const table = (comment: string | null, location: string | null = LOC) => {
   const [database, schema, name] = location?.split(".") ?? [];
   return [
      {
         kind: "BASE TABLE",
         comment,
         location_database: database ?? null,
         location_schema: schema ?? null,
         location_name: name ?? null,
      },
   ];
};

async function refusal(p: Promise<unknown>): Promise<Error> {
   return p.then(
      () => {
         throw new Error("expected a refusal");
      },
      (err: unknown) => err as Error,
   );
}

async function expectReason(
   p: Promise<unknown>,
   reason: string,
   text?: string,
): Promise<void> {
   const err = await refusal(p);
   expect(err).toBeInstanceOf(MaterializedTableDropRefusedError);
   expect((err as MaterializedTableDropRefusedError).reason as string).toBe(
      reason,
   );
   if (text) expect(err.message).toContain(text);
}

/** The holder a `TABLE_IN_USE` refusal names (`heldBy`). */
async function heldBy(p: Promise<unknown>): Promise<unknown> {
   const err = await refusal(p);
   expect((err as MaterializedTableDropRefusedError).reason as string).toBe(
      "TABLE_IN_USE",
   );
   return (err as MaterializedTableDropRefusedError).heldBy;
}

let metrics: MetricsHarness;
beforeEach(async () => {
   resetMaterializationTelemetryForTesting();
   metrics = await startMetricsHarness();
});
afterEach(async () => {
   await metrics.shutdown();
});

describe("ownership", () => {
   it("drops a table marked as this package's, under the package, table and name locks in that order", async () => {
      const h = harness(table(OWN));
      expect(await h.drop()).toBe("dropped");
      expect(h.statements).toEqual([
         `DROP TABLE IF EXISTS "analytics"."orders_t"`,
      ]);
      expect(h.locks).toEqual([`run:${PKG}:-`, `table:${PKG}`, "drop"]);
      expect(
         await metrics.collectCounter(
            "publisher_materialization_drop_tables_total",
            { outcome: "success", tier: "database", occasion: "caller" },
         ),
      ).toBe(1);
   });

   it("refuses a table another package marked, without naming that package: TABLE_OWNED_ELSEWHERE", async () => {
      const h = harness(table(OTHER));
      const err = await refusal(h.drop());
      expect((err as MaterializedTableDropRefusedError).reason as string).toBe(
         "TABLE_OWNED_ELSEWHERE",
      );
      expect(err.message).not.toContain("pb");
      expect(h.statements).toEqual([]);
   });

   it("refuses a view Publisher did not make: TABLE_OWNED_ELSEWHERE", async () => {
      const h = harness([{ kind: "VIEW", comment: null }]);
      await expectReason(h.drop(), "TABLE_OWNED_ELSEWHERE");
      expect(h.statements).toEqual([]);
   });

   it("refuses an unmarked table no run is named for: TABLE_OWNERSHIP_UNVERIFIED", async () => {
      const h = harness(table(null));
      await expectReason(
         h.drop(),
         "TABLE_OWNERSHIP_UNVERIFIED",
         "Pass the materializationId",
      );
      expect(h.statements).toEqual([]);
   });

   it("drops an unmarked table the named terminal run records on this connection, with its leftovers", async () => {
      const recorded = entry(TABLE);
      const h = harness(table(null), {
         runs: [run("r1", "FAILED", [recorded])],
      });
      expect(await h.drop({ materializationId: "r1" })).toBe("dropped");
      const id = recorded.sourceEntityId;
      expect(h.statements).toEqual([
         `DROP TABLE IF EXISTS "analytics"."orders_t"`,
         `DROP TABLE IF EXISTS ${TablePath.renderManifest(`${TABLE}${stagingSuffix(id)}`, "postgres")}`,
         `DROP TABLE IF EXISTS ${TablePath.renderManifest(`${TABLE}${backupSuffix(id)}`, "postgres")}`,
         // The named run's own backup name, its swap's.
         `DROP TABLE IF EXISTS ${TablePath.renderManifest(runBackupNameOf(TABLE, "r1"), "postgres")}`,
      ]);
   });

   it("drops an unmarked table at an author's name= only for a named run that wrote it on this connection", async () => {
      const { sourceEntityId } = entry(TABLE);
      const target = (connectionName: string, phase: string) =>
         ({
            sourceEntityId,
            physicalTableName: TABLE,
            phase,
            statementHandles: { connectionName },
            deltaRange: null,
         }) as Partial<MaterializationTarget>;
      const h = (targets: Partial<MaterializationTarget>[]) =>
         harness(table(null), {
            targets,
            runs: [
               run("r1", "FAILED", [], {
                  metadata: {
                     writes: [
                        {
                           sourceEntityId,
                           physicalTableName: TABLE,
                           connectionName: CONN,
                        },
                     ],
                  },
               }),
            ],
         });
      for (const targets of [
         [],
         [target(CONN, "planned")],
         [target(CONN, "building")],
         [target(CONN, "built")],
         [target(CONN, "failed")],
         [target(CONN, "planned"), target("elsewhere", "swapped")],
      ]) {
         const refused = h(targets);
         await expectReason(
            refused.drop({ materializationId: "r1" }),
            "TABLE_OWNERSHIP_UNVERIFIED",
         );
         expect(refused.statements).toEqual([]);
      }
      for (const wrote of [
         target(CONN, "swapping"),
         target(CONN, "swapped"),
         target(CONN, "parked"),
         { ...target(CONN, "building"), deltaRange: {} },
      ]) {
         expect(await h([wrote]).drop({ materializationId: "r1" })).toBe(
            "dropped",
         );
      }
   });

   it("drops a name written as SQL as serve reads it, with its leftovers", async () => {
      const name = '"Sales"."orders"';
      const recorded = entry(name);
      const h = harness(table(null), {
         runs: [run("r1", "FAILED", [recorded])],
      });
      expect(
         await h.drop({ materializationId: "r1", physicalTableName: name }),
      ).toBe("dropped");
      const id = recorded.sourceEntityId;
      expect(h.statements).toEqual([
         `DROP TABLE IF EXISTS "Sales"."orders"`,
         `DROP TABLE IF EXISTS "Sales"."orders${stagingSuffix(id)}"`,
         `DROP TABLE IF EXISTS "Sales"."orders${backupSuffix(id)}"`,
         `DROP TABLE IF EXISTS ${runBackupNameOf(name, "r1")}`,
      ]);
   });

   it("refuses an ingest's table, though the named run records it with no destination", async () => {
      const h = harness(table(null), {
         runs: [
            run("r1", "FAILED", [
               entry(TABLE, {
                  dlt: { load: "l1", digest: "d1" },
               } as Partial<ManifestEntry>),
            ]),
         ],
      });
      await expectReason(
         h.drop({ materializationId: "r1" }),
         "TABLE_OWNERSHIP_UNVERIFIED",
      );
      expect(h.statements).toEqual([]);
   });

   it("refuses an unmarked table the named run records on another connection", async () => {
      const h = harness(table(null), {
         runs: [
            run("r1", "FAILED", [entry(TABLE, { connectionName: "other" })]),
         ],
      });
      await expectReason(
         h.drop({ materializationId: "r1" }),
         "TABLE_OWNERSHIP_UNVERIFIED",
         "run r1 does not record building it on this connection",
      );
   });

   it("refuses when the probe fails, without echoing the driver", async () => {
      const h = harness("fails");
      const err = await refusal(h.drop());
      expect((err as MaterializedTableDropRefusedError).reason).toBe(
         "TABLE_OWNERSHIP_UNVERIFIED",
      );
      expect(err.message).not.toContain("permission denied");
   });

   it("refuses on a dialect it cannot ask", async () => {
      const h = harness(table(OWN), { dialect: "nosuchdialect" });
      await expectReason(
         h.drop(),
         "TABLE_OWNERSHIP_UNVERIFIED",
         "dialect 'nosuchdialect'",
      );
   });

   it("a missing table a run records answers absent, dropping nothing", async () => {
      const h = harness([], { runs: [run("r1", "CANCELLED", [entry(TABLE)])] });
      expect(await h.drop({ materializationId: "r1" })).toBe("absent");
      expect(h.statements).toEqual([]);
   });

   it("a missing table nothing records answers TABLE_NOT_FOUND", async () => {
      const h = harness([]);
      expect(await refusal(h.drop())).toBeInstanceOf(TableNotFoundError);
   });
});

/**
 * A comment travels with its table: renamed (`ALTER TABLE … RENAME`), moved
 * (`SET SCHEMA`), or copied with its comments (`CREATE TABLE … LIKE …
 * INCLUDING COMMENTS`, a Snowflake CLONE, a BigQuery copy), the copy carries
 * the mark of the table it came from. The drop accepts a mark only on the
 * table it names, so each is refused unless a run record names it there.
 */
describe("the mark names its table, where the warehouse resolves it", () => {
   const own = (place: string) => ownedTableComment(`${ENV}/${PKG}`, place);
   // [how, where the mark says, where the probe finds the requested name]
   const cases: [string, string, string][] = [
      ["renamed", "db.analytics.orders_t", "db.analytics.keep_me"],
      [
         "moved to another schema",
         "db.analytics.orders_t",
         "db.archive.orders_t",
      ],
      [
         "copied with its comment",
         "db.analytics.orders_t",
         "db.analytics.copy_t",
      ],
      // The same unqualified name, resolved through a search path or a
      // default schema to another schema's table carrying a copied mark.
      [
         "shadowed by a schema earlier on the search path",
         "db.public.orders_t",
         "db.postgres.orders_t",
      ],
      ["in another database", "db1.public.orders_t", "db2.public.orders_t"],
   ];
   for (const [how, marked, found] of cases) {
      it(`${how}: refused, TABLE_OWNERSHIP_UNVERIFIED`, async () => {
         const h = harness(table(own(marked), found));
         await expectReason(h.drop(), "TABLE_OWNERSHIP_UNVERIFIED");
         expect(h.statements).toEqual([]);
      });

      it(`${how}: dropped when the named run records the name`, async () => {
         const h = harness(table(own(marked), found), {
            runs: [run("r1", "FAILED", [entry(TABLE)])],
         });
         expect(await h.drop({ materializationId: "r1" })).toBe("dropped");
      });
   }

   it("dropped when the mark names exactly where the probe finds it", async () => {
      const h = harness(table(own("db.public.orders_t"), "db.public.orders_t"));
      expect(await h.drop()).toBe("dropped");
   });

   it("a mark an earlier release wrote (no table=) is not proof, and the refusal says the route cannot match it to where the table is", async () => {
      const h = harness(table(ownedTableComment(`${ENV}/${PKG}`)));
      await expectReason(
         h.drop(),
         "TABLE_OWNERSHIP_UNVERIFIED",
         "no Publisher ownership mark this route can match to where the table is",
      );
      expect(h.statements).toEqual([]);
   });

   it("says the same when a run is named that does not record the table", async () => {
      const h = harness(table(ownedTableComment(`${ENV}/${PKG}`)), {
         runs: [
            run("r1", "FAILED", [entry(TABLE, { connectionName: "other" })]),
         ],
      });
      await expectReason(
         h.drop({ materializationId: "r1" }),
         "TABLE_OWNERSHIP_UNVERIFIED",
         "no Publisher ownership mark this route can match to where the table is, and run r1 does not record building it on this connection",
      );
   });

   it("a probe that reports no location proves nothing (fails closed), and the refusal does not claim the table has no mark", async () => {
      const h = harness(table(OWN, null));
      await expectReason(
         h.drop(),
         "TABLE_OWNERSHIP_UNVERIFIED",
         "this route can match to where the table is",
      );
   });

   it("compares the catalog's own spelling exactly: another case is another place", async () => {
      const h = harness(
         table(own("db.analytics.Orders_T"), "db.analytics.orders_t"),
      );
      await expectReason(h.drop(), "TABLE_OWNERSHIP_UNVERIFIED");
   });
});

describe("what the warehouse refuses", () => {
   const coded = (code: string, message: string) =>
      Object.assign(new Error(message), { code });
   const failures = () =>
      metrics.collectCounter("publisher_materialization_drop_tables_total", {
         outcome: "failed",
         tier: "database",
         occasion: "caller",
      });

   it("dependent objects (Postgres 2BP01): TABLE_IN_USE, counted as a failed drop", async () => {
      const h = harness(table(OWN), {
         dropError: coded(
            "2BP01",
            "cannot drop table orders_t because other objects depend on it",
         ),
      });
      await expectReason(h.drop(), "TABLE_IN_USE", "depend on it");
      // Nothing on this server holds it: no holder is named.
      expect(await heldBy(h.drop())).toBeUndefined();
      expect(await failures()).toBe(2);
   });

   it("a missing privilege (42501): TABLE_OWNED_ELSEWHERE", async () => {
      const h = harness(table(OWN), {
         dropError: coded("42501", "must be owner of table orders_t"),
      });
      await expectReason(
         h.drop(),
         "TABLE_OWNED_ELSEWHERE",
         "denied the connection permission",
      );
      expect(await failures()).toBe(1);
   });

   it("a catalog attached read-only (DuckDB, no SQLSTATE): TABLE_OWNED_ELSEWHERE, never a server error", async () => {
      const h = harness(table(OWN), {
         dropError: new Error(
            'Invalid Input Error: Cannot execute statement of type "DROP" on database "lake" which is attached in read-only mode!',
         ),
      });
      await expectReason(h.drop(), "TABLE_OWNED_ELSEWHERE", "read-only");
      expect(await failures()).toBe(1);
   });

   it("not a table (42809): TABLE_OWNED_ELSEWHERE", async () => {
      const h = harness(table(OWN), {
         dropError: coded("42809", '"orders_t" is not a table'),
      });
      await expectReason(
         h.drop(),
         "TABLE_OWNED_ELSEWHERE",
         "other than a table",
      );
   });

   it('a "permission denied" with no SQLSTATE (a file DuckDB could not write) is a server error, not a refusal', async () => {
      const h = harness(table(OWN), {
         dropError: new Error(
            "IO Error: Permission denied: /data/lake/x.parquet",
         ),
      });
      const err = await refusal(h.drop());
      expect(err).not.toBeInstanceOf(MaterializedTableDropRefusedError);
      expect(await failures()).toBe(1);
   });

   it("a leftover copy that cannot be dropped leaves the drop a success: logged and counted", async () => {
      const recorded = entry(TABLE);
      const h = harness(table(OWN), {
         runs: [run("r1", "FAILED", [recorded])],
         dropError: (sql: string) =>
            sql.includes(stagingSuffix(recorded.sourceEntityId))
               ? new Error("could not drop the staging copy")
               : undefined,
      });
      expect(await h.drop()).toBe("dropped");
      // The table, then the backup copy; the staging copy's drop failed.
      expect(h.statements).toEqual([
         `DROP TABLE IF EXISTS "analytics"."orders_t"`,
         `DROP TABLE IF EXISTS ${TablePath.renderManifest(`${TABLE}${backupSuffix(recorded.sourceEntityId)}`, "postgres")}`,
      ]);
      expect(await failures()).toBe(1);
      expect(
         await metrics.collectCounter(
            "publisher_materialization_drop_tables_total",
            { outcome: "success", tier: "database", occasion: "caller" },
         ),
      ).toBe(1);
   });

   it("anything else is a server error whose text is redacted", async () => {
      const h = harness(table(OWN), {
         dropError: new Error(
            "could not write s3://secret-bucket/path/data.parquet",
         ),
      });
      const err = await refusal(h.drop());
      expect(err).not.toBeInstanceOf(MaterializedTableDropRefusedError);
      expect(err.message).not.toContain("secret-bucket");
      expect(await failures()).toBe(1);
   });
});

/** Whether `promise` has settled by the time pending callbacks have run. */
async function settled(promise: Promise<unknown>): Promise<boolean> {
   let done = false;
   void promise.then(
      () => (done = true),
      () => (done = true),
   );
   await new Promise((resolve) => setTimeout(resolve, 0));
   return done;
}

/** Hold the owned-name lock on `name`, as a `name=` build does, until the returned release is called. */
async function holdOwnedName(name: string): Promise<() => void> {
   let release!: () => void;
   const done = new Promise<void>((resolve) => (release = resolve));
   let entered!: () => void;
   const held = new Promise<void>((resolve) => (entered = resolve));
   void withOwnedNameLock(name, async () => {
      entered();
      await done;
   });
   await held;
   return release;
}

describe("a build at the same table name (0.26.0)", () => {
   it("refuses the drop at once with MATERIALIZATION_CONFLICT, and the package's locks are free while that build runs", async () => {
      // Another package's build at the same table segment, in another schema.
      const release = await holdOwnedName("other_schema.ORDERS_T");
      try {
         const packageLock = new KeyedLock("package");
         const h = harness(table(OWN), { packageLock });
         const drop = h.drop();
         expect(await settled(drop)).toBe(true);
         const err = await refusal(drop);
         expect(err).toBeInstanceOf(MaterializationConflictError);
         expect(err.message).toContain("orders_t");
         expect(h.statements).toEqual([]);
         // A load of the package takes its lock while the build still runs.
         const load = packageLock.withLock(PKG, async () => "loaded");
         expect(await settled(load)).toBe(true);
         expect(await load).toBe("loaded");
      } finally {
         release();
      }
   });

   it("drops once that build lets the name go", async () => {
      const release = await holdOwnedName("other_schema.orders_t");
      release();
      await new Promise((resolve) => setTimeout(resolve, 0));
      expect(await harness(table(OWN)).drop()).toBe("dropped");
   });
});

describe("in use", () => {
   it("refuses while any run of the package is active: MATERIALIZATION_CONFLICT", async () => {
      const h = harness(table(OWN), {
         runs: [run("r9", "MANIFEST_ROWS_READY", [])],
      });
      expect(await refusal(h.drop())).toBeInstanceOf(
         MaterializationConflictError,
      );
      expect(h.statements).toEqual([]);
   });

   it("refuses a table a committed run of another version names, by its table segment anywhere", async () => {
      const h = harness(table(OWN), {
         runs: [
            run("r1", "MANIFEST_FILE_READY", [entry("other_schema.ORDERS_T")], {
               version: "2.0.0",
            }),
         ],
      });
      await expectReason(h.drop(), "TABLE_IN_USE", "committed run r1");
      expect(await heldBy(h.drop())).toEqual({
         packageName: PKG,
         versionId: "2.0.0",
         loaded: false,
         via: "run",
      });
      expect(h.statements).toEqual([]);
   });

   it("does not count the named run, unless it is what is served", async () => {
      const older = run("r1", "MANIFEST_FILE_READY", [entry(TABLE)]);
      const newer = run("r2", "MANIFEST_FILE_READY", [
         entry("analytics.next_t"),
      ]);
      const h = harness(table(OWN), { runs: [older, newer] });
      expect(await h.drop({ materializationId: "r1" })).toBe("dropped");

      const served = harness(table(OWN), { runs: [older] });
      await expectReason(
         served.drop({ materializationId: "r1" }),
         "TABLE_IN_USE",
         "newest run",
      );
      // The package's own run, of its loaded unversioned slot.
      expect(await heldBy(served.drop({ materializationId: "r1" }))).toEqual({
         packageName: PKG,
         loaded: true,
         via: "run",
      });
      expect(served.statements).toEqual([]);
   });

   it("refuses a table a loaded package is bound to, quoted or not", async () => {
      const h = harness(table(OWN), { bound: ['"analytics"."orders_t"'] });
      await expectReason(h.drop(), "TABLE_IN_USE", `package '${PKG}'`);
      expect(await heldBy(h.drop())).toEqual({
         packageName: PKG,
         loaded: true,
         via: "binding",
      });
      expect(h.statements).toEqual([]);
   });

   it("refuses any table while a loaded package's host cannot say which tables it is bound to", async () => {
      const h = harness(table(OWN), { unboundHost: true });
      await expectReason(
         h.drop(),
         "TABLE_IN_USE",
         `package '${PKG}' cannot say which tables it is bound to (its host does not implement boundTableNames)`,
      );
      expect(h.statements).toEqual([]);
   });

   it("refuses a table a loaded package is bound to in a storage destination, as every reclaim keeps it", async () => {
      const h = harness(table(OWN), { storageBound: ["ORDERS_T"] });
      await expectReason(h.drop(), "TABLE_IN_USE", `package '${PKG}'`);
      expect(h.statements).toEqual([]);
   });

   it("refuses a table a loaded version of another package is bound to", async () => {
      const h = harness(table(OWN), { versionBound: ["orders_t"] });
      await expectReason(
         h.drop(),
         "TABLE_IN_USE",
         "version 1.0.0 of package 'pv'",
      );
      expect(await heldBy(h.drop())).toEqual({
         packageName: "pv",
         versionId: "1.0.0",
         loaded: true,
         via: "binding",
      });
   });

   it("refuses a build's staging or backup copy alone, however it is reached: it goes with its table", async () => {
      const recorded = entry(TABLE);
      const id = recorded.sourceEntityId;
      const names = [stagingSuffix, backupSuffix].flatMap((suffix) => [
         `${TABLE}${suffix(id)}`,
         // Another container, or another case: the same copy.
         `public.orders_t${suffix(id)}`,
         `main.ORDERS_T${suffix(id).toUpperCase()}`,
         `orders_t${suffix(id)}`,
      ]);
      for (const name of names) {
         const h = harness(table(OWN), {
            runs: [run("r1", "FAILED", [recorded])],
         });
         const err = await refusal(h.drop({ physicalTableName: name }));
         expect(err).toBeInstanceOf(InvalidArgumentError);
         expect(err.message).toContain(`drop '${TABLE}' instead`);
         expect(h.statements).toEqual([]);
      }
   });

   it("a named run that is not the package's: 404", async () => {
      const h = harness(table(OWN));
      expect(
         await refusal(h.drop({ materializationId: "nope" })),
      ).toBeInstanceOf(MaterializationNotFoundError);
   });
});

describe("quoting, per registered dialect", () => {
   const dialects: DialectName[] = [
      "duckdb",
      "postgres",
      "standardsql",
      "snowflake",
      "databricks",
      "trino",
      "presto",
      "mysql",
      "sqlserver",
   ];
   for (const dialect of dialects) {
      it(`${dialect}: drops the name as the build quoted it`, async () => {
         // SQL Server names take at most a schema.
         const name =
            dialect === "sqlserver"
               ? "Analytics.Orders_T"
               : "my-proj.Analytics.Orders_T";
         // Its own mark, naming it as the build wrote it at this dialect.
         // Presto reads no comment, so its tables are never marked: the
         // named run's record is the evidence there.
         const presto = dialect === "presto";
         const h = harness(
            table(presto ? null : ownedTableComment(`${ENV}/${PKG}`, LOC)),
            { dialect, runs: [run("r1", "FAILED", [entry(name)])] },
         );
         expect(
            await h.drop({
               physicalTableName: name,
               ...(presto ? { materializationId: "r1" } : {}),
            }),
         ).toBe("dropped");
         expect(h.statements[0]).toBe(
            `DROP TABLE IF EXISTS ${TablePath.renderManifest(name, dialect)}`,
         );
      });
   }

   it("the quoting is the dialect's own", () => {
      expect(TablePath.renderManifest("a.b", "standardsql")).toBe("`a`.`b`");
      expect(TablePath.renderManifest("a.b", "mysql")).toBe("`a`.`b`");
      expect(TablePath.renderManifest('"Sales"."orders"', "postgres")).toBe(
         '"Sales"."orders"',
      );
   });
});
