// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A table in a DuckLake database is an input like any other (docs/inputs.md,
// §4): the binding check reads it, so a column dropped or retyped there, or
// the table dropped, refuses the sources that read it with the load's
// finding, and its siblings keep serving. A DuckLake connection reads a
// table under its own catalog (`lake.<path>`), which is not the extract
// target's "answered at another address": only the extract binder's own
// addresses are skipped. Run against a real DuckLake catalog on local files.
import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   afterAll,
   afterEach,
   beforeAll,
   describe,
   expect,
   it,
   spyOn,
} from "bun:test";
import { mkdirSync } from "fs";
import { join } from "path";
import type { components } from "../../api";
import { SourceRefusedError, StoredTableUnavailableError } from "../../errors";
import {
   usePackageLoadPool,
   writeTempPackage,
} from "../../test_helpers/temp_package";
import { unrecordedAudit } from "../governance/access_record";
import { buildEnvironmentMalloyConfig } from "../connections/connection";
import { DUCKLAKE } from "../connections/types/ducklake";
import { Environment } from "../environment/environment";
import { recordManagedScope } from "../connections/types/ducklake_catalog";
import { tagCommitSql } from "../materialization/domain/extract_snapshots";
import * as schemaReads from "../materialization/run/upstream_schema_read";
import * as lockdown from "../duckdb/duckdb_lockdown";
import { ExtractBinder } from "../extracts/extract_binding";
import type { PlannedExtract } from "../materialization/domain/extract_generation";
import { DescribeTimeoutError } from "../extracts/describe_timeout";
import { environmentOf } from "../../test_helpers/holder_for_specs";
import { packageFromFolder } from "../../test_helpers/package_from_folder";
import { bindTables } from "../../test_helpers/spec_environment";
import { withModel } from "../package/load_package";
import type { Package } from "../package/package";
import { setInputCheckModeForTests } from "./binding_check";
import * as inputReads from "./read_inputs";
import type { PackageLoadInputs, VersionContract } from "./contract";

usePackageLoadPool();

const lakeConnection = {
   name: "lake",
   type: "ducklake",
   ducklakeConnection: {
      catalog: {
         postgresConnection: { host: "h", databaseName: "d", userName: "u" },
      },
      storage: { bucketUrl: "unused/" },
   },
} as components["schemas"]["Connection"];

const SOURCES = `
source: orders is lake.table('orders') extend {
   measure: revenue is amount.sum()
}
source: customers is lake.table('customers')
`;
const temp = writeTempPackage({ "lake.malloy": SOURCES }, { name: "lakeshop" });
/**
 * The same sources in a package that declares an extract into the managed
 * connection: its connection is the package's extract-bound one, which
 * reads each ordinary table where it moves to on the storage destination.
 */
const extracting = writeTempPackage(
   {
      "lake.malloy": `#(extract) into="lake.orders_x"
query: orders_extract is duckdb.sql("SELECT 1 AS id") -> { select: id }
source: orders_x is lake.table('orders_x')
${SOURCES}`,
   },
   { name: "lakeshop" },
);
/** A stored source, and an extract that reads a table directly. */
const untyped = writeTempPackage(
   {
      "lake.malloy": `##! experimental.persistence
#(materialize)
source: stored is lake.table('orders') -> { group_by: id, amount }
#(extract) into="lake.direct_x"
query: direct_extract is duckdb.table('customers.csv') -> { select: name }
source: direct_x is lake.table('direct_x')
`,
      "customers.csv": "id,name\n7,ann\n",
   },
   { name: "lakeshop" },
);
/** A stored source over a managed database's own table, in a package that extracts into it. */
const stores = writeTempPackage(
   {
      "lake.malloy": `##! experimental.persistence
#(materialize)
source: stored is lake.table('orders') -> { group_by: id, amount }
#(extract) into="lake.orders_x"
query: orders_extract is duckdb.sql("SELECT 1 AS id") -> { select: id }
`,
   },
   { name: "lakeshop" },
);
/** The storage destination over the managed connection's own catalog. */
const destinationConnection = {
   ...lakeConnection,
   ducklakeConnection: {
      ...lakeConnection.ducklakeConnection,
      destinationSchema: "extracts",
   },
} as components["schemas"]["Connection"];
const catalogFile = join(temp.dir, "catalog.ducklake");
const data = join(temp.dir, "lake-data");
// The managed connection reads only files under its storage: the catalog's
// data path, as a configured one does.
(
   lakeConnection.ducklakeConnection!.storage as { bucketUrl: string }
).bucketUrl = `${data}/`;
const loaded: { pkg: Package; release: () => Promise<void> }[] = [];
let contract: VersionContract;
/** The connection each load configures: managed or not. */
let connection = lakeConnection;
/** Whether each load is of the package that extracts, over a destination. */
let withDestination = false;
/** The storage destination's name: the managed connection's own, or another. */
let destinationName = "lake";
let attachSpy: { mockRestore(): void };

/**
 * Attaches the catalog in the mode the caller asked for, as the real attach
 * does. A load with a storage destination holds it on two instances at once,
 * the connection's and the destination's, both read-only. Attached read-write
 * here instead, the second open of the local catalog file failed on Windows,
 * which refuses it while another handle holds it for writing.
 */
async function attach(
   session: DuckDBConnection,
   alias: string,
   mode: { readOnly: boolean } = { readOnly: false },
) {
   await session.runSQL("INSTALL ducklake");
   await session.runSQL("LOAD ducklake");
   const readOnly = mode.readOnly ? ", READ_ONLY" : "";
   await session.runSQL(
      `ATTACH 'ducklake:${catalogFile}' AS "${alias}" (DATA_PATH '${data}/'${readOnly})`,
   );
   lockdown.allowForLockdown(session, data);
   // As a managed attach records it: the data files the connection may read.
   recordManagedScope(session, alias, [`${data}/main/`]);
   return true;
}

/** Runs `statements` against the catalog from a session of its own, then detaches. */
async function onLake(...statements: string[]): Promise<void> {
   const seed = new DuckDBConnection(
      "seed",
      join(temp.dir, `seed-${Date.now()}-${Math.random()}.duckdb`),
   );
   try {
      await attach(seed, "lake");
      for (const sql of [...statements, "DETACH lake"]) await seed.runSQL(sql);
   } finally {
      await seed.close();
   }
}

/** Every package loaded so far, released, so the catalog has no other session on it. */
async function releaseAll(): Promise<void> {
   for (const { release } of loaded.splice(0)) await release();
}

async function load(
   inputs?: PackageLoadInputs,
   {
      dir = withDestination ? extracting.dir : temp.dir,
      versionId = "1.0.0" as string | undefined,
   } = {},
): Promise<Package> {
   const destinations = withDestination
      ? [{ ...destinationConnection, name: destinationName }]
      : [];
   const env = buildEnvironmentMalloyConfig([connection], dir, false, {
      destinations,
   });
   const pkg = await packageFromFolder({
      environmentName: "env",
      packageName: "lakeshop",
      packagePath: dir,
      connections: env.malloyConfig,
      configured: { connections: [connection], destinations },
      ...(versionId ? { versionId } : {}),
      contract: inputs?.contract,
      ...(inputs?.check === "later" && { isUnchecked: true }),
   });
   loaded.push({
      pkg,
      release: async () => {
         await pkg.releaseConnections();
         await env.releaseConnections();
         await environmentOf(pkg)!.closeAllConnections();
      },
   });
   return pkg;
}

/** `contract` as 0.30.x captured it: it says nothing of types that it lacks. */
function capturedBefore({
   needsTypes: _,
   ...contract
}: VersionContract): VersionContract {
   return { ...contract, capturedBy: { publisher: "0.30.1" } };
}

/** The handle the version's contract holds `table` at. */
function handleOf(table: string): string | undefined {
   return contract.inputs.find(
      (i) =>
         i.connectionName === "lake" &&
         i.kind === "table" &&
         new RegExp(`(^|\\.)${table}$`).test(i.handle),
   )?.handle;
}

function run(pkg: Package, query: string) {
   return withModel(pkg, "lake.malloy", (model) =>
      model!.runQuery(unrecordedAudit(), {
         query,
         filterParams: {},
         responseShape: "compact",
      }),
   );
}

async function refusalOf(pkg: Package, query: string): Promise<string> {
   const error = await run(pkg, query).catch((e: unknown) => e);
   expect(error).toBeInstanceOf(SourceRefusedError);
   return (error as SourceRefusedError).finding.code;
}

async function resetLake(): Promise<void> {
   await onLake(
      "DROP TABLE IF EXISTS lake.orders",
      "DROP TABLE IF EXISTS lake.customers",
      "CREATE TABLE lake.orders AS SELECT 1 AS id, 2.5::DOUBLE AS amount",
      "CREATE TABLE lake.customers AS SELECT 7 AS id, 'ann' AS name",
      "CREATE SCHEMA IF NOT EXISTS lake.extracts",
   );
}

beforeAll(async () => {
   mkdirSync(data, { recursive: true });
   attachSpy = spyOn(DUCKLAKE.destination!, "attach").mockImplementation(
      (session, alias, _connection, mode) =>
         attach(session as DuckDBConnection, alias, mode),
   );
   await resetLake();
});

afterEach(async () => {
   setInputCheckModeForTests(undefined);
   await releaseAll();
   await resetLake();
});

afterAll(async () => {
   await releaseAll();
   attachSpy.mockRestore();
   temp.cleanup();
   extracting.cleanup();
   untyped.cleanup();
});

describe.each([
   ["not managed", lakeConnection, false],
   ["managed", { ...lakeConnection, managed: true }, false],
   [
      "managed, moved to its storage destination",
      { ...lakeConnection, managed: true },
      true,
   ],
] as const)(
   "a table in a DuckLake database %s, under enforce",
   (_, lake, moved) => {
      beforeAll(async () => {
         connection = lake;
         withDestination = moved;
         contract = (await load()).getInputContract()!;
         await releaseAll();
      });

      it("is held in the version's contract under the path the connection reads", () => {
         expect([handleOf("orders"), handleOf("customers")]).toEqual(
            moved
               ? [
                    expect.stringMatching(/^lake\..+\.orders$/),
                    expect.stringMatching(/^lake\..+\.customers$/),
                 ]
               : ["lake.orders", "lake.customers"],
         );
      });

      it("is refused when a column it read is dropped, its sibling serves, and it heals", async () => {
         setInputCheckModeForTests("enforce");
         await onLake("ALTER TABLE lake.orders DROP COLUMN amount");
         const refused = await load({ contract });
         expect(refused.refusedInputCount()).toBe(1);
         expect(
            await refusalOf(
               refused,
               "run: orders -> { aggregate: n is count() }",
            ),
         ).toBe("load-type-field-missing");
         const served = await run(
            refused,
            "run: customers -> { group_by: name }",
         );
         expect(JSON.stringify(served)).toContain("ann");
         await releaseAll();

         await onLake("ALTER TABLE lake.orders ADD COLUMN amount DOUBLE");
         const healed = await load({ contract });
         expect(healed.refusedInputCount()).toBe(0);
         const answer = await run(
            healed,
            "run: orders -> { aggregate: n is count() }",
         );
         expect(JSON.stringify(answer)).toContain("1");
      });

      it("is refused when a column it read is retyped", async () => {
         setInputCheckModeForTests("enforce");
         await onLake(
            "DROP TABLE lake.orders",
            "CREATE TABLE lake.orders AS SELECT 1 AS id, 'x' AS amount",
         );
         const pkg = await load({ contract });
         expect(
            await refusalOf(pkg, "run: orders -> { aggregate: n is count() }"),
         ).toMatch(/^load-type-field-/);
      });

      it("is refused when the table is dropped", async () => {
         setInputCheckModeForTests("enforce");
         await onLake("DROP TABLE lake.orders");
         const pkg = await load({ contract });
         expect(pkg.refusedInputCount()).toBe(1);
         expect(
            await refusalOf(pkg, "run: orders -> { aggregate: n is count() }"),
         ).toBe("load-table-missing");
         const served = await run(pkg, "run: customers -> { group_by: name }");
         expect(JSON.stringify(served)).toContain("ann");
      });
   },
);

describe("a package that extracts into a managed DuckLake connection with a storage destination", () => {
   beforeAll(async () => {
      connection = { ...lakeConnection, managed: true };
      withDestination = true;
      contract = (await load()).getInputContract()!;
      await releaseAll();
   });

   afterAll(() => {
      withDestination = false;
      connection = lakeConnection;
   });

   it("compiles over its contract, which names no table of the extract's, and checks none", async () => {
      setInputCheckModeForTests("enforce");
      expect(JSON.stringify(contract)).not.toMatch(/orders_x/);
      const statements: string[] = [];
      // The class that defines it, which a connection's own inherits.
      const base = Object.getPrototypeOf(DuckDBConnection.prototype) as Pick<
         DuckDBConnection,
         "runSQL"
      >;
      const { runSQL } = base;
      const ran = spyOn(base, "runSQL").mockImplementation(function (
         this: DuckDBConnection,
         sql,
         ...rest
      ) {
         statements.push(sql);
         return runSQL.call(this, sql, ...rest);
      });
      let pkg: Package;
      try {
         pkg = await load({ contract });
      } finally {
         ran.mockRestore();
      }
      // The check read the ordinary tables again, and never the target, which is no input.
      expect(statements.join("\n")).toMatch(/\borders\b/);
      expect(statements.join("\n")).not.toContain("orders_x");
      expect(pkg.getInputFindings()).toEqual([]);
      expect(
         (pkg.inputsAnswer().inputs ?? [])
            .filter(({ connectionName }) => connectionName === "lake")
            .map(({ handle, verdict }) => [handle, verdict])
            .sort(),
      ).toEqual(
         [handleOf("customers"), handleOf("orders")].map((h) => [h, "bound"]),
      );
      expect(pkg.refusedInputCount()).toBe(0);
      expect(
         await refusalOf(pkg, "run: orders_x -> { aggregate: n is count() }"),
      ).toBe("load-table-unbuilt");
   });

   it("stops describing them when the managed connection does not open in time, and drops what that describe finds later", async () => {
      const pkg = await load({ contract, check: "later" });
      const describeOrigins = ExtractBinder.prototype.describeOrigins;
      const describes = spyOn(
         ExtractBinder.prototype,
         "describeOrigins",
      ).mockResolvedValue(undefined);
      await pkg.checkInputs();
      const binder = describes.mock.contexts[0] as ExtractBinder;
      describes.mockRestore();
      const opens = binder as unknown as {
         base(name: string): Promise<unknown>;
         describeScan(scan: unknown): Promise<unknown>;
         loadDescribes: unknown;
      };
      const { base, describeScan } = opens;
      const { promise: opened, resolve: open } = Promise.withResolvers<void>();
      opens.base = async (name) => {
         if (name === "lake") await opened;
         return base.call(binder, name);
      };
      let late: Promise<unknown> | undefined;
      opens.describeScan = (scan) => (late = describeScan.call(binder, scan));
      expect(
         await describeOrigins.call(binder, 200).catch((e: unknown) => e),
      ).toBeInstanceOf(DescribeTimeoutError);
      Object.assign(opens, { base, describeScan });
      expect((await describeOrigins.call(binder))?.findings.size).toBe(1);
      const newer = opens.loadDescribes;
      open();
      await late;
      expect(opens.loadDescribes).toBe(newer);
   });

   it("reads its upstream tables and target containers on the managed connection, not the extract-bound view", async () => {
      const pkg = await load(undefined, { versionId: "" });
      const upstream = await pkg.readUpstreamSchemas(
         [{ connectionName: "lake", table: "lake.main.orders" }],
         "run",
      );
      expect(Object.values(upstream)).toEqual([
         expect.objectContaining({
            columns: [
               expect.objectContaining({ name: "id" }),
               expect.objectContaining({ name: "amount" }),
            ],
         }),
      ]);
      const containers = await pkg.readTargetContainers([
         { connectionName: "lake", container: "lake.main" },
      ]);
      expect(Object.values(containers)).toEqual([{ found: true }]);
   });
});

describe("a table whose column types the catalog does not give", () => {
   beforeAll(() => {
      connection = { ...lakeConnection, managed: true };
      withDestination = true;
   });
   afterAll(() => {
      withDestination = false;
      connection = lakeConnection;
   });

   const real = schemaReads.readUpstreamSchemas;
   type Reading = Awaited<ReturnType<typeof real>>[string];
   const absent = { unread: "not_found" } as const;
   const types = (reading: Reading) =>
      "columns" in reading ? reading.columns : [];

   for (const [what, seen, typed] of [
      ["no catalog finds", () => absent, false],
      [
         "hides a column",
         (reading: Reading) => ({
            ...reading,
            columns: types(reading).filter(
               (c) => c.name !== "amount" && c.name !== "name",
            ),
         }),
         false,
      ],
      [
         "is a wildcard, typed only by a describe",
         (reading: Reading, describes: boolean) =>
            describes ? reading : absent,
         true,
      ],
   ] as const) {
      it(`(${what}) stores nothing in a new publish, and changes nothing in a version published before`, async () => {
         const asked: string[] = [];
         const told = (readings: Record<string, Reading>, describes: boolean) =>
            Object.fromEntries(
               Object.entries(readings).map(([key, reading]) => [
                  key,
                  /orders|customers/.test(key)
                     ? (seen(reading, describes) as Reading)
                     : reading,
               ]),
            );
         const read = spyOn(
            schemaReads,
            "readUpstreamSchemas",
         ).mockImplementation(async (args) => {
            asked.push(...args.tables.map((t) => t.table));
            return told(await real(args), args.describeUnlisted !== undefined);
         });
         // What a new publish reads through.
         const { nativeTypes } = inputReads;
         const captured = spyOn(inputReads, "nativeTypes").mockImplementation(
            (...args) => {
               const reader = nativeTypes(...args);
               return {
                  ...reader,
                  tables: async (tables) => {
                     asked.push(...tables.map((t) => t.table));
                     return told(await reader.tables(tables), true);
                  },
               };
            },
         );
         const state = async (
            inputs?: PackageLoadInputs,
            versionId: string | undefined = "1.0.0",
         ) => {
            asked.length = 0;
            const pkg = await load(inputs, { dir: untyped.dir, versionId });
            const refused = pkg
               .getPackageMetadata()
               .warnings?.filter((w) => w.code === "extract-refused")
               .map((w) => w.message);
            const out = {
               address: Object.values(
                  pkg.getBuildPlan({ mechanism: "stored" })?.sources ?? {},
               ).map((s) => s.sourceEntityId),
               refused: refused ?? [],
               contract: pkg.getInputContract()!,
               asked: [...asked],
            };
            await releaseAll();
            return out;
         };
         try {
            const published = await state();
            expect(published.contract.needsTypes).toBe(true);
            const unversioned = await state(undefined, "");
            const again = await state({ contract: published.contract });
            for (const { address, refused } of [
               published,
               unversioned,
               again,
            ]) {
               expect(address).toHaveLength(typed ? 1 : 0);
               expect(refused).toHaveLength(typed ? 0 : 1);
               if (typed) continue;
               expect(refused.join()).toMatch(
                  what === "hides a column"
                     ? /Something that lake\.direct_x reads .* For its author: the type of column name of "customers.csv" on connection duckdb/
                     : /Something that lake\.direct_x reads .* For its author: no database gives the column types of "customers.csv" on connection duckdb/,
               );
            }
            // One that 0.30.x captured, over the same readings.
            const before = await state({
               contract: capturedBefore(published.contract),
            });
            expect(before.address).toEqual([expect.any(String)]);
            expect(before.refused).toEqual([]);
            // What the capture read of the extract's table answers a later load.
            expect(published.asked).toContain("customers.csv");
            expect(again.asked).not.toContain("customers.csv");
         } finally {
            read.mockRestore();
            captured.mockRestore();
         }
      });
   }
});

describe.each(["lake", "store"])(
   "a stored table of a managed database, with the storage destination named %s",
   (named) => {
      const retype = (type: string) =>
         onLake(
            "CREATE OR REPLACE TABLE lake.main.orders AS " +
               `SELECT 1 AS id, 10::${type} AS amount`,
         );
      beforeAll(() => {
         connection = { ...lakeConnection, managed: true };
         withDestination = true;
         destinationName = named;
      });
      afterAll(async () => {
         await releaseAll();
         withDestination = false;
         connection = lakeConnection;
         destinationName = "lake";
      });

      /** What a load of the package plans, and the types a refresh then reads. */
      async function planned(inputs?: PackageLoadInputs, versionId = "1.0.0") {
         const pkg = await load(inputs, { dir: stores.dir, versionId });
         const connectionName = "lake";
         const handle = `${named}.main.orders`;
         const live = await pkg.readLiveUpstreamTypes({
            reads: [
               { connectionName, kind: "table", handle, columns: ["amount"] },
            ],
            sqlOutputs: {},
         });
         const out = {
            address: Object.values(
               pkg.getBuildPlan({ mechanism: "stored" })?.sources ?? {},
            ).map((s) => s.sourceEntityId),
            warnings: (pkg.getPackageMetadata().warnings ?? [])
               .map((w) => w.code)
               .filter((c) => c !== undefined && /not-built|refused/.test(c)),
            contract: pkg.getInputContract()!,
            live: JSON.stringify(live),
         };
         await releaseAll();
         return out;
      }

      it("has an address that moves with a column's type, and a refresh that reads the type", async () => {
         await retype("DECIMAL(10,2)");
         const first = await planned(undefined, "");
         expect(first.warnings).toEqual([]);
         expect(first.address).toEqual([expect.any(String)]);
         expect(first.live).toMatch(/DECIMAL\(10,2\)/);
         const published = await planned();
         expect(published.address).toEqual(first.address);
         expect(published.warnings).toEqual([]);

         await retype("DECIMAL(12,4)");
         const retyped = await planned(undefined, "");
         expect(retyped.address).toEqual([expect.any(String)]);
         expect(retyped.address).not.toEqual(first.address);
         expect(retyped.live).toMatch(/DECIMAL\(12,4\)/);
      });

      it("keeps the address of a version published on 0.30.x", async () => {
         await retype("DECIMAL(10,2)");
         const published = await planned();
         expect(published.address).toEqual([expect.any(String)]);
         const old = capturedBefore(published.contract);
         if (named !== "lake") {
            // It read the table at the destination's name.
            old.upstreamSchemas = Object.fromEntries(
               Object.keys(old.upstreamSchemas!).map((table) => [
                  table,
                  { unread: "not_found" as const },
               ]),
            );
         }
         const later = await planned({ contract: old });
         expect(later.warnings).toEqual([]);
         if (named === "lake") {
            expect(later.address).toEqual(published.address);
         } else {
            expect(later.address).toEqual([expect.any(String)]);
            expect(later.address).not.toEqual(published.address);
         }
      });
   },
);

describe("an extract a version has bound, after its destination moved", () => {
   it("is lost until another build, and reported as not built, though the catalog still lists it", async () => {
      connection = { ...lakeConnection, managed: true } as typeof connection;
      withDestination = true;
      const [{ address }] = (await load()).getExtractPlan();
      await releaseAll();
      const table = `${address}__g1`;
      await onLake(
         "BEGIN TRANSACTION",
         tagCommitSql("lake", address, 1, "build-1"),
         `CREATE TABLE lake.extracts.${table} AS SELECT 41 AS id`,
         "COMMIT",
      );
      let now = destinationConnection;
      // The edit alone, with no other end of the sessions on the old place.
      const { extractEnvironment } = Environment.prototype;
      const edited = spyOn(
         Environment.prototype,
         "extractEnvironment",
      ).mockImplementation(function (this: Environment) {
         return {
            ...extractEnvironment.call(this),
            destinationsOf: () => [now],
         };
      });
      const pkg = await load().finally(() => edited.mockRestore());
      const duck = new DuckDBConnection(
         "snapshot",
         join(temp.dir, "snapshot.duckdb"),
      );
      let snapshot: number;
      try {
         await duck.runSQL("LOAD ducklake");
         await duck.runSQL(
            `ATTACH 'ducklake:${catalogFile}' AS lake (DATA_PATH '${data}/', READ_ONLY)`,
         );
         const { rows } = await duck.runSQL(
            `SELECT max(snapshot_id)::INTEGER AS s FROM ducklake_snapshots('lake') WHERE commit_message LIKE '%build-1'`,
         );
         snapshot = Number(rows[0].s);
         // Closing alone keeps the catalog's file open, and Windows then
         // refuses the next session that writes to it.
         await duck.runSQL("DETACH lake");
      } finally {
         await duck.close();
      }
      await bindTables(
         pkg,
         {},
         {
            extracts: {
               [address]: {
                  sourceEntityId: address,
                  physicalTableName: table,
                  destination: "lake",
                  dataAsOf: new Date().toISOString(),
                  generation: 1,
                  extract: { target: "lake.orders_x", address, snapshot },
               } as never,
            },
         },
      );
      const states = () =>
         JSON.stringify(pkg.materialization().materializationSummary()?.items);
      const query = "run: orders_x -> { group_by: id }";
      expect(
         JSON.stringify(await run(pkg, query), (_key, value) =>
            typeof value === "bigint" ? Number(value) : value,
         ),
      ).toContain("41");
      expect(states()).toContain('"state":"bound"');

      now = {
         ...destinationConnection,
         ducklakeConnection: {
            ...destinationConnection.ducklakeConnection,
            storage: { bucketUrl: "s3://moved/data" },
         },
      } as typeof destinationConnection;
      expect(await run(pkg, query).catch((e: unknown) => e)).toBeInstanceOf(
         StoredTableUnavailableError,
      );
      expect(states()).toContain('"state":"awaiting_build"');
      expect(states()).not.toContain('"state":"bound"');
      expect(pkg.extractPlaces()).toBe(
         environmentOf(pkg)!.extractEnvironment().placesOf!(
            "lakeshop",
            "1.0.0",
         ),
      );
   });
});

describe("the table an extract copies, when another model file is refused", () => {
   const COPY = `#(extract) into="lake.direct_x"
query: direct_extract is duckdb.table('customers.csv') -> { select: name }
`;
   const BROKEN = " extend { dimension: x is no_such_field }";
   const packageOf = (copyTail: string, otherTail: string) =>
      writeTempPackage(
         {
            "copy.malloy": `${COPY}${copyTail}`,
            "other.malloy": `source: other is duckdb.sql("select 1 as a")${otherTail}\n`,
            "customers.csv": "id,name\n7,ann\n",
         },
         { name: "lakeshop" },
      );
   const sound = packageOf("", "");
   const otherBroken = packageOf("", BROKEN);
   const copyBroken = packageOf(
      `source: bad is duckdb.sql("select 1 as b")${BROKEN}\n`,
      "",
   );
   beforeAll(() => {
      connection = { ...lakeConnection, managed: true };
      withDestination = true;
   });
   afterAll(async () => {
      await releaseAll();
      withDestination = false;
      connection = lakeConnection;
      for (const temp of [sound, otherBroken, copyBroken]) temp.cleanup();
   });

   /** The verdict of the extract's origin, once the version's files are those in `dir`. */
   async function originIn(dir: string) {
      const published = await load(undefined, { dir: sound.dir });
      const captured = published.getInputContract()!;
      await releaseAll();
      const pkg = await load({ contract: captured }, { dir });
      const { inputs } = pkg.inputsAnswer();
      return inputs?.find((i) => i.handle.includes("customers.csv"));
   }

   it("keeps its own verdict while the file that declares the extract compiles", async () => {
      const origin = await originIn(otherBroken.dir);
      expect(origin).toMatchObject({ verdict: "bound" });
      expect(origin?.findings ?? []).toEqual([]);
   });

   it.each([
      [
         "no planning has ended",
         () => Promise.reject(new Error("The plan was not made.")),
      ],
      [
         "the plan does not say what an extract reads",
         async (planned: PlannedExtract[]) =>
            planned.map((extract) => ({ ...extract, inputs: undefined })),
      ],
   ])("calls no input refused while %s", async (_, planned) => {
      const plan = ExtractBinder.prototype.planExtracts;
      const published = await load(undefined, { dir: sound.dir });
      const captured = published.getInputContract()!;
      await releaseAll();
      const spy = spyOn(
         ExtractBinder.prototype,
         "planExtracts",
      ).mockImplementation(async function (this: ExtractBinder) {
         return planned(await plan.call(this));
      });
      try {
         const pkg = await load(
            { contract: captured },
            { dir: otherBroken.dir },
         );
         expect(pkg.getInputFindings().map((f) => f.code)).toContain(
            "load-model-refused",
         );
         const { inputs } = pkg.inputsAnswer();
         expect(inputs).toHaveLength(2);
         expect(inputs!.map((i) => i.verdict)).toEqual(["bound", "bound"]);
      } finally {
         spy.mockRestore();
      }
   });

   it("is refused when the file that declares the extract is", async () => {
      const origin = await originIn(copyBroken.dir);
      expect(origin).toMatchObject({ verdict: "refused", reason: "refused" });
      expect(origin?.findings?.map((f) => f.code)).toEqual([
         "load-model-refused",
      ]);
   });
});
