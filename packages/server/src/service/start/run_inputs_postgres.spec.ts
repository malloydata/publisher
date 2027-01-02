// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A run of a held version, from its version file and what the load worker makes for
 * it, in a real environment with its store and a real worker thread. It builds the
 * tables that a run builds which compiles its plan itself, row for row, and it
 * compiles nothing on this thread. A table that changed since the version was
 * published stops what reads it, and a worker that dies or never answers fails the
 * run: the tables built before stay. On DuckDB, and on Postgres where
 * `PUBLISHER_TEST_POSTGRES_URL` names one.
 */

import { Malloy } from "@malloydata/malloy";
import * as fs from "fs";
import * as path from "path";
import {
   afterEach,
   beforeEach,
   describe,
   expect,
   it,
   mock,
   spyOn,
} from "bun:test";
import { BadRequestError } from "../../errors";
import {
   CONTRACT_TABLES,
   type ContractServer,
   contractServer,
} from "../../test_helpers/contract_server";
import {
   runToSettled,
   serviceOverEnvironment,
} from "../../test_helpers/materialization_service_harness";
import { spyOnDuckDB } from "../../test_helpers/duckdb_prototype_spy";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { checkInputs } from "../../test_helpers/holder_for_specs";
import { buildEnvironmentMalloyConfig } from "../connections/connection";
import { compileURL } from "../core/compile_root";
import { parsePackageName } from "../core/identity";
import type { SavesJob } from "../compile/saves/make_saves";
import type {
   Materialization,
   ResourceRepository,
} from "../../storage/DatabaseInterface";
import {
   __setPackageLoadPoolForTests,
   PackageLoadPool,
} from "../package/load/package_load_pool";
import { runInputs } from "./run_inputs";

const URL = process.env.PUBLISHER_TEST_POSTGRES_URL;
const SCHEMA = `runinputs_${Math.random().toString(36).slice(2, 8)}`;

const model = (connection: string, orders: string, customers: string) => `
source: customers is ${connection}.table('${customers}') extend {
  primary_key: id
}
#(materialize)
source: by_region is ${connection}.table('${orders}') -> {
  group_by: region
  aggregate: total is amount.sum(), n is count()
}
#(materialize)
source: over_region is by_region -> { aggregate: grand is total.sum() }
#(materialize) name="wide_table"
source: wide is ${connection}.table('${orders}') -> { select: * }
#(materialize)
query: named is by_region -> { select: region, total; order_by: region }
source: orders is ${connection}.table('${orders}') extend {
  join_one: customers on customer_id = customers.id
  #(rollup) grain=["region"]
  measure: revenue is amount.sum()
  #(materialize)
  view: by_customer is { group_by: customers.name; aggregate: revenue }
}
`;

let server: ContractServer;

afterEach(() => server.close());

const run = (options = {}): Promise<Materialization> =>
   runToSettled(
      serviceOverEnvironment(
         () => server.store as unknown as ResourceRepository,
         () => server.environment,
      ),
      server.store as unknown as ResourceRepository,
      "e1",
      "pkg",
      90_000,
      { version: "1.0.0", forceRefresh: true, ...options } as never,
   );

/** Each table of a run, by its address: the source, and the rows in it. */
async function tablesOf({ manifest }: Materialization, on = "warehouse") {
   const connection = await server.environment.getMalloyConnection(on);
   const found: Record<string, unknown> = {};
   for (const [address, entry] of Object.entries(manifest?.entries ?? {})) {
      const { sourceName, physicalTableName } = entry;
      const { rows } = await connection.runSQL(
         // Malloy's Postgres connection answers the column `row` of each row.
         on === "pg"
            ? `SELECT row_to_json(t) AS "row" FROM ${physicalTableName} AS t`
            : `SELECT * FROM ${physicalTableName}`,
         { rowLimit: 1000 },
      );
      expect(rows).not.toContain(undefined as never);
      found[address] = {
         sourceName,
         rows: rows.map((row) => JSON.stringify(row)).sort(),
      };
   }
   return found;
}

/** A run as today, one that compiles its plan here, then one from the version's file. */
async function bothWays(on?: string) {
   const pkg = await server.loaded();
   const { runInputs } = pkg;
   if (!runInputs) throw new Error("A held version gives its run's inputs.");
   pkg.runInputs = undefined;
   const compiled = await run();
   const asCompiled = await tablesOf(compiled, on);
   pkg.runInputs = runInputs;
   const compiles = spyOn(Malloy, "compile");
   try {
      const planned = await run();
      expect(compiles).not.toHaveBeenCalled();
      expect([compiled.status, planned.status]).toEqual([
         "MANIFEST_FILE_READY",
         "MANIFEST_FILE_READY",
      ]);
      expect(planned.manifest?.failures ?? {}).toEqual({});
      return { asCompiled, asPlanned: await tablesOf(planned, on) };
   } finally {
      compiles.mockRestore();
   }
}

type MakeSaves = PackageLoadPool["makeSaves"];

/** Has the worker's job for a run be asked `instead`. The pool is dropped after it. */
async function forRuns(
   pool: PackageLoadPool,
   instead: (ask: MakeSaves, given: Parameters<MakeSaves>[0]) => unknown,
): Promise<void> {
   await __setPackageLoadPoolForTests(pool);
   const makeSaves = pool.makeSaves.bind(pool);
   pool.makeSaves = async (given) =>
      (given.job as Partial<SavesJob>).buildModels
         ? instead(makeSaves, given)
         : makeSaves(given);
}

const publish = async () => {
   server = await contractServer();
   await checkInputs(server.environment);
   await server.publish({
      "m.malloy": model("warehouse", "orders", "customers"),
   });
};

describe("a run from the version file and the worker's build models", () => {
   beforeEach(publish);

   it("builds the tables that a run builds which compiles its plan", async () => {
      const { asCompiled, asPlanned } = await bothWays();
      expect(Object.keys(asPlanned)).toHaveLength(6);
      expect(asPlanned).toEqual(asCompiled);
   }, 120_000);

   it("builds the same after a connection that nothing reads is added, and after it is removed", async () => {
      const before = Object.keys(await tablesOf(await run())).sort();
      const { environment } = server;
      const reconfigured = async (more: object[]) => {
         environment.updateConnections(
            buildEnvironmentMalloyConfig(
               [
                  {
                     name: "warehouse",
                     type: "duckdb",
                     duckdbConnection: { setupSQL: "SELECT 1" },
                  },
                  ...more,
               ] as never,
               environment.getEnvironmentPath(),
            ),
         );
         const warehouse = await environment.getMalloyConnection("warehouse");
         for (const sql of Object.values(CONTRACT_TABLES)) {
            await warehouse.runSQL(sql);
         }
      };
      const unrelated = {
         name: "unrelated",
         type: "duckdb",
         duckdbConnection: { setupSQL: "SELECT 2" },
      };
      for (const more of [[unrelated], []]) {
         await reconfigured(more);
         for (const isReloaded of [false, true]) {
            if (isReloaded) await server.reload();
            const { status, error, manifest } = await run();
            expect([status, error]).toEqual(["MANIFEST_FILE_READY", null]);
            expect(Object.keys(manifest?.entries ?? {}).sort()).toEqual(before);
         }
      }
   }, 120_000);

   it("stops at its start what reads a table that changed", async () => {
      const first = await run();
      const before = await tablesOf(first);
      await server.warehouse.runSQL(
         "ALTER TABLE orders ALTER amount TYPE VARCHAR",
      );
      const creates = spyOnDuckDB("runSQL");
      try {
         const { manifest } = await run();
         const failures = Object.values(manifest?.failures ?? {});
         expect(failures).toHaveLength(6);
         for (const failure of failures) {
            expect(failure).toMatchObject({
               code: "source_refused",
               retryable: false,
            });
         }
         const said = creates.mock.calls.map(([sql]) => sql);
         expect(said.filter((sql) => /^CREATE/i.test(sql))).toEqual([]);
      } finally {
         creates.mockRestore();
      }
      expect(await tablesOf(first)).toEqual(before);
   }, 120_000);

   it("keeps the old table where the table that it reads changed during the build", async () => {
      const first = await run();
      const before = await tablesOf(first);
      const pkg = await server.loaded();
      const refusal = pkg.buildRefusal.bind(pkg);
      let asked = 0;
      pkg.buildRefusal = ((name, ...of) => {
         if (name !== "wide" || ++asked < 2) return refusal(name, ...of);
         return server.warehouse
            .runSQL("ALTER TABLE orders ALTER amount TYPE VARCHAR")
            .then(() => refusal(name, ...of));
      }) as typeof pkg.buildRefusal;
      await server.warehouse.runSQL("DELETE FROM orders WHERE id = 1");
      const { manifest } = await run({ sourceNames: ["wide"] });
      expect(asked).toBe(2);
      expect(Object.values(manifest?.failures ?? {})).toMatchObject([
         { sourceName: "wide", code: "source_refused", retryable: false },
      ]);
      expect(await tablesOf(first)).toEqual(before);
   }, 120_000);

   it("fails, to be tried again, where the worker dies, and the next run builds", async () => {
      const first = await run();
      const before = await tablesOf(first);
      const pool = new PackageLoadPool(1);
      let isDead = true;
      await forRuns(pool, (ask, given) =>
         ask({
            ...given,
            read: async (missing, stopped) => {
               if (isDead) {
                  const { workers } = pool as unknown as {
                     workers: { worker: { terminate(): unknown } }[];
                  };
                  for (const { worker } of workers) worker.terminate();
               }
               return given.read(missing, stopped);
            },
         }),
      );
      const { status, error, metadata, manifest } = await run();
      expect(status).toBe("FAILED");
      expect(manifest).toBeNull();
      expect(error).toBe(
         "The worker that plans what a run builds exited. The server may be short of memory; its log says more. Nothing was built, and the tables built before stay as they are. Run it again.",
      );
      expect(metadata).toMatchObject({ errorRetryable: true });
      expect(await tablesOf(first)).toEqual(before);
      isDead = false;
      expect(await tablesOf(await run())).toEqual(before);
   }, 120_000);

   it("fails, to be tried again, where the worker never answers", async () => {
      const first = await run();
      const before = await tablesOf(first);
      await forRuns(
         new PackageLoadPool(1, undefined, { jobTimeoutMs: 1_500 }),
         (ask, given) => ask({ ...given, read: () => new Promise(() => {}) }),
      );
      const { status, error, metadata } = await run();
      expect(status).toBe("FAILED");
      expect(error).toStartWith(
         "The worker that plans what a run builds ran past twice packageLoad.jobTimeoutMs (3000 ms in all) and was stopped.",
      );
      expect(metadata).toMatchObject({ errorRetryable: true });
      expect(await tablesOf(first)).toEqual(before);
   }, 120_000);

   for (const [what, harm] of [
      ["gone", (file: string) => fs.rmSync(file)],
      ["damaged", (file: string) => fs.writeFileSync(file, "{")],
   ] as const) {
      it(`builds the same where every file of the version's compile is ${what}`, async () => {
         const before = await tablesOf(await run());
         let harmed = 0;
         await forRuns(new PackageLoadPool(1), (ask, given) => {
            const { directory } = given.job as SavesJob;
            for (const name of fs.readdirSync(directory, { recursive: true })) {
               const file = path.join(directory, String(name));
               if (!fs.statSync(file).isFile()) continue;
               harm(file);
               harmed++;
            }
            return ask(given);
         });
         const again = await run();
         expect(harmed).toBeGreaterThan(1);
         expect([again.status, again.error]).toEqual([
            "MANIFEST_FILE_READY",
            null,
         ]);
         expect(await tablesOf(again)).toEqual(before);
      }, 120_000);
   }

   it("asks the worker for nothing where the version's tables could not be planned", async () => {
      const storedTables = { failed: "No plan: m.malloy." };
      const buildModels = mock();
      const failed = runInputs(
         {} as never,
         async () => ({ version: {}, file: { storedTables } }) as never,
         { maker: { buildModels } },
      );
      await expect(failed).rejects.toBeInstanceOf(BadRequestError);
      await expect(failed).rejects.toThrow("No plan: m.malloy.");
      expect(buildModels).not.toHaveBeenCalled();
   });

   it("compiles nothing itself where the worker's job fails", async () => {
      await forRuns(new PackageLoadPool(1), async () => {
         throw new Error("no models");
      });
      const compiles = spyOn(Malloy, "compile");
      try {
         const { status, error } = await run();
         expect([status, error]).toEqual(["FAILED", "no models"]);
         expect(compiles).not.toHaveBeenCalled();
      } finally {
         compiles.mockRestore();
      }
   }, 120_000);
});

describe("a run of a package with no version", () => {
   const MODEL = (aggregate: string) => `#(materialize)
source: by_region is warehouse.table('orders') -> { group_by: region; aggregate: total is ${aggregate} }
`;
   /** The package "live", loaded, and how its files are written again and run. */
   async function liveOf(files: Record<string, string>) {
      server = await contractServer();
      const { environment } = server;
      const store = server.store as unknown as ResourceRepository;
      const folder = path.join(environment.getEnvironmentPath(), "live");
      const write = (now: Record<string, string>) =>
         writePackageFiles(folder, now, { manifest: { name: "live" } });
      write(files);
      await environment.addPackage(parsePackageName("live"));
      const service = serviceOverEnvironment(
         () => store,
         () => environment,
      );
      const asked = { forceRefresh: true } as never;
      return {
         write,
         plan: async () =>
            (
               await environment.getPackage(parsePackageName("live"), false)
            ).getBuildPlan(),
         runLive: () =>
            runToSettled(service, store, "e1", "live", 60_000, asked),
         start: () => service.createMaterialization("e1", "live", asked),
         cancel: (id: string) => service.stopMaterialization("e1", "live", id),
         settled: async (id: string) => {
            for (;;) {
               const now = await store.getMaterializationById(id);
               if (now?.completedAt) return now;
               await Bun.sleep(50);
            }
         },
      };
   }

   it("builds its files as they are now over the columns it was loaded with", async () => {
      const live = await liveOf({ "m.malloy": MODEL("amount.sum()") });
      const { runLive } = live;
      const write = (aggregate: string) =>
         live.write({ "m.malloy": MODEL(aggregate) });
      const first = await runLive();
      expect(first.status).toBe("MANIFEST_FILE_READY");
      const before = await tablesOf(first);
      write("amount.max()");
      const compiles = spyOn(Malloy, "compile");
      const edited = await tablesOf(await runLive());
      expect(compiles).not.toHaveBeenCalled();
      compiles.mockRestore();
      const rowsOf = (tables: typeof before) =>
         Object.values(tables).flatMap(
            (one) => (one as { rows: string[] }).rows,
         );
      expect(Object.keys(edited)).not.toEqual(Object.keys(before));
      expect(rowsOf(edited)).toEqual([
         '{"region":"east","total":30}',
         '{"region":"west","total":20}',
      ]);
      // A type that changed is read by a reload: until then the address stays.
      await server.warehouse.runSQL(
         "ALTER TABLE orders ALTER amount TYPE DOUBLE",
      );
      const last = await runLive();
      const retyped = await tablesOf(last);
      expect(Object.keys(retyped)).toEqual(Object.keys(edited));
      write("no_such.max()");
      const refused = await runLive();
      expect(refused.status).toBe("FAILED");
      expect(refused.error).toContain("no_such");
      expect(await tablesOf(last)).toEqual(retyped);
   }, 120_000);

   it("reports by name each source that a retype broke, and builds the others", async () => {
      const { runLive } = await liveOf({
         "m.malloy": `${MODEL("amount.sum()")}#(materialize)
source: by_customer is warehouse.table('orders') -> { group_by: customer_id; aggregate: n is count() }
`,
      });
      const first = await runLive();
      const before = await tablesOf(first);
      expect(Object.keys(before)).toHaveLength(2);
      const { warehouse } = server;
      await warehouse.runSQL("ALTER TABLE orders ALTER amount TYPE VARCHAR");
      const { status, manifest } = await runLive();
      expect(status).toBe("MANIFEST_FILE_READY");
      const failures = Object.values(manifest?.failures ?? {});
      expect(failures).toMatchObject([
         {
            sourceName: "by_region",
            reason: expect.stringContaining("sum(VARCHAR)"),
         },
      ]);
      expect(
         Object.values(manifest?.entries ?? {}).map(
            ({ sourceName }) => sourceName,
         ),
      ).toContain("by_customer");
      expect(await tablesOf(first)).toEqual(before);
   }, 120_000);

   const LOST = `#(materialize)
source: lost is warehouse.table('nowhere') -> { select: * }
`;
   it("goes without a file that reads a table which is not there", async () => {
      const { runLive, plan } = await liveOf({
         "m.malloy": MODEL("amount.sum()"),
         "n.malloy": LOST,
      });
      const { status, manifest } = await runLive();
      expect(status).toBe("MANIFEST_FILE_READY");
      expect(
         Object.values(manifest?.entries ?? {}).map(
            ({ sourceName }) => sourceName,
         ),
      ).toEqual(["by_region"]);
      // The plan read after it says that this file's sources are not in it.
      const { sources, omittedFiles } = await plan();
      expect(Object.values(sources).map(({ name }) => name)).toEqual([
         "by_region",
      ]);
      const { href } = compileURL("n.malloy");
      expect(omittedFiles).toEqual(
         ["", ".persist-view.malloy", ".preaggregate.malloy"].map((suffix) => ({
            file: `${href}${suffix}`,
            reason: "model_refused",
         })),
      );
   }, 120_000);

   it("names the file and the table where no other declares a stored table", async () => {
      const { runLive } = await liveOf({ "n.malloy": LOST });
      const { status, error, metadata } = await runLive();
      expect(status).toBe("FAILED");
      expect(error).toContain(
         'n.malloy: Table "nowhere" on connection warehouse is gone or could not be read.',
      );
      expect(metadata).toMatchObject({
         errorRetryable: true,
         omittedFiles: [
            { file: "n.malloy", reason: "model_refused", retryable: true },
         ],
      });
   }, 120_000);

   for (const [what, limits, said] of [
      ["dies", {}, "The worker that plans what a run builds exited."],
      [
         "never answers",
         { jobTimeoutMs: 1_500 },
         "The worker that plans what a run builds ran past twice",
      ],
   ] as const) {
      it(`fails, to be tried again, where the worker ${what} as it reads the files again`, async () => {
         const { runLive } = await liveOf({
            "m.malloy": MODEL("amount.sum()"),
         });
         const first = await runLive();
         const before = await tablesOf(first);
         const pool = new PackageLoadPool(1, undefined, limits);
         await __setPackageLoadPoolForTests(pool);
         const makeSaves = pool.makeSaves.bind(pool);
         pool.makeSaves = (given) =>
            makeSaves({
               ...given,
               read: () => {
                  if (what === "dies") {
                     const { workers } = pool as unknown as {
                        workers: { worker: { terminate(): unknown } }[];
                     };
                     for (const { worker } of workers) worker.terminate();
                  }
                  return new Promise(() => {});
               },
            });
         const { status, error, metadata } = await runLive();
         expect(status).toBe("FAILED");
         expect(error).toStartWith(said);
         expect(metadata).toMatchObject({ errorRetryable: true });
         expect(await tablesOf(first)).toEqual(before);
      }, 120_000);
   }

   it("is cancelled with no error where its files are being read again", async () => {
      const live = await liveOf({ "m.malloy": MODEL("amount.sum()") });
      const pool = new PackageLoadPool(1);
      await __setPackageLoadPoolForTests(pool);
      const makeSaves = pool.makeSaves.bind(pool);
      const reading = Promise.withResolvers<void>();
      pool.makeSaves = (given) =>
         makeSaves({
            ...given,
            read: () => {
               reading.resolve();
               return new Promise(() => {});
            },
         });
      const { id } = await live.start();
      await reading.promise;
      await live.cancel(id);
      const { status, metadata } = await live.settled(id);
      expect(status).toBe("CANCELLED");
      expect(metadata).not.toHaveProperty("errorAtCancel");
   }, 120_000);
});

describe.skipIf(!URL)("the same on Postgres", () => {
   const sql = async (text: string) => {
      const { Client } = await import("pg");
      const client = new Client({ connectionString: URL });
      await client.connect();
      await client.query(text).finally(() => client.end());
   };
   beforeEach(async () => {
      await sql(
         `CREATE SCHEMA ${SCHEMA};
          CREATE TABLE ${SCHEMA}.orders (id int, region text, amount numeric(10,2), customer_id bigint, ordered_at timestamptz);
          INSERT INTO ${SCHEMA}.orders VALUES (1, 'east', 10.25, 1, '2024-01-01'), (2, 'west', 20, 2, '2024-01-02'), (3, 'east', NULL, 1, NULL);
          CREATE TABLE ${SCHEMA}.customers (id bigint, name text);
          INSERT INTO ${SCHEMA}.customers VALUES (1, 'ann'), (2, 'bob')`,
      );
      server = await contractServer([
         {
            name: "pg",
            type: "postgres",
            postgresConnection: { connectionString: URL },
         },
      ]);
      await checkInputs(server.environment);
      await server.publish({
         "m.malloy": model("pg", `${SCHEMA}.orders`, `${SCHEMA}.customers`),
      });
   }, 60_000);
   afterEach(() => sql(`DROP SCHEMA ${SCHEMA} CASCADE`));

   it("builds the tables that a run builds which compiles its plan", async () => {
      const { asCompiled, asPlanned } = await bothWays("pg");
      expect(Object.keys(asPlanned)).toHaveLength(6);
      expect(asPlanned).toEqual(asCompiled);
   }, 120_000);
});
