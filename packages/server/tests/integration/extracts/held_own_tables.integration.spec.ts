// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A published version that reads a managed database's own tables, beside an extract
 * into that database: its answers, its checks, and what it is made again from. The
 * catalog is a DuckLake in a real Postgres, as in extract_runner.ts.
 *
 * Opt-in: set PUBLISHER_TEST_POSTGRES_URL.
 */

import { unloadVersion } from "../../../src/test_helpers/unload_version";
import type { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, beforeAll, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { storedTextAddress } from "../../../src/service/address/stored_address";
import { UnknownConnectionKeys } from "../../../src/service/address/stored_identity";
import { VersionMaker } from "../../../src/service/compile/saves/version_maker";
import { parsePackageName } from "../../../src/service/core/identity";
import { runStoreBindingResolverFor } from "../../../src/service/materialization";
import { PackageLoadPool } from "../../../src/service/package/load/package_load_pool";
import { withModel } from "../../../src/service/package/load_package";
import type { Package } from "../../../src/service/package/package";
import { connectionStoredIdentity } from "../../../src/service/package/stored_address_port";
import type { StartingEnvironment } from "../../../src/service/environment/environment";
import type { LiveChecks } from "../../../src/service/inputs/live_checks";
import { bindAtStart } from "../../../src/service/start/bind_at_start";
import { HeldVersions } from "../../../src/service/start/held_versions";
import type {
   VersionBindingStore,
   VersionContractStore,
} from "../../../src/storage/DatabaseInterface";
import {
   type ExtractEnvironment,
   openExtractEnvironment,
} from "../../../src/test_helpers/conformance/extract_runner";
import { answerTo } from "../../../src/test_helpers/every_query";
import { checksOver, modelsIn } from "../../../src/test_helpers/held_checks";
import { withSettings } from "../../../src/test_helpers/settings_env";
import { writePackageFiles } from "../../../src/test_helpers/temp_package";

const URL = process.env.PUBLISHER_TEST_POSTGRES_URL;
const PACKAGE = "held";
const VERSION = "1.0.0";
/** Each way to name one table, beside an extract into its database, and texts that are nearly alike. */
const modelFor = (
   destination: string,
) => `#(extract) into="credible.held_beside"
query: copied is pg.table('public.others') -> {
  # label="The other's id"
  select: id
}
source: other_ids is pg.sql("SELECT id FROM public.others")
#(extract) into="credible.held_source"
source: copied_source is other_ids
source: by_name is credible.table('mine')
source: in_full is credible.table('credible.main.mine')
source: text is credible.sql("SELECT id FROM mine")
source: text_in_full is credible.sql("SELECT id FROM credible.main.mine")
source: of_table is credible.sql("WITH mine AS (SELECT 7 AS id) SELECT id FROM main.mine")
source: of_with is credible.sql("WITH mine AS (SELECT 7 AS id) SELECT id FROM mine")
source: quotes_path is credible.sql("SELECT id, '${destination}.main.mine' AS word FROM mine")
source: quotes_name is credible.sql("SELECT id, 'mine' AS word FROM mine")
source: given_in is credible.sql("""SELECT id FROM (%{ by_name -> { select: id } })""")
#(materialize)
source: kept is credible.table('of_kept')
`;

// The storage destination may have another name than the managed connection.
const mine = (id: string) => [
   "DROP TABLE IF EXISTS credible.main.mine",
   `CREATE TABLE credible.main.mine AS SELECT ${id} AS id`,
];

const OF_KEPT = [
   "CREATE OR REPLACE TABLE credible.main.of_kept AS SELECT 1::INTEGER AS id, 2.5::DECIMAL(10,2) AS amount",
];

/** What a version that 0.30.x published declares: its table, beside an extract. */
const BEFORE_MODEL = `#(extract) into="credible.held_beside"
query: copied is pg.table('public.others') -> { select: id }
#(materialize)
source: kept is credible.table('of_kept')
`;

/**
 * What 0.30.1 recorded of {@link BEFORE_MODEL}, and what it made the address of
 * its table from. It read the types of `of_kept` where the storage destination
 * is named, so it found none under a name that is not the connection's.
 */
const recorded = (destination: string) => {
   const ofKept = `${destination}.main.of_kept`;
   const isRead = destination === "credible";
   const native = (nativeType: string) => (isRead ? { nativeType } : {});
   const table = (
      connection: string,
      tablePath: string,
      name: string,
      dialect: string,
      columns: { name: string; numberKind: string; nativeType?: string }[],
   ) => ({
      connectionName: connection,
      handle: tablePath,
      kind: "table",
      origin: "inferred",
      columns: columns.map((each) => ({ type: "number", ...each })),
      schema: {
         type: "table",
         name: `${connection}:${name}`,
         dialect,
         tablePath,
         connection,
         fields: columns.map(({ name, numberKind }) => ({
            name,
            type: "number",
            numberType: numberKind,
         })),
      },
   });
   return {
      contract: {
         formatVersion: 1,
         capturedAt: "2026-12-27T08:10:57.520Z",
         capturedBy: { publisher: "0.30.1", malloy: "0.0.442" },
         inputs: [
            // Where the extract's copy was, in the catalog of that server.
            table(
               "credible",
               `${destination}.extracts.held_beside__x2d574050956b5cdf`,
               "held_beside",
               "duckdb",
               [{ name: "id", numberKind: "bigint" }],
            ),
            table("credible", ofKept, "of_kept", "duckdb", [
               { name: "id", numberKind: "integer", ...native("INTEGER") },
               {
                  name: "amount",
                  numberKind: "float",
                  ...native("DECIMAL(10,2)"),
               },
            ]),
            table("pg", "public.others", "public.others", "postgres", [
               { name: "id", numberKind: "bigint", nativeType: "bigint" },
            ]),
         ],
         holdsExtractInputs: true,
         upstreamSchemas: {
            [JSON.stringify(["credible", ofKept])]: isRead
               ? {
                    columns: [
                       { name: "id", nativeType: "INTEGER" },
                       { name: "amount", nativeType: "DECIMAL(10,2)" },
                    ],
                    dialect: "duckdb",
                 }
               : { unread: "not_found" },
         },
      },
      /** The rest of its address is the connection, which each run makes anew. */
      address: {
         environmentName: "e1",
         packageName: PACKAGE,
         connectionName: "credible",
         dialect: "ducklake",
         text: {
            kind: "source" as const,
            body: "is credible . table ( 'of_kept' )",
            ancestors: [],
            aliases: [],
            givens: [],
            flags: [],
         },
         upstream: [
            [
               "credible",
               "table",
               ofKept,
               isRead
                  ? [
                       ["amount", "DECIMAL(10,2)"],
                       ["id", "INTEGER"],
                    ]
                  : "unread",
            ],
         ],
      },
   };
};

describe.each(URL ? ["credible", "store"] : [])(
   "a held version beside an extract, stored through %s",
   (destination) => {
      let x: ExtractEnvironment;
      let pool: PackageLoadPool;
      let held: HeldVersions;
      let directory: string;
      let liveChecks: LiveChecks;
      let told: Partial<StartingEnvironment> = {};

      beforeAll(async () => {
         directory = fs.mkdtempSync(path.join(os.tmpdir(), "held-own-tables-"));
         x = await openExtractEnvironment({
            postgresUrl: URL!,
            postgresOrigin: true,
            destination,
         });
         await x.origin("CREATE TABLE public.others (id bigint)");
         const { environment, repository } = x;
         environment.setRunStoreBindingResolver(
            runStoreBindingResolverFor(repository, "env-1"),
         );
         environment.bindVersions(repository, "env-1", {
            downloaderFor: (_name, location) => async (staging) => {
               await fs.promises.cp(location, staging, { recursive: true });
            },
            contracts: repository as VersionContractStore,
            bindings: repository as VersionBindingStore,
         });
         pool = new PackageLoadPool(1);
         const { checks: live, held: checks } = await checksOver(environment)();
         liveChecks = live;
         held = new HeldVersions({
            models: modelsIn(directory),
            directory,
            maker: new VersionMaker(pool),
            pool,
            bind: bindAtStart,
            checks: () => checks,
            inStore: async () => undefined,
            environment: () => ({ ...environment.atStart(), ...told }),
         });
         environment.setVersionHolder(held);
      }, 300_000);

      afterAll(async () => {
         held?.stop();
         await x?.close();
         await pool?.shutdown();
         fs.rmSync(directory, { recursive: true, force: true });
      });

      const lake = async (statements: string[]) => {
         for (const each of statements) await x.lake(each);
      };

      /** A folder with the files of the version. */
      const folderWith = (
         version = VERSION,
         model = modelFor(destination),
      ): string => {
         const folder = fs.mkdtempSync(path.join(directory, "files-"));
         writePackageFiles(
            folder,
            { "m.malloy": model },
            {
               manifest: {
                  name: PACKAGE,
                  version,
                  // Each version keeps a table of its own.
                  materialization: { scope: "version" },
               },
            },
         );
         return folder;
      };
      const publish = (
         source = folderWith(),
         contract?: { location: string },
      ) => {
         return x.environment.getVersionService()!.publish(
            PACKAGE,
            async (staging) => {
               await fs.promises.cp(source, staging, { recursive: true });
            },
            {
               sourceLocation: source,
               promotion: "on-publish",
               ...(contract && { contract, accepted: true }),
            },
         );
      };
      const now = async (version = VERSION): Promise<Package> =>
         (await x.environment.getVersionService()!.getLoaded(PACKAGE, version))!
            .loaded;
      const ask = async (query: string, version?: string) =>
         withModel(await now(version), "m.malloy", (model) =>
            answerTo(model!, query),
         );
      /** The files of the saved models and versions, each named by its key. */
      const saved = () =>
         fs
            .readdirSync(directory, { recursive: true, encoding: "utf8" })
            .filter((each) => /[0-9a-f]{64}/.test(each));
      const loseSaves = (version = VERSION) => {
         for (const each of fs.readdirSync(directory)) {
            if (!each.startsWith("files-")) {
               fs.rmSync(path.join(directory, each), { recursive: true });
            }
         }
         held.release({
            environmentName: "e1",
            packageName: PACKAGE,
            versionId: version,
         });
         unloadVersion(x.environment, PACKAGE, version);
      };

      it("reads the managed database's own tables, sees them change, and is made again from its contract", async () => {
         const check = () =>
            x.environment.recheckVersion(
               parsePackageName(PACKAGE),
               VERSION,
               "reload",
            );
         const row = (of: object) => [JSON.stringify(of)];
         const OF_TABLE = {
            by_name: row({ id: 1 }),
            in_full: row({ id: 1 }),
            text: row({ id: 1 }),
            text_in_full: row({ id: 1 }),
            given_in: row({ id: 1 }),
            of_table: row({ id: 1 }),
            quotes_path: row({ id: 1, word: `${destination}.main.mine` }),
            quotes_name: row({ id: 1, word: "mine" }),
         };
         // It names no table, whatever its WITH is called.
         const of_with = row({ id: 7 });
         const ANSWERED = { ...OF_TABLE, of_with };
         const REFUSED = {
            ...Object.fromEntries(
               Object.keys(OF_TABLE).map((name) => [
                  name,
                  "SourceRefusedError",
               ]),
            ),
            of_with,
         };
         /** Of each source: its rows, or how it is refused. */
         const answers = async () => {
            const found: Record<string, unknown> = {};
            for (const name of Object.keys(ANSWERED)) {
               const { rows, refused } = (await ask(
                  `run: ${name} -> { select: * }`,
               )) as { rows?: unknown; refused?: Error };
               found[name] = rows ?? refused?.name;
            }
            return found;
         };

         /** What the last check found of the version's inputs. */
         const verdicts = () => [
            ...new Set(
               liveChecks
                  .standing({
                     environmentId: "env-1",
                     packageName: PACKAGE,
                     versionId: VERSION,
                  })
                  ?.map(({ state }) => state),
            ),
         ];

         await lake(OF_KEPT);
         await lake(mine("1::INTEGER"));
         await publish();
         const folder = folderWith();
         expect(await answers()).toEqual(ANSWERED);
         await check();
         expect(await answers()).toEqual(ANSWERED);
         expect(verdicts()).toEqual(["bound"]);

         await lake(mine("'1'"));
         await check();
         expect(await answers()).toEqual(REFUSED);
         expect(verdicts()).toContain("broken");
         await lake(mine("1::INTEGER"));
         await check();
         expect(await answers()).toEqual(ANSWERED);
         expect(verdicts()).toEqual(["bound"]);

         // No table is there to read: its contract is all that it is made from.
         told = { folderOf: async () => folder };
         loseSaves();
         await lake(["DROP TABLE credible.main.mine"]);
         await now();
         const again = held.versionOf("e1", PACKAGE, VERSION);
         await lake(mine("1::INTEGER"));
         expect(await answers()).toEqual(ANSWERED);
         told = {};
         expect(again).toMatchObject({ missing: [] });
         expect(again?.record).toBeDefined();
         await check();
         expect(await answers()).toEqual(ANSWERED);
         expect(verdicts()).toEqual(["bound"]);
         await lake(["DROP TABLE credible.main.mine"]);
         await check();
         expect(await answers()).toEqual(REFUSED);
         expect(verdicts()).toContain("broken");
      }, 300_000);

      it("finds the stored table of a version published on 0.30.x, and that of one published now", async () => {
         const [BEFORE, NOW] = ["1.1.0", "2.0.0"];
         await lake([...OF_KEPT, ...mine("1::INTEGER")]);
         const storedOf = (pkg: Package) => {
            const { sources } = pkg.getBuildPlan({ mechanism: "stored" })!;
            return Object.values(sources ?? {}).map((s) => s.sourceEntityId);
         };
         const folder = folderWith(BEFORE, BEFORE_MODEL);
         const { contract, address } = recorded(destination);
         const { malloyConfig } = x.environment.atStart();
         const stored = storedTextAddress({
            ...address,
            connectionIdentity: connectionStoredIdentity(
               "credible",
               await malloyConfig().connections.lookupConnection("credible"),
               new UnknownConnectionKeys(() => undefined),
            ),
         });
         const location = path.join(directory, "files-contract-0-30.json");
         fs.writeFileSync(location, JSON.stringify({ schema: contract }));

         const query = "run: kept -> { select: id, amount }";
         const answers = async (version: string) => {
            const { rows, servedFrom } = (await ask(query, version)) as {
               rows?: unknown;
               servedFrom?: unknown;
            };
            return { rows, servedFrom, at: storedOf(await now(version)) };
         };
         const build = async () =>
            expect(await x.build(PACKAGE)).toMatchObject({
               status: "MANIFEST_FILE_READY",
            });
         await withSettings(
            {
               env: {
                  PUBLISHER_CONTRACT_LOCATION_ROOTS: directory,
               },
            },
            async () => {
               await publish(folder, { location });
               await build();
               const kept = await answers(BEFORE);
               expect(kept).toMatchObject({
                  servedFrom: "database",
                  at: [stored],
               });
               await publish(folderWith(NOW));
               await build();
               const next = await answers(NOW);
               expect(next).toMatchObject({
                  rows: kept.rows,
                  servedFrom: "database",
               });
               // The type of a column is in the address where it was read.
               if (destination === "store") {
                  expect(next.at).not.toEqual(kept.at);
               }

               // Each version's: what is lost below is lost for all of them.
               const atPublish = saved();
               for (const [version, was] of [
                  [BEFORE, kept],
                  [NOW, next],
               ] as const) {
                  for (const cause of ["reload", "route"] as const) {
                     await x.environment.recheckVersion(
                        parsePackageName(PACKAGE),
                        version,
                        cause,
                     );
                     expect(await answers(version)).toEqual(was);
                  }
                  loseSaves(version);
                  expect(await answers(version)).toEqual(was);
                  // Made again, they are the ones that the publish made.
                  expect(saved()).not.toEqual([]);
                  expect(atPublish).toEqual(expect.arrayContaining(saved()));
               }
            },
         );

         // Checked by age, from a query: each has its table still.
         await withSettings(
            { env: { PUBLISHER_INPUTS_CHECK_INTERVAL_SECONDS: "1" } },
            async () => {
               for (const version of [BEFORE, NOW]) {
                  const was = await answers(version);
                  await Bun.sleep(1_100);
                  await answers(version);
                  await Bun.sleep(3_000);
                  expect(await answers(version)).toEqual(was);
               }
            },
         );
      }, 300_000);

      it("captures a version from its contract, with the extract's labels, while a table that it holds is gone", async () => {
         const [FIRST, NEXT] = ["3.0.0", "3.1.0"];
         await lake([...OF_KEPT, ...mine("1::INTEGER")]);
         await publish(folderWith(FIRST));
         const copied = async (version: string) =>
            withModel(await now(version), "m.malloy", (model) =>
               JSON.stringify(model!.getModelDef()!.contents.copied),
            );
         expect(await copied(FIRST)).toContain("The other's id");
         const contract = (await now(FIRST)).getInputContract()!;
         const location = path.join(directory, "files-contract-first.json");
         fs.writeFileSync(location, JSON.stringify({ schema: contract }));
         await lake(["DROP TABLE credible.main.mine"]);
         await withSettings(
            { env: { PUBLISHER_CONTRACT_LOCATION_ROOTS: directory } },
            () => publish(folderWith(NEXT), { location }),
         );
         expect(await copied(NEXT)).toContain("The other's id");
      }, 300_000);

      it("asks nothing of a table outside the readable schemas, for the extract's labels neither", async () => {
         await lake([
            ...OF_KEPT,
            ...mine("1::INTEGER"),
            ...["elsewhere", "extracts"].flatMap((schema) => [
               `CREATE SCHEMA IF NOT EXISTS credible.${schema}`,
               `CREATE OR REPLACE TABLE credible.${schema}.unlisted AS SELECT 1 AS id`,
            ]),
         ]);
         const { malloyConfig } = x.environment.atStart();
         const base =
            await malloyConfig().connections.lookupConnection("credible");
         const asked = [
            spyOn(base as DuckDBConnection, "runRawSQL"),
            spyOn(base as DuckDBConnection, "runSQL"),
            spyOn(base, "fetchSchemaForTables"),
            spyOn(base, "fetchSchemaForSQLStruct"),
         ];
         try {
            // One is where the copies of extracts are.
            const paths = ["elsewhere", "extracts"].flatMap((schema) => [
               `${schema}.unlisted`,
               `credible.${schema}.unlisted`,
            ]);
            const reads = paths.flatMap((table) => [
               `credible.table('${table}')`,
               `credible.sql("SELECT id FROM ${table}")`,
            ]);
            for (const [i, read] of reads.entries()) {
               const folder = folderWith(`4.${i}.0`);
               fs.appendFileSync(
                  path.join(folder, "m.malloy"),
                  `source: outside is ${read}\n`,
               );
               // One error for all that the publish refuses.
               await expect(publish(folder)).rejects.toThrow(
                  "which it may not",
               );
            }
            // Nor has a text a name for what an extract makes.
            const targets = ["", "main.", "credible.main."];
            for (const [i, schema] of targets.entries()) {
               const folder = folderWith(`5.${i}.0`);
               fs.appendFileSync(
                  path.join(folder, "m.malloy"),
                  `source: outside is credible.sql("SELECT id FROM ${schema}held_beside")\n`,
               );
               await expect(publish(folder)).rejects.toThrow(
                  "read an extract through its target's .table()",
               );
            }
            const texts = asked.flatMap(({ mock }) =>
               mock.calls.map(([what]) => JSON.stringify(what)),
            );
            // The tables that it may read are asked for by the same way.
            expect(texts.some((text) => text.includes("mine"))).toBe(true);
            expect(texts.filter((text) => text.includes("unlisted"))).toEqual(
               [],
            );
         } finally {
            for (const each of asked) each.mockRestore();
         }
      }, 300_000);
   },
);
