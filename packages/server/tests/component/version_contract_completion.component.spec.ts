// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a published version's stored contract takes from a catalog, and when
 * (docs/inputs.md, §2): never a table's earlier reading in place of a read
 * that failed, and never anything for a contract the version's host keeps.
 * End to end through a real Environment on DuckDB, restarts included.
 */

import {
   afterAll,
   afterEach,
   beforeAll,
   beforeEach,
   describe,
   expect,
   it,
   setDefaultTimeout,
   spyOn,
} from "bun:test";
import { DuckDBConnection as MalloyDuckDBConnection } from "@malloydata/db-duckdb";
import * as fs from "fs";
import * as path from "path";
import { Environment } from "../../src/service/environment/environment";
import { parsePackageName, VersionRef } from "../../src/service/core/identity";
import type { VersionContract } from "../../src/service/inputs/contract";
import { runStoreBindingResolverFor } from "../../src/service/materialization/run/run_history";
import type {
   ResourceRepository,
   VersionContractStore,
} from "../../src/storage/DatabaseInterface";
import type { DuckDBConnection } from "../../src/storage/duckdb/DuckDBConnection";
import { freshLoadPool } from "../../src/test_helpers/conformance/package_runner";
import { installSettings } from "../../src/test_helpers/settings_env";
import { writePackageFiles } from "../../src/test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../src/test_helpers/temp_storage";

setDefaultTimeout(300_000);

/** The prototype that defines `runSQL`. */
const duckdbProto = Object.getPrototypeOf(
   MalloyDuckDBConnection.prototype,
) as MalloyDuckDBConnection;

const ENV = "e1";
const ENV_ID = "env-1";
const PKG = "pkg";
const EV = JSON.stringify(["warehouse", "ev"]);

const MODEL = `##! experimental.persistence
source: ev is warehouse.table('ev')

#(materialize) name="by_amt"
source: by_amt is ev -> { group_by: amt }
`;

describe("a version's stored contract", () => {
   let root: string;
   let envPath: string;
   let upstream: string;
   let db: DuckDBConnection;
   let repo: ResourceRepository;
   let store: VersionContractStore;
   let env: Environment;
   let restore: () => void;

   beforeAll(async () => {
      restore = installSettings({
         env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
      }).restore;
      await freshLoadPool();
   });

   afterAll(async () => {
      restore();
      await freshLoadPool();
   });

   /** The table, typed as its file's values read: what the setup creates. */
   const setup = () =>
      `CREATE OR REPLACE TABLE ev AS SELECT amt FROM read_csv_auto('${upstream}')`;
   const amounts = (value: string) =>
      fs.promises.writeFile(upstream, `amt\n${value}\n`);

   const start = async () => {
      env = await Environment.create(ENV, envPath, [
         {
            name: "warehouse",
            type: "duckdb",
            duckdbConnection: { setupSQL: setup() },
         } as never,
      ]);
      env.bindVersions(repo, ENV_ID, {
         downloaderFor: (_name, location) => (stagingPath) =>
            fs.promises.cp(location, stagingPath, { recursive: true }),
         contracts: store,
      });
      env.setRunStoreBindingResolver(runStoreBindingResolverFor(repo, ENV_ID));
   };
   const restart = async () => {
      await env.closeAllConnections();
      await freshLoadPool();
      await start();
   };

   /** What `pkg` warns of the types its contract does not hold. */
   const typesUnread = (pkg: Awaited<ReturnType<typeof publish>>) =>
      (pkg.getPackageMetadata().warnings ?? []).filter(
         (w) => w.code === "upstream-types-unread",
      );
   const publish = async (version: string, options: object = {}) => {
      const source = path.join(root, "sources", version);
      writePackageFiles(
         source,
         { "m.malloy": MODEL },
         { manifest: { name: PKG, description: "fixture", version } },
      );
      return (
         await env
            .getVersionService()!
            .publish(
               PKG,
               (stagingPath) =>
                  fs.promises.cp(source, stagingPath, { recursive: true }),
               {
                  sourceLocation: source,
                  promotion: "on-publish",
                  ...options,
               },
            )
      ).loaded;
   };
   const load = (version: string) =>
      env.getPackage(parsePackageName(PKG), false, {
         versionId: VersionRef.parse(version),
      });
   const row = (version: string) =>
      store.getVersionContract(ENV_ID, PKG, version);
   const stored = async (version: string): Promise<VersionContract> =>
      JSON.parse((await row(version))!.contract!);
   const amt = (contract: VersionContract) =>
      contract.inputs.find((i) => i.handle === "ev")!.columns[0];

   beforeEach(async () => {
      ({ root, envPath, db, repo } = await openTempStorage("contract-whole-", {
         id: ENV_ID,
         name: ENV,
      }));
      store = repo as VersionContractStore;
      // Under the connection's working directory, which is all it may read.
      upstream = path.join(envPath, "upstream.csv");
      await amounts("1");
      await start();
   });

   afterEach(async () => {
      await env?.closeAllConnections().catch(() => undefined);
      await disposeTempStorage({ db, root });
   });

   it("is refused with no row while a table cannot be read, and then holds the table as it is", async () => {
      const first = (await publish("1.0.0")).inputsAnswer().contract!;
      expect(amt(await stored("1.0.0"))).toMatchObject({
         type: "number",
         nativeType: "BIGINT",
      });
      const { upstreamSchemas: _none, ...untyped } =
         first.schema as unknown as VersionContract;
      const hosted = path.join(envPath, "untyped.json");
      fs.writeFileSync(hosted, JSON.stringify({ ...first, schema: untyped }));

      await amounts("east");
      await (await env.getMalloyConnection("warehouse")).runSQL(setup());
      const run = duckdbProto.runSQL;
      const refuse = spyOn(duckdbProto, "runSQL").mockImplementation(function (
         this: MalloyDuckDBConnection,
         ...args: Parameters<typeof run>
      ) {
         if (/^DESCRIBE SELECT \* FROM [^]*\bev\b/i.test(args[0])) {
            return Promise.reject(new Error("IO Error: Connection reset"));
         }
         return run.apply(this, args);
      });
      try {
         await expect(publish("2.0.0")).rejects.toThrow(
            /load-check-incomplete/,
         );
         expect(refuse).toHaveBeenCalled();
         // One that its host accepted, whose contract lacks only the types, is placed.
         const placed = await publish("3.0.0", {
            contract: { location: hosted },
            accepted: true,
         });
         expect(typesUnread(placed)).toEqual([
            {
               code: "upstream-types-unread",
               severity: "warn",
               message: expect.stringContaining(
                  '"ev" (connection "warehouse")',
               ),
            },
         ]);
      } finally {
         refuse.mockRestore();
      }
      expect(await row("2.0.0")).toBeNull();

      await publish("2.0.0");
      const captured = await stored("2.0.0");
      expect(amt(captured)).toMatchObject({
         type: "string",
         nativeType: "VARCHAR",
      });
      expect(captured.upstreamSchemas![EV]).toEqual({
         columns: [{ name: "amt", nativeType: "VARCHAR" }],
         dialect: "duckdb",
      });

      await restart();
      const whole = await load("2.0.0");
      expect(whole.getInputFindings()).toEqual([]);
      expect(typesUnread(whole)).toEqual([]);
      expect(await stored("2.0.0")).toEqual(captured);
   });

   it("lists on a publish's answer what could not be read, until it is read", async () => {
      const run = duckdbProto.runSQL;
      const refuse = spyOn(duckdbProto, "runSQL").mockImplementation(function (
         this: MalloyDuckDBConnection,
         ...args: Parameters<typeof run>
      ) {
         if (/^DESCRIBE SELECT \* FROM [^]*\bev\b/i.test(args[0])) {
            return Promise.reject(new Error("IO Error: Connection reset"));
         }
         return run.apply(this, args);
      });
      const accepted = { accepted: true };
      const listed = {
         missingInputs: [
            {
               connectionName: "warehouse",
               handle: "ev",
               reason: "not_finished" as const,
            },
         ],
      };
      try {
         expect((await publish("1.0.0", accepted)).missingInputs()).toEqual(
            listed,
         );
         // The same publish again, and one after a restart, find the same.
         expect((await publish("1.0.0", accepted)).missingInputs()).toEqual(
            listed,
         );
         await restart();
         expect((await publish("1.0.0", accepted)).missingInputs()).toEqual(
            listed,
         );
      } finally {
         refuse.mockRestore();
      }
      await restart();
      expect((await publish("1.0.0", accepted)).missingInputs()).toEqual({});
      expect((await publish("2.0.0", accepted)).missingInputs()).toEqual({});
   });

   for (const owner of [null, "host:h1"]) {
      it(`is never written for a contract its host keeps, owner=${owner}`, async () => {
         const answer = (await publish("1.0.0")).inputsAnswer().contract!;
         // As a release before 0.30.0 captured it.
         const { upstreamSchemas: _none, ...schema } =
            answer.schema as unknown as VersionContract;
         const hosted = path.join(envPath, "hosted.json");
         fs.writeFileSync(hosted, JSON.stringify({ ...answer, schema }));
         await publish("2.0.0", { contract: { location: hosted } });
         if (owner !== null) {
            await db.run(
               "UPDATE versions SET owner = ? WHERE environment_id = ? AND package_name = ? AND version_id = '2.0.0'",
               [owner, ENV_ID, PKG],
            );
         }
         const before = await row("2.0.0");
         expect(before).toMatchObject({
            contractLocation: hosted,
            contract: null,
         });

         await restart();
         const again = await load("2.0.0");
         expect(Object.keys(again.getBuildPlan()!.sources)).toHaveLength(1);
         expect(await row("2.0.0")).toEqual(before);
      });
   }
});
