// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A connection's `targetTag` on the manifest entry of each table built on it
 * (`builtTargetTag`), through a real Environment and MaterializationService
 * on DuckDB: a build writes it, an entry that a run carries or a re-sent
 * instruction finds keeps the one its build wrote, and nothing compares it.
 * Setting or changing it moves no address and no saved model's key, and a
 * table built under another tag is served as before.
 */

import {
   afterEach,
   beforeEach,
   describe,
   expect,
   it,
   setDefaultTimeout,
} from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { parsePackageName, VersionRef } from "../../src/service/core/identity";
import { Environment } from "../../src/service/environment/environment";
import { unrecordedAudit } from "../../src/service/governance/access_record";
import { runStoreBindingResolverFor } from "../../src/service/materialization/run/run_history";
import { QueryPrivileges } from "../../src/service/query/model_query_request";
import type { Materialization } from "../../src/storage/DatabaseInterface";
import { freshLoadPool } from "../../src/test_helpers/conformance/package_runner";
import {
   runToSettled,
   serviceOverEnvironment,
} from "../../src/test_helpers/materialization_service_harness";
import { installSettings } from "../../src/test_helpers/settings_env";
import { heldModel } from "../../src/test_helpers/spec_environment";
import { writePackageFiles } from "../../src/test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
   type TempStorage,
} from "../../src/test_helpers/temp_storage";

setDefaultTimeout(120_000);

const ENV = "e1";
const PKG = "pkg";
const STORED = 1;
const LIVE = 100;

const MODEL = `##! experimental { persistence }
#(materialize) name="t_one"
source: one is warehouse.table('t') -> { group_by: cat; aggregate: total is amt.sum() }

#(materialize) name="t_two"
source: two is warehouse.table('t') -> { group_by: amt; aggregate: n is count() }

#(materialize) name="t_events" refresh="incremental" watermark="loaded_at" merge_key="cat"
source: events is warehouse.table('t') -> { select: cat, loaded_at, amt }

source: base is warehouse.table('t') extend {
  #(rollup) grain=["cat"]
  measure: rolled is amt.sum()
}
`;

/** The holder of a version, by the folder of its saves. */
interface SavesIn {
   given: { directory: string };
}

interface Entry {
   sourceEntityId: string;
   physicalTableName: string;
   connectionName?: string;
   generation?: number;
   reused?: string;
   refresh?: string;
   builtTargetTag?: string;
}

const entriesOf = (m: Materialization) =>
   Object.values((m.manifest as { entries?: Record<string, Entry> }).entries!);
/** Each entry's tag, by its table; a rollup's generated name reads `rollup`. */
const tagsOf = (m: Materialization) =>
   Object.fromEntries(
      entriesOf(m).map((e) => [
         e.physicalTableName.startsWith("t_") ? e.physicalTableName : "rollup",
         e.builtTargetTag,
      ]),
   );

/** The two ways a connection is identified: by its settings, and by its driver's digest. */
const LOCATED = {
   attachedDatabases: [
      {
         name: "attached",
         type: "s3",
         s3Connection: {
            accessKeyId: "x",
            secretAccessKey: "y",
            region: "us-east-1",
         },
      },
   ],
};
const DIGESTED = { setupSQL: "SELECT 1" };

describe("a connection's targetTag", () => {
   let storage: TempStorage;
   let env: Environment;
   let restore: () => void;

   const connection = (settings: object, targetTag?: string) =>
      ({
         name: "warehouse",
         type: "duckdb",
         duckdbConnection: settings,
         ...(targetTag !== undefined ? { targetTag } : {}),
      }) as never;

   const service = () =>
      serviceOverEnvironment(
         () => storage.repo,
         () => env,
      );
   const warehouse = async (sql: string) =>
      (await env.getMalloyConnection("warehouse")).runSQL(sql);
   const edit = (settings: object, targetTag: string) =>
      env.update({
         name: ENV,
         connections: [connection(settings, targetTag)],
      } as never);

   async function open(settings: object, targetTag?: string) {
      env = await Environment.create(ENV, storage.envPath, [
         connection(settings, targetTag),
      ]);
      await warehouse(
         `CREATE TABLE t AS SELECT 'x' cat, ${STORED}::INTEGER amt, date_trunc('second', LOCALTIMESTAMP - INTERVAL 3 HOUR)::TIMESTAMP loaded_at`,
      );
   }
   async function openUnversioned(settings: object, targetTag?: string) {
      await open(settings, targetTag);
      writePackageFiles(
         path.join(storage.envPath, PKG),
         { "m.malloy": MODEL },
         { manifest: { name: PKG, description: "fixture" } },
      );
      await env.addPackage(PKG);
   }

   const pkg = (reload = false) =>
      env.getPackage(parsePackageName(PKG), reload);
   const addresses = async () =>
      Object.values((await pkg()).getBuildPlan()!.sources)
         .map((s) => s.sourceEntityId)
         .sort();

   const standalone = async (options: object = {}) => {
      const m = await runToSettled(
         service(),
         storage.repo,
         ENV,
         PKG,
         60_000,
         options as never,
      );
      expect([m.status, m.error]).toEqual(["MANIFEST_FILE_READY", null]);
      return m;
   };
   /** A host's run of source `name` into `t_<name>` at `generation`. */
   const instruct = async (
      name: string,
      generation: number,
      referenceManifest?: object[],
   ) => {
      const source = Object.values((await pkg()).getBuildPlan()!.sources).find(
         (s) => s.name === name,
      )!;
      return standalone({
         buildInstructions: [
            {
               sourceEntityId: source.sourceEntityId,
               sourceID: source.sourceID,
               materializedTableId: `mt-${name}`,
               physicalTableName: `t_${name}`,
               generation,
               realization: "COPY",
            },
         ],
         ...(referenceManifest ? { referenceManifest } : {}),
      });
   };
   const ask = async (versionId?: string) => {
      const loaded = versionId
         ? await env.getPackage(parsePackageName(PKG), false, {
              versionId: VersionRef.parse(versionId),
           })
         : await pkg();
      const result = await (await heldModel(loaded, "m.malloy"))!.runQuery(
         unrecordedAudit(),
         { query: "run: one -> { select: * }" } as never,
         QueryPrivileges.of({ includeHiddenFilesAndSources: true }),
      );
      const rows = result.compactResult as unknown as { total: unknown }[];
      return { total: Number(rows[0].total), from: result.servedFrom ?? null };
   };

   beforeEach(async () => {
      restore = installSettings({
         env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
      }).restore;
      await freshLoadPool();
      storage = await openTempStorage("target-tag-", {
         id: "env-1",
         name: ENV,
      });
   });

   afterEach(async () => {
      await env?.closeAllConnections().catch(() => undefined);
      await disposeTempStorage(storage);
      restore();
      await freshLoadPool();
   });

   it("is written by every kind of build, a delta included", async () => {
      await openUnversioned(LOCATED, "db-a");
      expect(tagsOf(await standalone())).toEqual({
         t_one: "db-a",
         t_two: "db-a",
         t_events: "db-a",
         rollup: "db-a",
      });

      await edit(LOCATED, "db-b");
      await warehouse(
         "INSERT INTO t SELECT 'y', 2, date_trunc('second', LOCALTIMESTAMP - INTERVAL 1 HOUR)::TIMESTAMP",
      );
      const second = await standalone();
      const events = entriesOf(second).find(
         (e) => e.physicalTableName === "t_events",
      );
      expect(events).toMatchObject({
         refresh: "delta",
         builtTargetTag: "db-b",
      });
   });

   it.each([undefined, ""])(
      "writes nothing for a connection with none (%p)",
      async (none) => {
         await openUnversioned(LOCATED, none);
         for (const entry of entriesOf(await standalone())) {
            expect("builtTargetTag" in entry).toBe(false);
         }
      },
   );

   it.each([
      ["identified by its settings", LOCATED],
      ["identified by its driver's digest", DIGESTED],
   ])(
      "changed on a connection %s, moves no address and unbinds no table",
      async (_, settings) => {
         await openUnversioned(settings);
         const untagged = await addresses();
         await standalone();
         await warehouse(`UPDATE t SET amt = ${LIVE}`);

         for (const tag of ["db-a", "db-b"]) {
            await edit(settings, tag);
            expect(await ask()).toEqual({ total: STORED, from: "database" });
            await pkg(true);
            expect(await addresses()).toEqual(untagged);
         }
      },
   );

   it("is no part of a version's saved models' keys", async () => {
      const source = path.join(storage.root, "source");
      writePackageFiles(
         source,
         { "m.malloy": MODEL },
         { manifest: { name: PKG, description: "f", version: "1.0.0" } },
      );
      await open(LOCATED);
      env.bindVersions(storage.repo, "env-1", {
         downloaderFor: (_p: unknown, l: string) => async (staging: string) => {
            await fs.promises.cp(l, staging, { recursive: true });
         },
      } as never);
      env.setRunStoreBindingResolver(
         runStoreBindingResolverFor(storage.repo, "env-1"),
      );
      await env.getVersionService()!.publish(
         PKG,
         async (staging: string) => {
            await fs.promises.cp(source, staging, { recursive: true });
         },
         { sourceLocation: source, promotion: "on-publish" },
      );
      const saves = () =>
         fs
            .readdirSync(
               (env as unknown as { versionHolder: SavesIn }).versionHolder
                  .given.directory,
            )
            .filter((file) => /^[0-9a-f]{64}$/.test(file))
            .sort();
      await standalone({ version: "1.0.0" });
      const before = saves();
      expect(before.length).toBeGreaterThan(0);

      await edit(LOCATED, "db-a");
      await standalone({ version: "1.0.0", forceRefresh: true });
      await warehouse(`UPDATE t SET amt = ${LIVE}`);
      expect(await ask("1.0.0")).toEqual({ total: STORED, from: "database" });
      expect(saves()).toEqual(before);
   });

   it("is kept on an entry a run takes from the bound manifest, and written anew on the one it builds", async () => {
      await openUnversioned(LOCATED, "db-a");
      const first = await instruct("one", 1);
      const location = path.join(storage.root, "bound.json");
      fs.writeFileSync(location, JSON.stringify(first.manifest));
      writePackageFiles(
         path.join(storage.envPath, PKG),
         { "m.malloy": MODEL },
         {
            manifest: {
               name: PKG,
               description: "fixture",
               manifestLocation: location,
            } as never,
         },
      );
      await pkg(true);
      await storage.db.run("DELETE FROM materializations", []);
      await edit(LOCATED, "db-b");

      expect(tagsOf(await instruct("two", 1))).toEqual({
         t_one: "db-a",
         t_two: "db-b",
      });

      // A reference to another build of the table: whose tag is not known.
      const [one] = entriesOf(first);
      expect(
         tagsOf(
            await instruct("two", 2, [
               {
                  sourceEntityId: one.sourceEntityId,
                  physicalTableName: one.physicalTableName,
                  connectionName: "warehouse",
                  builtAddress: one.sourceEntityId,
                  generation: 7,
               },
            ]),
         ),
      ).toEqual({ t_one: undefined, t_two: "db-b" });
   });

   it("is kept by a re-sent instruction whose build is on record, and read off the connection when only the table proves the build", async () => {
      await openUnversioned(LOCATED, "db-a");
      await instruct("one", 1);
      await edit(LOCATED, "db-b");
      expect(entriesOf(await instruct("one", 1))).toEqual([
         expect.objectContaining({
            reused: "already_built",
            builtTargetTag: "db-a",
         }),
      ]);

      await storage.db.run("DELETE FROM materialization_targets", []);
      expect(entriesOf(await instruct("one", 1))).toEqual([
         expect.objectContaining({
            reused: "already_built",
            builtTargetTag: "db-b",
         }),
      ]);
   });
});
